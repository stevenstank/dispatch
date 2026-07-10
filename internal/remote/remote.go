package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stevenstank/dispatch/internal/coordinator"
	"github.com/stevenstank/dispatch/internal/protocol"
	"github.com/stevenstank/dispatch/internal/task"
	"github.com/stevenstank/dispatch/internal/worker"
)

type Config struct{}

type CoordinatorServer struct {
	mu      sync.Mutex
	workers []*remoteWorker
}

type SubmitRequest struct {
	Tasks   []task.Task
	Timeout time.Duration
	Output  io.Writer
}

type Client struct {
	addr string
}

type WorkerConfig struct {
	CoordinatorAddr string
	WorkerID        int
}

type remoteWorker struct {
	id   int
	conn net.Conn
	enc  *protocol.Encoder
	dec  *protocol.Decoder
	mu   sync.Mutex
}

type scheduledRemoteWorker struct {
	worker  *remoteWorker
	timeout time.Duration
	output  *lockedEncoder
}

type protocolOutput struct {
	mu     sync.Mutex
	enc    *protocol.Encoder
	taskID int
}

type lockedEncoder struct {
	mu  sync.Mutex
	enc *protocol.Encoder
}

func NewCoordinatorServer(_ Config) *CoordinatorServer {
	return &CoordinatorServer{}
}

func (s *CoordinatorServer) Serve(ctx context.Context, listener net.Listener) error {
	go func() {
		<-ctx.Done()
		_ = listener.Close()
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept connection: %w", err)
		}

		go s.handleConn(ctx, conn)
	}
}

func (s *CoordinatorServer) RegisteredWorkers() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.workers)
}

func (s *CoordinatorServer) handleConn(ctx context.Context, conn net.Conn) {
	dec := protocol.NewDecoder(conn)
	enc := protocol.NewEncoder(conn)

	env, err := dec.Decode()
	if err != nil {
		_ = conn.Close()
		return
	}

	switch env.Type {
	case protocol.TypeRegisterWorker:
		s.registerWorker(env.WorkerID, conn, enc, dec)
	case protocol.TypeSubmitTasks:
		defer conn.Close()
		s.handleSubmit(ctx, enc, env)
	default:
		_ = enc.Encode(protocol.Envelope{
			Type:  protocol.TypeError,
			Error: fmt.Sprintf("unexpected first message %q", env.Type),
		})
		_ = conn.Close()
	}
}

func (s *CoordinatorServer) registerWorker(id int, conn net.Conn, enc *protocol.Encoder, dec *protocol.Decoder) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.workers = append(s.workers, &remoteWorker{
		id:   id,
		conn: conn,
		enc:  enc,
		dec:  dec,
	})
}

func (s *CoordinatorServer) handleSubmit(ctx context.Context, enc *protocol.Encoder, env protocol.Envelope) {
	workers := s.scheduledWorkers(time.Duration(env.TimeoutMillis)*time.Millisecond, &lockedEncoder{enc: enc})
	if len(workers) == 0 {
		_ = enc.Encode(protocol.Envelope{
			Type:  protocol.TypeError,
			Error: "no workers registered",
		})
		return
	}

	coord := coordinator.NewWithWorkers(workers, coordinator.Config{})
	results := coord.Run(ctx, env.Tasks)

	_ = enc.Encode(protocol.Envelope{
		Type:    protocol.TypeSubmitResult,
		Results: results,
	})
}

func (s *CoordinatorServer) scheduledWorkers(timeout time.Duration, output *lockedEncoder) []coordinator.Worker {
	s.mu.Lock()
	defer s.mu.Unlock()

	workers := make([]coordinator.Worker, 0, len(s.workers))
	for _, w := range s.workers {
		workers = append(workers, &scheduledRemoteWorker{
			worker:  w,
			timeout: timeout,
			output:  output,
		})
	}

	return workers
}

func NewClient(addr string) *Client {
	return &Client{addr: addr}
}

func (c *Client) Submit(ctx context.Context, req SubmitRequest) ([]task.Result, error) {
	if req.Output == nil {
		req.Output = io.Discard
	}

	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, fmt.Errorf("connect coordinator: %w", err)
	}
	defer conn.Close()

	enc := protocol.NewEncoder(conn)
	dec := protocol.NewDecoder(conn)

	if err := enc.Encode(protocol.Envelope{
		Type:          protocol.TypeSubmitTasks,
		Tasks:         req.Tasks,
		TimeoutMillis: int64(req.Timeout / time.Millisecond),
	}); err != nil {
		return nil, err
	}

	for {
		env, err := dec.Decode()
		if err != nil {
			return nil, err
		}

		switch env.Type {
		case protocol.TypeTaskOutput:
			fmt.Fprintf(req.Output, "[task %d] [%s] %s", env.Task.ID, env.Stream, env.Data)
		case protocol.TypeSubmitResult:
			sort.Slice(env.Results, func(i, j int) bool {
				return env.Results[i].Task.ID < env.Results[j].Task.ID
			})
			return env.Results, nil
		case protocol.TypeError:
			return nil, errors.New(env.Error)
		default:
			return nil, fmt.Errorf("unexpected message %q", env.Type)
		}
	}
}

func RunWorker(ctx context.Context, cfg WorkerConfig) error {
	if cfg.WorkerID == 0 {
		cfg.WorkerID = 1
	}

	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", cfg.CoordinatorAddr)
	if err != nil {
		return fmt.Errorf("connect coordinator: %w", err)
	}
	defer conn.Close()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	enc := protocol.NewEncoder(conn)
	dec := protocol.NewDecoder(conn)

	if err := enc.Encode(protocol.Envelope{
		Type:     protocol.TypeRegisterWorker,
		WorkerID: cfg.WorkerID,
	}); err != nil {
		return err
	}

	for {
		env, err := dec.Decode()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if env.Type != protocol.TypeRunTask {
			return fmt.Errorf("unexpected worker message %q", env.Type)
		}

		output := &protocolOutput{
			enc:    enc,
			taskID: env.Task.ID,
		}
		w := worker.New(cfg.WorkerID, worker.Config{
			Timeout: time.Duration(env.TimeoutMillis) * time.Millisecond,
			Output:  output,
		})
		result := w.Execute(ctx, env.Task)
		if err := enc.Encode(protocol.Envelope{
			Type:   protocol.TypeTaskResult,
			Result: result,
		}); err != nil {
			return err
		}
	}
}

func (w *scheduledRemoteWorker) Execute(ctx context.Context, t task.Task) task.Result {
	w.worker.mu.Lock()
	defer w.worker.mu.Unlock()

	if err := w.worker.enc.Encode(protocol.Envelope{
		Type:          protocol.TypeRunTask,
		Task:          t,
		TimeoutMillis: int64(w.timeout / time.Millisecond),
	}); err != nil {
		return failedRemoteTask(t, err)
	}

	for {
		env, err := w.worker.dec.Decode()
		if err != nil {
			return failedRemoteTask(t, err)
		}

		switch env.Type {
		case protocol.TypeTaskOutput:
			if w.output != nil {
				_ = w.output.Encode(env)
			}
		case protocol.TypeTaskResult:
			return env.Result
		default:
			if ctx.Err() != nil {
				return cancelledRemoteTask(t, ctx.Err())
			}
			return failedRemoteTask(t, fmt.Errorf("unexpected worker message %q", env.Type))
		}
	}
}

func (w *protocolOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	taskID, stream, data := parseAttributedOutput(w.taskID, string(p))
	if err := w.enc.Encode(protocol.Envelope{
		Type:   protocol.TypeTaskOutput,
		Task:   task.Task{ID: taskID},
		Stream: stream,
		Data:   data,
	}); err != nil {
		return 0, err
	}

	return len(p), nil
}

func (e *lockedEncoder) Encode(env protocol.Envelope) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.enc.Encode(env)
}

func parseAttributedOutput(defaultTaskID int, line string) (int, string, string) {
	if !strings.HasPrefix(line, "[task ") {
		return defaultTaskID, "system", line
	}

	taskEnd := strings.Index(line, "]")
	if taskEnd < 0 {
		return defaultTaskID, "system", line
	}

	taskID, err := strconv.Atoi(strings.TrimPrefix(line[:taskEnd], "[task "))
	if err != nil {
		taskID = defaultTaskID
	}

	rest := strings.TrimPrefix(line[taskEnd+1:], " ")
	if !strings.HasPrefix(rest, "[") {
		return taskID, "system", rest
	}

	streamEnd := strings.Index(rest, "]")
	if streamEnd < 0 {
		return taskID, "system", rest
	}

	stream := strings.TrimPrefix(rest[:streamEnd], "[")
	data := strings.TrimPrefix(rest[streamEnd+1:], " ")
	return taskID, stream, data
}

func failedRemoteTask(t task.Task, err error) task.Result {
	now := time.Now()
	return task.Result{
		Task:      t,
		State:     task.StateFailed,
		ExitCode:  -1,
		StartedAt: now,
		EndedAt:   now,
		Error:     err.Error(),
	}
}

func cancelledRemoteTask(t task.Task, err error) task.Result {
	now := time.Now()
	return task.Result{
		Task:      t,
		State:     task.StateCancelled,
		StartedAt: now,
		EndedAt:   now,
		Error:     err.Error(),
	}
}
