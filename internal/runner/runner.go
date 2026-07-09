package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
)

var (
	ErrTasksFailed    = errors.New("one or more tasks failed")
	ErrTasksCancelled = errors.New("tasks cancelled")
)

type Config struct {
	Parallelism int
	Timeout     time.Duration
	Output      io.Writer
}

type outputWriter struct {
	mu sync.Mutex
	w  io.Writer
}

type lineWriter struct {
	mu     sync.Mutex
	output *outputWriter
	taskID int
	stream string
	buffer bytes.Buffer
}

func Run(ctx context.Context, tasks []task.Task, cfg Config) []task.Result {
	if cfg.Parallelism < 1 {
		cfg.Parallelism = 1
	}
	if cfg.Output == nil {
		cfg.Output = io.Discard
	}

	work := make(chan task.Task)
	results := make(chan task.Result, len(tasks))
	writer := &outputWriter{w: cfg.Output}

	workerCount := cfg.Parallelism
	if workerCount > len(tasks) {
		workerCount = len(tasks)
	}

	var wg sync.WaitGroup
	wg.Add(workerCount)
	for workerID := 1; workerID <= workerCount; workerID++ {
		go func(workerID int) {
			defer wg.Done()
			for t := range work {
				results <- runTask(ctx, workerID, t, cfg.Timeout, writer)
			}
		}(workerID)
	}

	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		defer close(work)
		for i, t := range tasks {
			if err := ctx.Err(); err != nil {
				for _, remaining := range tasks[i:] {
					results <- cancelledBeforeRun(remaining, err)
				}
				return
			}

			select {
			case <-ctx.Done():
				results <- cancelledBeforeRun(t, ctx.Err())
				for _, remaining := range tasks[i+1:] {
					results <- cancelledBeforeRun(remaining, ctx.Err())
				}
				return
			case work <- t:
			}
		}
	}()

	go func() {
		<-producerDone
		wg.Wait()
		close(results)
	}()

	collected := make([]task.Result, 0, len(tasks))
	for result := range results {
		collected = append(collected, result)
	}

	sort.Slice(collected, func(i, j int) bool {
		return collected[i].Task.ID < collected[j].Task.ID
	})

	return collected
}

func runTask(parent context.Context, workerID int, t task.Task, timeout time.Duration, output *outputWriter) task.Result {
	startedAt := time.Now()
	output.write(t.ID, "system", "started on worker %d: %s\n", workerID, t.Command)

	ctx := parent
	cancel := func() {}
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(parent, timeout)
	}
	defer cancel()

	cmd := exec.CommandContext(ctx, shellName(), shellFlag(), t.Command)

	stdout := &lineWriter{output: output, taskID: t.ID, stream: "stdout"}
	stderr := &lineWriter{output: output, taskID: t.ID, stream: "stderr"}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		return failedToStart(t, startedAt, fmt.Errorf("start command: %w", err))
	}

	waitErr := cmd.Wait()
	stdout.flush()
	stderr.flush()

	endedAt := time.Now()
	result := task.Result{
		Task:      t,
		State:     task.StateSucceeded,
		ExitCode:  0,
		StartedAt: startedAt,
		EndedAt:   endedAt,
		Duration:  endedAt.Sub(startedAt),
	}

	if ctx.Err() != nil {
		result.State = task.StateCancelled
		result.ExitCode = exitCode(waitErr)
		result.Error = ctx.Err().Error()
		output.write(t.ID, "system", "cancelled after %s: %v\n", result.Duration.Round(time.Millisecond), ctx.Err())
		return result
	}

	if waitErr != nil {
		result.State = task.StateFailed
		result.ExitCode = exitCode(waitErr)
		result.Error = waitErr.Error()
		output.write(t.ID, "system", "failed after %s: %v\n", result.Duration.Round(time.Millisecond), waitErr)
		return result
	}

	output.write(t.ID, "system", "succeeded in %s\n", result.Duration.Round(time.Millisecond))
	return result
}

func cancelledBeforeRun(t task.Task, err error) task.Result {
	now := time.Now()
	errorText := context.Canceled.Error()
	if err != nil {
		errorText = err.Error()
	}

	return task.Result{
		Task:      t,
		State:     task.StateCancelled,
		StartedAt: now,
		EndedAt:   now,
		Error:     errorText,
	}
}

func failedToStart(t task.Task, startedAt time.Time, err error) task.Result {
	endedAt := time.Now()
	return task.Result{
		Task:      t,
		State:     task.StateFailed,
		ExitCode:  -1,
		StartedAt: startedAt,
		EndedAt:   endedAt,
		Duration:  endedAt.Sub(startedAt),
		Error:     err.Error(),
	}
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}

	return -1
}

func shellName() string {
	if runtime.GOOS == "windows" {
		return "cmd"
	}

	return "sh"
}

func shellFlag() string {
	if runtime.GOOS == "windows" {
		return "/C"
	}

	return "-c"
}

func (w *outputWriter) write(taskID int, stream string, format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()

	fmt.Fprintf(w.w, "[task %d] [%s] ", taskID, stream)
	fmt.Fprintf(w.w, format, args...)
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	written := len(p)
	for len(p) > 0 {
		if i := bytes.IndexByte(p, '\n'); i >= 0 {
			w.buffer.Write(p[:i])
			w.output.write(w.taskID, w.stream, "%s\n", w.buffer.String())
			w.buffer.Reset()
			p = p[i+1:]
			continue
		}

		w.buffer.Write(p)
		break
	}

	return written, nil
}

func (w *lineWriter) flush() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.buffer.Len() == 0 {
		return
	}

	w.output.write(w.taskID, w.stream, "%s\n", w.buffer.String())
	w.buffer.Reset()
}
