package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"runtime"
	"sync"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
)

type Config struct {
	Timeout time.Duration
	Output  io.Writer
}

type Worker struct {
	id      int
	timeout time.Duration
	output  *outputWriter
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

func New(id int, cfg Config) *Worker {
	if cfg.Output == nil {
		cfg.Output = io.Discard
	}

	return &Worker{
		id:      id,
		timeout: cfg.Timeout,
		output:  &outputWriter{w: cfg.Output},
	}
}

func (w *Worker) Execute(parent context.Context, t task.Task) task.Result {
	startedAt := time.Now()
	w.output.write(t.ID, "system", "started on worker %d: %s\n", w.id, t.Command)

	ctx := parent
	cancel := func() {}
	if w.timeout > 0 {
		ctx, cancel = context.WithTimeout(parent, w.timeout)
	}
	defer cancel()

	cmd := exec.CommandContext(ctx, shellName(), shellFlag(), t.Command)

	stdout := &lineWriter{output: w.output, taskID: t.ID, stream: "stdout"}
	stderr := &lineWriter{output: w.output, taskID: t.ID, stream: "stderr"}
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
		w.output.write(t.ID, "system", "cancelled after %s: %v\n", result.Duration.Round(time.Millisecond), ctx.Err())
		return result
	}

	if waitErr != nil {
		result.State = task.StateFailed
		result.ExitCode = exitCode(waitErr)
		result.Error = waitErr.Error()
		w.output.write(t.ID, "system", "failed after %s: %v\n", result.Duration.Round(time.Millisecond), waitErr)
		return result
	}

	w.output.write(t.ID, "system", "succeeded in %s\n", result.Duration.Round(time.Millisecond))
	return result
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

	allArgs := make([]any, 0, len(args)+2)
	allArgs = append(allArgs, taskID, stream)
	allArgs = append(allArgs, args...)
	fmt.Fprintf(w.w, "[task %d] [%s] "+format, allArgs...)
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
