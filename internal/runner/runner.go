package runner

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/stevenstank/dispatch/internal/coordinator"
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

func Run(ctx context.Context, tasks []task.Task, cfg Config) []task.Result {
	coord := coordinator.New(coordinator.Config{
		WorkerCount: cfg.Parallelism,
		Timeout:     cfg.Timeout,
		Output:      cfg.Output,
	})

	return coord.Run(ctx, tasks)
}
