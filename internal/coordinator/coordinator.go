package coordinator

import (
	"context"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
	"github.com/stevenstank/dispatch/internal/worker"
)

type Worker interface {
	Execute(context.Context, task.Task) task.Result
}

type Config struct {
	WorkerCount int
	Timeout     time.Duration
	Output      io.Writer
}

type Coordinator struct {
	workers []Worker
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func New(cfg Config) *Coordinator {
	workerCount := cfg.WorkerCount
	if workerCount < 1 {
		workerCount = 1
	}
	if cfg.Output == nil {
		cfg.Output = io.Discard
	}

	output := &lockedWriter{w: cfg.Output}
	workers := make([]Worker, 0, workerCount)
	for id := 1; id <= workerCount; id++ {
		workers = append(workers, worker.New(id, worker.Config{
			Timeout: cfg.Timeout,
			Output:  output,
		}))
	}

	return NewWithWorkers(workers, cfg)
}

func NewWithWorkers(workers []Worker, cfg Config) *Coordinator {
	if len(workers) == 0 {
		return New(cfg)
	}

	copied := make([]Worker, len(workers))
	copy(copied, workers)

	return &Coordinator{workers: copied}
}

func (c *Coordinator) Run(ctx context.Context, tasks []task.Task) []task.Result {
	if len(tasks) == 0 {
		return nil
	}

	work := make(chan task.Task)
	results := make(chan task.Result, len(tasks))

	var wg sync.WaitGroup
	wg.Add(len(c.workers))
	for _, w := range c.workers {
		go func(w Worker) {
			defer wg.Done()
			for t := range work {
				results <- w.Execute(ctx, t)
			}
		}(w)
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

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.w.Write(p)
}
