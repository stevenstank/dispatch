package coordinator

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
)

func TestCoordinatorReturnsNoResultsForNoTasks(t *testing.T) {
	t.Parallel()

	coord := New(Config{
		WorkerCount: 3,
		Output:      &bytes.Buffer{},
	})

	results := coord.Run(context.Background(), nil)

	if len(results) != 0 {
		t.Fatalf("expected no results, got %d", len(results))
	}
}

func TestCoordinatorSchedulesTasksAcrossWorkers(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper command uses POSIX environment syntax")
	}

	gate := t.TempDir()
	coord := New(Config{
		WorkerCount: 2,
		Output:      &bytes.Buffer{},
	})
	tasks := []task.Task{
		task.New(1, helperCommand(t, gate, 1)),
		task.New(2, helperCommand(t, gate, 2)),
		task.New(3, helperCommand(t, gate, 3)),
	}

	done := make(chan []task.Result, 1)
	go func() {
		done <- coord.Run(context.Background(), tasks)
	}()

	waitForStarted(t, gate, 1)
	waitForStarted(t, gate, 2)
	assertNotStarted(t, gate, 3, 75*time.Millisecond)

	releaseTask(t, gate, 1)
	waitForStarted(t, gate, 3)
	releaseTask(t, gate, 2)
	releaseTask(t, gate, 3)

	results := waitForResults(t, done)
	assertStates(t, results, task.StateSucceeded, task.StateSucceeded, task.StateSucceeded)
}

func TestCoordinatorMarksQueuedTasksCancelledWhenContextIsCancelled(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper command uses POSIX environment syntax")
	}

	gate := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	coord := New(Config{
		WorkerCount: 1,
		Output:      &bytes.Buffer{},
	})
	tasks := []task.Task{
		task.New(1, helperCommand(t, gate, 1)),
		task.New(2, helperCommand(t, gate, 2)),
	}

	done := make(chan []task.Result, 1)
	go func() {
		done <- coord.Run(ctx, tasks)
	}()

	waitForStarted(t, gate, 1)
	cancel()
	releaseTask(t, gate, 1)

	results := waitForResults(t, done)
	assertStates(t, results, task.StateCancelled, task.StateCancelled)
	if fileExists(filepath.Join(gate, "started-2")) {
		t.Fatal("expected queued task not to start after coordinator cancellation")
	}
}

func TestCoordinatorSortsResultsByTaskID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	coord := New(Config{
		WorkerCount: 2,
		Output:      &bytes.Buffer{},
	})

	results := coord.Run(context.Background(), []task.Task{
		task.New(2, "sleep 0.05"),
		task.New(1, "true"),
	})

	if len(results) != 2 {
		t.Fatalf("expected two results, got %d", len(results))
	}
	if results[0].Task.ID != 1 || results[1].Task.ID != 2 {
		t.Fatalf("expected results sorted by task ID, got %d then %d", results[0].Task.ID, results[1].Task.ID)
	}
}

func TestCoordinatorUsesOneWorkerWhenConfiguredBelowMinimum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper command uses POSIX environment syntax")
	}

	gate := t.TempDir()
	coord := New(Config{
		WorkerCount: 0,
		Output:      &bytes.Buffer{},
	})
	tasks := []task.Task{
		task.New(1, helperCommand(t, gate, 1)),
		task.New(2, helperCommand(t, gate, 2)),
	}

	done := make(chan []task.Result, 1)
	go func() {
		done <- coord.Run(context.Background(), tasks)
	}()

	waitForStarted(t, gate, 1)
	assertNotStarted(t, gate, 2, 75*time.Millisecond)

	releaseTask(t, gate, 1)
	waitForStarted(t, gate, 2)
	releaseTask(t, gate, 2)

	results := waitForResults(t, done)
	assertStates(t, results, task.StateSucceeded, task.StateSucceeded)
}

func TestCoordinatorStreamsWorkerOutputWithTaskAttribution(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	var output bytes.Buffer
	coord := New(Config{
		WorkerCount: 1,
		Output:      &output,
	})

	results := coord.Run(context.Background(), []task.Task{
		task.New(1, "echo hello && echo problem >&2"),
	})

	assertStates(t, results, task.StateSucceeded)
	got := output.String()
	for _, want := range []string{
		"[task 1] [stdout] hello",
		"[task 1] [stderr] problem",
		"[task 1] [system] started on worker",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected output to contain %q, got:\n%s", want, got)
		}
	}
}

func TestCoordinatorAppliesWorkerTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	coord := New(Config{
		WorkerCount: 1,
		Timeout:     20 * time.Millisecond,
		Output:      &bytes.Buffer{},
	})

	results := coord.Run(context.Background(), []task.Task{task.New(1, "sleep 1")})

	assertStates(t, results, task.StateCancelled)
}

func TestCoordinatorCanUseInjectedWorkers(t *testing.T) {
	t.Parallel()

	first := &fakeWorker{state: task.StateSucceeded}
	second := &fakeWorker{state: task.StateFailed}
	coord := NewWithWorkers([]Worker{first, second}, Config{Output: &bytes.Buffer{}})

	results := coord.Run(context.Background(), []task.Task{
		task.New(1, "first"),
		task.New(2, "second"),
	})

	if len(results) != 2 {
		t.Fatalf("expected two results, got %d", len(results))
	}
	if first.executions()+second.executions() != 2 {
		t.Fatalf("expected injected workers to execute two tasks, got %d", first.executions()+second.executions())
	}
}

type fakeWorker struct {
	mu    sync.Mutex
	state task.State
	count int
}

func (w *fakeWorker) Execute(_ context.Context, t task.Task) task.Result {
	w.mu.Lock()
	w.count++
	w.mu.Unlock()

	now := time.Now()
	return task.Result{
		Task:      t,
		State:     w.state,
		StartedAt: now,
		EndedAt:   now,
	}
}

func (w *fakeWorker) executions() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.count
}

func TestHelperProcess(t *testing.T) {
	if os.Getenv("DISPATCH_COORDINATOR_HELPER_PROCESS") != "1" {
		return
	}

	args := os.Args
	for len(args) > 0 && args[0] != "--" {
		args = args[1:]
	}
	if len(args) < 3 {
		os.Exit(2)
	}

	gate := os.Getenv("DISPATCH_COORDINATOR_HELPER_GATE")
	id := args[2]
	if err := os.WriteFile(filepath.Join(gate, "started-"+id), []byte("started"), 0o600); err != nil {
		os.Exit(3)
	}

	release := filepath.Join(gate, "release-"+id)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if fileExists(release) {
			fmt.Printf("released %s\n", id)
			os.Exit(0)
		}
		if time.Now().After(deadline) {
			os.Exit(4)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func helperCommand(t *testing.T, gate string, id int) string {
	t.Helper()

	return fmt.Sprintf(
		"DISPATCH_COORDINATOR_HELPER_PROCESS=1 DISPATCH_COORDINATOR_HELPER_GATE=%s %s -test.run=TestHelperProcess -- block %d",
		strconv.Quote(gate),
		strconv.Quote(os.Args[0]),
		id,
	)
}

func waitForStarted(t *testing.T, gate string, id int) {
	t.Helper()

	path := filepath.Join(gate, fmt.Sprintf("started-%d", id))
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fileExists(path) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for task %d to start", id)
}

func assertNotStarted(t *testing.T, gate string, id int, duration time.Duration) {
	t.Helper()

	path := filepath.Join(gate, fmt.Sprintf("started-%d", id))
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		if fileExists(path) {
			t.Fatalf("task %d started before it should have", id)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func releaseTask(t *testing.T, gate string, id int) {
	t.Helper()

	path := filepath.Join(gate, fmt.Sprintf("release-%d", id))
	if err := os.WriteFile(path, []byte("release"), 0o600); err != nil {
		t.Fatalf("release task %d: %v", id, err)
	}
}

func waitForResults(t *testing.T, done <-chan []task.Result) []task.Result {
	t.Helper()

	select {
	case results := <-done:
		return results
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for coordinator results")
		return nil
	}
}

func assertStates(t *testing.T, results []task.Result, states ...task.State) {
	t.Helper()

	if len(results) != len(states) {
		t.Fatalf("expected %d results, got %d", len(states), len(results))
	}
	for i, state := range states {
		if results[i].State != state {
			t.Fatalf("result %d: expected state %s, got %s", i, state, results[i].State)
		}
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
