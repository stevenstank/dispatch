package runner

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
)

func TestRunReturnsNoResultsForNoTasks(t *testing.T) {
	t.Parallel()

	results := Run(context.Background(), nil, Config{
		Parallelism: 3,
		Output:      &bytes.Buffer{},
	})

	if len(results) != 0 {
		t.Fatalf("expected no results, got %d", len(results))
	}
}

func TestRunExecutesTasksInParallel(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	tasks := []task.Task{
		task.New(1, "sleep 0.2 && echo one"),
		task.New(2, "sleep 0.2 && echo two"),
	}

	startedAt := time.Now()
	results := Run(context.Background(), tasks, Config{
		Parallelism: 2,
		Output:      &bytes.Buffer{},
	})

	if elapsed := time.Since(startedAt); elapsed > 350*time.Millisecond {
		t.Fatalf("expected tasks to run in parallel, took %s", elapsed)
	}
	for _, result := range results {
		if result.State != task.StateSucceeded {
			t.Fatalf("expected success, got task %d state %s error %q", result.Task.ID, result.State, result.Error)
		}
	}
}

func TestRunReturnsFailedResultForFailedCommand(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	results := Run(context.Background(), []task.Task{task.New(1, "exit 7")}, Config{
		Parallelism: 1,
		Output:      &bytes.Buffer{},
	})

	if len(results) != 1 {
		t.Fatalf("expected one result, got %d", len(results))
	}
	if results[0].State != task.StateFailed {
		t.Fatalf("expected failed state, got %s", results[0].State)
	}
	if results[0].ExitCode != 7 {
		t.Fatalf("expected exit code 7, got %d", results[0].ExitCode)
	}
}

func TestRunCancelsTaskOnTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	results := Run(context.Background(), []task.Task{task.New(1, "sleep 2")}, Config{
		Parallelism: 1,
		Timeout:     50 * time.Millisecond,
		Output:      &bytes.Buffer{},
	})

	if len(results) != 1 {
		t.Fatalf("expected one result, got %d", len(results))
	}
	if results[0].State != task.StateCancelled {
		t.Fatalf("expected cancelled state, got %s", results[0].State)
	}
}

func TestRunAttributesOutput(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	var output bytes.Buffer

	results := Run(context.Background(), []task.Task{task.New(1, "echo hello && echo problem >&2")}, Config{
		Parallelism: 1,
		Output:      &output,
	})

	if results[0].State != task.StateSucceeded {
		t.Fatalf("expected success, got %s", results[0].State)
	}

	got := output.String()
	for _, want := range []string{
		"[task 1] [stdout] hello",
		"[task 1] [stderr] problem",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected output to contain %q, got:\n%s", want, got)
		}
	}
}

func TestRunUsesParallelismOneWhenConfiguredBelowMinimum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper command uses POSIX environment syntax")
	}

	gate := t.TempDir()
	tasks := []task.Task{
		task.New(1, helperCommand(t, gate, 1)),
		task.New(2, helperCommand(t, gate, 2)),
	}

	done := make(chan []task.Result, 1)
	go func() {
		done <- Run(context.Background(), tasks, Config{
			Parallelism: 0,
			Output:      &bytes.Buffer{},
		})
	}()

	waitForStarted(t, gate, 1)
	assertNotStarted(t, gate, 2, 75*time.Millisecond)

	releaseTask(t, gate, 1)
	waitForStarted(t, gate, 2)
	releaseTask(t, gate, 2)

	results := waitForResults(t, done)
	assertStates(t, results, task.StateSucceeded, task.StateSucceeded)
}

func TestRunLimitsConcurrentTasksToParallelism(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper command uses POSIX environment syntax")
	}

	gate := t.TempDir()
	tasks := []task.Task{
		task.New(1, helperCommand(t, gate, 1)),
		task.New(2, helperCommand(t, gate, 2)),
		task.New(3, helperCommand(t, gate, 3)),
	}

	done := make(chan []task.Result, 1)
	go func() {
		done <- Run(context.Background(), tasks, Config{
			Parallelism: 2,
			Output:      &bytes.Buffer{},
		})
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

func TestRunCancelsQueuedTasksWhenContextIsCancelled(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("helper command uses POSIX environment syntax")
	}

	gate := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	tasks := []task.Task{
		task.New(1, helperCommand(t, gate, 1)),
		task.New(2, helperCommand(t, gate, 2)),
	}

	done := make(chan []task.Result, 1)
	go func() {
		done <- Run(ctx, tasks, Config{
			Parallelism: 1,
			Output:      &bytes.Buffer{},
		})
	}()

	waitForStarted(t, gate, 1)
	cancel()
	releaseTask(t, gate, 1)

	results := waitForResults(t, done)
	if len(results) != 2 {
		t.Fatalf("expected two results, got %d", len(results))
	}
	if results[0].State != task.StateCancelled {
		t.Fatalf("expected running task to be cancelled, got %s", results[0].State)
	}
	if results[1].State != task.StateCancelled {
		t.Fatalf("expected queued task to be cancelled, got %s", results[1].State)
	}
	if fileExists(filepath.Join(gate, "started-2")) {
		t.Fatal("expected queued task not to start after cancellation")
	}
}

func TestRunSortsResultsByTaskID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}
	t.Parallel()

	results := Run(context.Background(), []task.Task{
		task.New(2, "sleep 0.05"),
		task.New(1, "true"),
	}, Config{
		Parallelism: 2,
		Output:      &bytes.Buffer{},
	})

	if len(results) != 2 {
		t.Fatalf("expected two results, got %d", len(results))
	}
	if results[0].Task.ID != 1 || results[1].Task.ID != 2 {
		t.Fatalf("expected results sorted by task ID, got %d then %d", results[0].Task.ID, results[1].Task.ID)
	}
}

func TestHelperProcess(t *testing.T) {
	if os.Getenv("DISPATCH_HELPER_PROCESS") != "1" {
		return
	}

	args := os.Args
	for len(args) > 0 && args[0] != "--" {
		args = args[1:]
	}
	if len(args) < 3 {
		os.Exit(2)
	}

	gate := os.Getenv("DISPATCH_HELPER_GATE")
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
		"DISPATCH_HELPER_PROCESS=1 DISPATCH_HELPER_GATE=%s %s -test.run=TestHelperProcess -- block %d",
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
		t.Fatal("timed out waiting for runner results")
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
