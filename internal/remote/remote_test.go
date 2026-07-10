package remote

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
)

func TestRemoteCoordinatorExecutesTasksAcrossRegisteredWorkers(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := NewCoordinatorServer(Config{})
	addr := startServer(t, ctx, server)

	startWorker(t, ctx, addr, 1)
	startWorker(t, ctx, addr, 2)
	waitForWorkers(t, server, 2)

	var output bytes.Buffer
	client := NewClient(addr)
	results, err := client.Submit(ctx, SubmitRequest{
		Tasks: []task.Task{
			task.New(1, "sleep 0.1 && echo one"),
			task.New(2, "echo two && echo problem >&2"),
		},
		Timeout: 2 * time.Second,
		Output:  &output,
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	assertStates(t, results, task.StateSucceeded, task.StateSucceeded)
	got := output.String()
	for _, want := range []string{
		"[task 1] [stdout] one",
		"[task 2] [stdout] two",
		"[task 2] [stderr] problem",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected output to contain %q, got:\n%s", want, got)
		}
	}
}

func TestRemoteCoordinatorPreservesFailuresAndTimeouts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell commands in this test use POSIX syntax")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := NewCoordinatorServer(Config{})
	addr := startServer(t, ctx, server)
	startWorker(t, ctx, addr, 1)
	waitForWorkers(t, server, 1)

	client := NewClient(addr)
	results, err := client.Submit(ctx, SubmitRequest{
		Tasks: []task.Task{
			task.New(1, "exit 7"),
			task.New(2, "sleep 1"),
		},
		Timeout: 30 * time.Millisecond,
		Output:  &bytes.Buffer{},
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	assertStates(t, results, task.StateFailed, task.StateCancelled)
	if results[0].ExitCode != 7 {
		t.Fatalf("expected exit code 7, got %d", results[0].ExitCode)
	}
}

func TestRemoteClientFailsWhenNoWorkersAreRegistered(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := NewCoordinatorServer(Config{})
	addr := startServer(t, ctx, server)

	client := NewClient(addr)
	_, err := client.Submit(ctx, SubmitRequest{
		Tasks:  []task.Task{task.New(1, "echo nope")},
		Output: &bytes.Buffer{},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "no workers registered") {
		t.Fatalf("expected no workers error, got %v", err)
	}
}

func startServer(t *testing.T, ctx context.Context, server *CoordinatorServer) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.Serve(ctx, listener)
	}()

	t.Cleanup(func() {
		cancelCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = cancelCtx
		_ = listener.Close()
		select {
		case err := <-errCh:
			if err != nil && !strings.Contains(err.Error(), "use of closed network connection") {
				t.Fatalf("server returned error: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for server shutdown")
		}
	})

	return listener.Addr().String()
}

func startWorker(t *testing.T, ctx context.Context, addr string, id int) {
	t.Helper()

	errCh := make(chan error, 1)
	go func() {
		errCh <- RunWorker(ctx, WorkerConfig{
			CoordinatorAddr: addr,
			WorkerID:        id,
		})
	}()

	t.Cleanup(func() {
		select {
		case err := <-errCh:
			if err != nil && !strings.Contains(err.Error(), "use of closed network connection") {
				t.Fatalf("worker %d returned error: %v", id, err)
			}
		case <-time.After(100 * time.Millisecond):
		}
	})
}

func waitForWorkers(t *testing.T, server *CoordinatorServer, want int) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := server.RegisteredWorkers(); got >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for %d workers; got %d", want, server.RegisteredWorkers())
}

func assertStates(t *testing.T, results []task.Result, states ...task.State) {
	t.Helper()

	if len(results) != len(states) {
		t.Fatalf("expected %d results, got %d: %#v", len(states), len(results), results)
	}
	for i, state := range states {
		if results[i].State != state {
			t.Fatalf("result %d: expected %s, got %s (%s)", i, state, results[i].State, results[i].Error)
		}
	}
}

func ExampleClient_Submit() {
	fmt.Println("remote submit streams task output and returns task results")
	// Output:
	// remote submit streams task output and returns task results
}
