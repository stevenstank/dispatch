package worker

import (
	"bytes"
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
)

func TestWorkerExecutesSuccessfulTask(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}
	t.Parallel()

	var output bytes.Buffer
	w := New(7, Config{Output: &output})

	result := w.Execute(context.Background(), task.New(1, "echo hello"))

	if result.State != task.StateSucceeded {
		t.Fatalf("expected succeeded, got %s error %q", result.State, result.Error)
	}
	if result.ExitCode != 0 {
		t.Fatalf("expected exit code 0, got %d", result.ExitCode)
	}
	if !strings.Contains(output.String(), "[task 1] [system] started on worker 7") {
		t.Fatalf("expected worker ID in output, got:\n%s", output.String())
	}
}

func TestWorkerReturnsFailedResultForNonZeroExit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}
	t.Parallel()

	w := New(1, Config{Output: &bytes.Buffer{}})

	result := w.Execute(context.Background(), task.New(1, "exit 7"))

	if result.State != task.StateFailed {
		t.Fatalf("expected failed, got %s", result.State)
	}
	if result.ExitCode != 7 {
		t.Fatalf("expected exit code 7, got %d", result.ExitCode)
	}
}

func TestWorkerCancelsTaskOnTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}
	t.Parallel()

	w := New(1, Config{
		Timeout: 20 * time.Millisecond,
		Output:  &bytes.Buffer{},
	})

	result := w.Execute(context.Background(), task.New(1, "sleep 1"))

	if result.State != task.StateCancelled {
		t.Fatalf("expected cancelled, got %s", result.State)
	}
}

func TestWorkerAttributesStdoutAndStderr(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}
	t.Parallel()

	var output bytes.Buffer
	w := New(1, Config{Output: &output})

	result := w.Execute(context.Background(), task.New(1, "echo hello && echo problem >&2"))

	if result.State != task.StateSucceeded {
		t.Fatalf("expected succeeded, got %s", result.State)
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
