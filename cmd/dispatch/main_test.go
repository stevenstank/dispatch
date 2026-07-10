package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stevenstank/dispatch/internal/remote"
	"github.com/stevenstank/dispatch/internal/runner"
)

func TestRunPrintsUsageWithoutCommand(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer

	err := run(nil, &stdout, &bytes.Buffer{})

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !strings.Contains(stdout.String(), "Usage:") {
		t.Fatalf("expected usage output, got:\n%s", stdout.String())
	}
}

func TestRunRejectsUnknownCommand(t *testing.T) {
	t.Parallel()

	err := run([]string{"missing"}, &bytes.Buffer{}, &bytes.Buffer{})

	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), `unknown command "missing"`) {
		t.Fatalf("expected unknown command error, got %v", err)
	}
}

func TestRunTasksRejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "missing commands",
			args: nil,
			want: "at least one task command is required",
		},
		{
			name: "empty command",
			args: []string{""},
			want: "task command cannot be empty",
		},
		{
			name: "invalid parallelism",
			args: []string{"-parallel", "0", "echo hello"},
			want: "-parallel must be at least 1",
		},
		{
			name: "invalid timeout",
			args: []string{"-timeout", "nope", "echo hello"},
			want: "invalid value",
		},
		{
			name: "missing task file",
			args: []string{"-file", filepath.Join(t.TempDir(), "missing.txt")},
			want: "open task file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := runTasks(tt.args, strings.NewReader(""), &bytes.Buffer{})
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("expected error containing %q, got %v", tt.want, err)
			}
		})
	}
}

func TestCollectCommandsCombinesTaskFileAndArgs(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "tasks.txt")
	content := strings.Join([]string{
		"# comment",
		" echo from-file ",
		"",
		"echo second",
	}, "\n")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write task file: %v", err)
	}

	got, err := collectCommands([]string{" echo from-arg "}, path, strings.NewReader(""))
	if err != nil {
		t.Fatalf("collect commands: %v", err)
	}

	want := []string{"echo from-file", "echo second", "echo from-arg"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestCollectCommandsReadsStdinTaskFile(t *testing.T) {
	t.Parallel()

	got, err := collectCommands(nil, "-", strings.NewReader("\n# comment\necho one\n echo two \n"))
	if err != nil {
		t.Fatalf("collect commands: %v", err)
	}

	want := []string{"echo one", "echo two"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestRunTasksSucceedsAndWritesSummary(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}
	t.Parallel()

	var output bytes.Buffer

	err := runTasks([]string{"-parallel", "1", "echo hello"}, strings.NewReader(""), &output)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	got := output.String()
	for _, want := range []string{
		"[task 1] [stdout] hello",
		"Summary: 1 succeeded, 0 failed, 0 cancelled",
		"task 1: succeeded",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected output to contain %q, got:\n%s", want, got)
		}
	}
}

func TestRunTasksCanSubmitToRemoteCoordinator(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := remote.NewCoordinatorServer(remote.Config{})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() {
		_ = server.Serve(ctx, listener)
	}()
	t.Cleanup(func() {
		_ = listener.Close()
	})

	go func() {
		_ = remote.RunWorker(ctx, remote.WorkerConfig{
			CoordinatorAddr: listener.Addr().String(),
			WorkerID:        1,
		})
	}()
	waitForRemoteWorkers(t, server, 1)

	var output bytes.Buffer
	err = runTasks([]string{"-coordinator", listener.Addr().String(), "echo remote"}, strings.NewReader(""), &output)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	got := output.String()
	for _, want := range []string{
		"[task 1] [stdout] remote",
		"Summary: 1 succeeded, 0 failed, 0 cancelled",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected output to contain %q, got:\n%s", want, got)
		}
	}
}

func TestRunTasksReturnsFailedErrorForFailedCommand(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}
	t.Parallel()

	err := runTasks([]string{"exit 7"}, strings.NewReader(""), &bytes.Buffer{})

	if !errors.Is(err, runner.ErrTasksFailed) {
		t.Fatalf("expected ErrTasksFailed, got %v", err)
	}
	if got := exitCode(err); got != 1 {
		t.Fatalf("expected exit code 1, got %d", got)
	}
}

func TestRunTasksReturnsCancelledErrorForTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell command in this test uses POSIX syntax")
	}
	t.Parallel()

	err := runTasks([]string{"-timeout", "20ms", "sleep 1"}, strings.NewReader(""), &bytes.Buffer{})

	if !errors.Is(err, runner.ErrTasksCancelled) {
		t.Fatalf("expected ErrTasksCancelled, got %v", err)
	}
	if got := exitCode(err); got != 130 {
		t.Fatalf("expected exit code 130, got %d", got)
	}
}

func TestExitCodeMapsErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "failed tasks", err: runner.ErrTasksFailed, want: 1},
		{name: "cancelled tasks", err: runner.ErrTasksCancelled, want: 130},
		{name: "other error", err: errors.New("bad input"), want: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := exitCode(tt.err); got != tt.want {
				t.Fatalf("expected %d, got %d", tt.want, got)
			}
		})
	}
}

func waitForRemoteWorkers(t *testing.T, server *remote.CoordinatorServer, want int) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if server.RegisteredWorkers() >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for %d remote workers; got %d", want, server.RegisteredWorkers())
}
