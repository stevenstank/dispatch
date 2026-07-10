package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/stevenstank/dispatch/internal/remote"
	"github.com/stevenstank/dispatch/internal/runner"
	"github.com/stevenstank/dispatch/internal/task"
)

const usage = `Dispatch runs shell tasks concurrently on this machine.

Usage:
  dispatch run [flags] <command>...
  dispatch coordinator [flags]
  dispatch worker [flags]

Flags:
  -coordinator string
        coordinator TCP address for remote execution
  -file string
        read newline-delimited shell commands from a file ("-" for stdin)
  -parallel int
        number of tasks to run at once (default: number of CPUs)
  -timeout duration
        per-task timeout, for example 30s or 2m (default: no timeout)

Examples:
  dispatch run -parallel 2 "echo one" "sleep 1 && echo two"
  dispatch run -parallel 4 -file tasks.txt
  dispatch coordinator -listen 127.0.0.1:9000
  dispatch worker -coordinator 127.0.0.1:9000 -id 1
  dispatch run -coordinator 127.0.0.1:9000 "echo remote"
`

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "dispatch: %v\n", err)
		os.Exit(exitCode(err))
	}
}

func run(args []string, stdout io.Writer, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprint(stdout, usage)
		return nil
	}

	switch args[0] {
	case "run":
		return runTasks(args[1:], os.Stdin, stdout)
	case "coordinator":
		return runCoordinator(args[1:], stdout)
	case "worker":
		return runWorker(args[1:], stdout)
	default:
		return fmt.Errorf("unknown command %q\n\n%s", args[0], usage)
	}
}

func runTasks(args []string, input io.Reader, output io.Writer) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	parallelism := fs.Int("parallel", runtime.NumCPU(), "number of tasks to run at once")
	taskFile := fs.String("file", "", "read newline-delimited shell commands from a file")
	timeout := fs.Duration("timeout", 0, "per-task timeout")
	coordinatorAddr := fs.String("coordinator", "", "coordinator TCP address for remote execution")

	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w\n\n%s", err, usage)
	}

	commands, err := collectCommands(fs.Args(), *taskFile, input)
	if err != nil {
		return err
	}
	if len(commands) == 0 {
		return errors.New("at least one task command is required")
	}
	if *parallelism < 1 {
		return errors.New("-parallel must be at least 1")
	}

	tasks := make([]task.Task, len(commands))
	for i, command := range commands {
		tasks[i] = task.New(i+1, command)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var results []task.Result
	if *coordinatorAddr != "" {
		client := remote.NewClient(*coordinatorAddr)
		results, err = client.Submit(ctx, remote.SubmitRequest{
			Tasks:   tasks,
			Timeout: *timeout,
			Output:  output,
		})
		if err != nil {
			return err
		}
	} else {
		results = runner.Run(ctx, tasks, runner.Config{
			Parallelism: *parallelism,
			Timeout:     *timeout,
			Output:      output,
		})
	}

	writeSummary(output, results)
	if task.HasCancelled(results) {
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %v", runner.ErrTasksCancelled, ctx.Err())
		}
		return runner.ErrTasksCancelled
	}
	if task.HasFailed(results) {
		return runner.ErrTasksFailed
	}

	return nil
}

func runCoordinator(args []string, output io.Writer) error {
	fs := flag.NewFlagSet("coordinator", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	listenAddr := fs.String("listen", "127.0.0.1:9000", "coordinator TCP listen address")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w\n\n%s", err, usage)
	}

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()

	fmt.Fprintf(output, "coordinator listening on %s\n", listener.Addr().String())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	server := remote.NewCoordinatorServer(remote.Config{})
	return server.Serve(ctx, listener)
}

func runWorker(args []string, output io.Writer) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	coordinatorAddr := fs.String("coordinator", "", "coordinator TCP address")
	workerID := fs.Int("id", 1, "worker ID")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w\n\n%s", err, usage)
	}
	if *coordinatorAddr == "" {
		return errors.New("-coordinator is required")
	}

	fmt.Fprintf(output, "worker %d connecting to %s\n", *workerID, *coordinatorAddr)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return remote.RunWorker(ctx, remote.WorkerConfig{
		CoordinatorAddr: *coordinatorAddr,
		WorkerID:        *workerID,
	})
}

func collectCommands(args []string, file string, input io.Reader) ([]string, error) {
	commands := make([]string, 0, len(args))
	if file != "" {
		fileCommands, err := readTaskFile(file, input)
		if err != nil {
			return nil, err
		}
		commands = append(commands, fileCommands...)
	}

	for _, arg := range args {
		command := strings.TrimSpace(arg)
		if command == "" {
			return nil, errors.New("task command cannot be empty")
		}
		commands = append(commands, command)
	}

	return commands, nil
}

func readTaskFile(path string, stdin io.Reader) ([]string, error) {
	var input io.Reader
	var closeInput func() error
	switch path {
	case "-":
		input = stdin
		closeInput = func() error { return nil }
	default:
		file, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("open task file: %w", err)
		}
		input = file
		closeInput = file.Close
	}
	if closeInput != nil {
		defer closeInput()
	}

	var commands []string
	scanner := bufio.NewScanner(input)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		commands = append(commands, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read task file: %w", err)
	}

	return commands, nil
}

func writeSummary(output io.Writer, results []task.Result) {
	var succeeded, failed, cancelled int
	for _, result := range results {
		switch result.State {
		case task.StateSucceeded:
			succeeded++
		case task.StateFailed:
			failed++
		case task.StateCancelled:
			cancelled++
		}
	}

	fmt.Fprintf(output, "\nSummary: %d succeeded, %d failed, %d cancelled\n", succeeded, failed, cancelled)
	for _, result := range results {
		status := string(result.State)
		if result.ExitCode != 0 {
			status = fmt.Sprintf("%s exit=%d", status, result.ExitCode)
		}
		if result.Error != "" {
			status = fmt.Sprintf("%s error=%s", status, result.Error)
		}
		fmt.Fprintf(output, "task %d: %s (%s)\n", result.Task.ID, status, result.Duration.Round(time.Millisecond))
	}
}

func exitCode(err error) int {
	switch {
	case errors.Is(err, runner.ErrTasksFailed):
		return 1
	case errors.Is(err, runner.ErrTasksCancelled):
		return 130
	default:
		return 2
	}
}
