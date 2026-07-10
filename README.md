# Dispatch

Dispatch is a distributed task runner written in Go. The project starts as a single-machine task runner and evolves into a production-inspired distributed system while exploring concurrency, networking, fault tolerance, and distributed systems concepts.

## Current Status

Stage 2 — In-Process Coordinator + Worker (Implemented)

Implemented:
- Parallel task execution
- Configurable worker pool
- Task timeouts
- Task cancellation
- Real-time stdout/stderr streaming
- File-based task input
- In-process Coordinator scheduling
- In-process Worker execution
- Automated tests

## Usage

Run commands directly:

```sh
go run ./cmd/dispatch run -parallel 2 "echo one" "echo two"
```

Run commands from a file:

```sh
go run ./cmd/dispatch run -parallel 2 -file tasks.txt
```

Example failure:

```sh
./dispatch run "echo Start" "false"
```

## Project Stages

### Stage 1 — Single Machine

A concurrent task runner capable of executing multiple tasks on a single machine.

Topics:
- Goroutines
- Channels
- Worker pools
- Context cancellation
- Process execution
- Testing

### Stage 2 — In-Process Coordinator + Worker

Separate scheduling from execution while still running on one machine in one process.

Topics:
- Coordinator-owned task scheduling
- Worker-owned command execution
- Backward-compatible CLI behavior
- Context cancellation across scheduler and workers
- Testable boundaries for future transport work

Deferred:
- TCP communication
- Heartbeats and health checks
- Retries and reassignment
- Streaming logs

### Stage 3 — Production Systems

Introduce reliability and operational concerns found in production distributed systems.

Topics:
- Fault tolerance
- Failure detection
- Recovery
- Scheduling
- Observability
- Scalability

## Testing

Dispatch follows a Test-Driven Development (TDD) workflow.

```sh
go test ./...
go test -race ./...
go vet ./...
go build ./cmd/dispatch
```
