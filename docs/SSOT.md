# Dispatch — Single Source of Truth (SSOT)

**Status:** v0.2


Purpose: this is where architecture decisions, terminology, and conventions are recorded once, so the PRD stays about *what/why* and the codebase stays about *how*. If code and this doc disagree, this doc wins until updated — update it in the same PR/commit as the code change that caused the drift.

---

## 1. Terminology

Precise vocabulary matters — use these terms consistently in code, comments, and CLI output.

- **Task** — a single unit of work (one shell command) submitted by the user
- **Job** — (reserved for later) a group of related tasks submitted together, e.g. a batch file. Not yet implemented in Milestone 1 — a Milestone 1 batch is just "a list of tasks," not formally a Job entity yet.
- **Worker** — the component that executes one task at a time. In Stage 3 it can run as a standalone process connected to a Coordinator over TCP.
- **Coordinator** — the component that accepts task submissions and assigns them to workers. In Stage 3 it can run as a TCP server that accepts worker registrations and client task submissions.
- **Task state** — one of: `pending`, `running`, `succeeded`, `failed`, `cancelled` (finalize exact set in Milestone 1 implementation)

## 2. Architecture Decisions Log

Record decisions as they're made, with the reasoning — not just the conclusion. Format: Decision, Date, Context, Alternatives considered, Reasoning.

### ADR-000: Template
- **Decision:**
- **Date:**
- **Context:**
- **Alternatives considered:**
- **Reasoning:**

> Real entries start once Milestone 1 design decisions are made (e.g., worker pool pattern chosen, output-attribution approach, cancellation strategy). Fill these in as you build — this log is the proof-of-thinking that makes the project defensible in an interview or code review.

### ADR-001: Test-driven development workflow
- **Decision:** Dispatch adopts strict test-driven development for Milestone 2 and every milestone after it.
- **Date:** 2026-07-09
- **Context:** Milestone 1 was implemented first and then backfilled with comprehensive tests. Future milestones need stronger correctness pressure because the project is moving toward protocol design, task state management, networked workers, and failure handling.
- **Alternatives considered:** Implementation-first development with tests after; partial TDD for only high-risk packages; strict TDD for all externally observable behavior.
- **Reasoning:** Strict TDD keeps distributed-systems behavior explicit before implementation, reduces accidental feature creep, and gives every milestone a durable regression suite. Each new behavior must start with a failing test, then the minimum implementation, then refactoring while the suite remains green.

### ADR-002: In-process Coordinator and Worker split for Stage 2
- **Decision:** Stage 2 introduces explicit `Coordinator` and `Worker` components as in-process Go packages. The CLI remains backward compatible and still runs tasks locally, but scheduling now belongs to the Coordinator and command execution belongs to Workers.
- **Date:** 2026-07-10
- **Context:** Dispatch needs to evolve from a local worker pool into a distributed task runner. Before adding IPC, networking, task lifecycle persistence, heartbeats, or retries, the code needs a clean boundary between the component that schedules tasks and the component that executes them.
- **Alternatives considered:** Keep the Stage 1 runner as the primary abstraction; introduce networked client/server immediately; split into in-process Coordinator and Worker first.
- **Reasoning:** The in-process split gives Stage 3 and later stages a stable architectural boundary without introducing distributed-system mechanics early. It preserves Stage 1 CLI behavior, keeps tests deterministic, and allows future transport/protocol work to wrap an existing domain boundary instead of discovering one during networking.

### ADR-003: TCP distributed execution for Stage 3
- **Decision:** Stage 3 uses raw TCP with newline-delimited JSON messages for Coordinator, Worker, and CLI client communication.
- **Date:** 2026-07-10
- **Context:** Dispatch needs its first real distributed execution path while preserving the Stage 2 Coordinator/Worker boundary. The project goal favors owning protocol design before considering higher-level RPC frameworks.
- **Alternatives considered:** Keep all execution in-process; use gRPC immediately; use raw TCP with a small typed message envelope.
- **Reasoning:** Raw TCP plus JSON keeps the implementation transparent, standard-library-only, easy to test, and sufficient for registration, task submission, task execution, output streaming, and final results. Heartbeats, retries, failure detection, TLS, authentication, metrics, and scheduling optimization are explicitly deferred.

## 3. Tech Stack (confirmed so far)

- **Language:** Go 1.26.1
- **Standard library first** — prefer stdlib (`os/exec`, `context`, `sync`, `net`) over third-party dependencies unless there's a specific, documented reason (e.g., `errgroup` for goroutine group management is acceptable and idiomatic)
- **Transport (Milestone 4+):** undecided — raw TCP vs gRPC is an open question (see PRD open questions). Decision to be logged here once made, with reasoning.

## 4. Conventions

These should be decided early and applied consistently. Fill in as established:

- **Error handling:** wrap contextual errors with `fmt.Errorf("...: %w", err)` and expose sentinel errors only for CLI-level outcomes callers need to map to exit codes.
- **Concurrency patterns:** Stage 3 keeps Coordinator-owned scheduling with one goroutine per available Worker. A Worker may be in-process or remote behind the same `Execute(context.Context, task.Task)` boundary. TCP writes that can be shared by multiple goroutines must be serialized with a mutex.
- **Logging:** (structured vs plain, and library choice, once Milestone 6 is reached — or earlier if you want logging discipline from day one)
- **Testing:** Dispatch uses TDD. For each new behavior: write a failing test, run it and verify the expected failure, implement the minimum production code, refactor with tests green, then repeat. Every milestone must pass `go test ./...`, `go test -race ./...`, and `go vet ./...` before it is considered complete. Prefer deterministic standard-library tests with no network, clock, or filesystem dependence unless that dependency is the behavior under test. Use temporary directories, injected readers/writers, context cancellation, and helper subprocesses to keep tests isolated.
- **CLI conventions:** subcommand-first CLI. Milestone 1 uses `dispatch run [flags] <command>...`; flags are lowercase words (`-parallel`, `-timeout`, `-file`). Exit code `0` means all tasks succeeded, `1` means at least one task failed, `2` means CLI/input error, and `130` means cancellation.

## 5. Non-negotiables

Things that should hold true across every milestone, regardless of what else changes:

- No data races (`go test -race` clean at all times)
- No goroutine leaks — every goroutine must have a clear exit condition
- Ctrl+C / cancellation must be handled gracefully at every milestone where the system runs longer than an instant
- One task's failure never silently kills or corrupts the state of others
- No milestone is complete until the tests define and verify its behavior first.

## 6. Milestone Decision Snapshots

As each milestone finishes, add a short entry here summarizing what was actually built and any deviations from the PRD's plan. This turns the SSOT into a real changelog of design evolution, not just a plan.

### Milestone 1 — Single-machine parallel task runner
- **Status:** Implemented
- **Key decisions:** `Task` is a small value type with an integer ID and shell command string. Execution uses a fixed in-process worker pool. Output is streamed in real time and prefixed with task ID plus stream name (`stdout`, `stderr`, or `system`) so concurrent logs remain attributable. Ctrl+C/SIGTERM and per-task timeouts use `context.Context`; cancelled tasks end in `cancelled`, failed commands end in `failed`, successful commands end in `succeeded`. A post-implementation test hardening pass added unit, CLI, integration, concurrency, cancellation, timeout, worker-pool, output-attribution, exit-code, and invalid-input coverage.
- **Deviations from plan:** None. Milestone 1 remains local and in-memory; no formal Job entity, coordinator, worker process, network protocol, or persistence has been introduced. One incorrect behavior was fixed during test hardening: per-task timeout cancellation now produces the cancellation exit path instead of a successful CLI result.

### Stage 2 — In-process Coordinator + Worker architecture
- **Status:** Implemented
- **Key decisions:** `internal/coordinator` owns task scheduling and cancellation of queued work. `internal/worker` owns shell command execution, output attribution, exit-code capture, and per-task timeout handling. `internal/runner` remains as a compatibility facade so existing Stage 1 tests and CLI behavior continue to work while the project moves toward explicit Coordinator/Worker terminology.
- **Deviations from plan:** Stage 2 remains single-process and single-machine. No TCP, custom protocol framing, heartbeats, retries, persistence, separate worker process, or distributed execution was added.

### Stage 3 — TCP distributed execution
- **Status:** Implemented
- **Key decisions:** `internal/protocol` defines newline-delimited JSON envelopes. `internal/remote` provides a TCP Coordinator server, a Worker client that registers with the Coordinator, and a CLI client that submits tasks. `dispatch coordinator` starts the TCP Coordinator, `dispatch worker` starts a standalone Worker process, and `dispatch run -coordinator <addr>` submits tasks remotely. Local `dispatch run` remains backward compatible.
- **Deviations from plan:** None within scope. Stage 3 intentionally does not include heartbeats, worker failure detection, retries, load balancing, persistent storage, authentication, TLS, fault tolerance, metrics, or observability.
