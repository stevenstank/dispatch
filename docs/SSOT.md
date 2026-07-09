# Dispatch — Single Source of Truth (SSOT)

**Status:** v0.1


Purpose: this is where architecture decisions, terminology, and conventions are recorded once, so the PRD stays about *what/why* and the codebase stays about *how*. If code and this doc disagree, this doc wins until updated — update it in the same PR/commit as the code change that caused the drift.

---

## 1. Terminology

Precise vocabulary matters — use these terms consistently in code, comments, and CLI output.

- **Task** — a single unit of work (one shell command) submitted by the user
- **Job** — (reserved for later) a group of related tasks submitted together, e.g. a batch file. Not yet implemented in Milestone 1 — a Milestone 1 batch is just "a list of tasks," not formally a Job entity yet.
- **Worker** — a process (later: possibly a separate machine) that executes tasks
- **Coordinator** — (from Milestone 2+) the process that accepts task submissions and assigns them to workers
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

## 3. Tech Stack (confirmed so far)

- **Language:** Go 1.26.1
- **Standard library first** — prefer stdlib (`os/exec`, `context`, `sync`, `net`) over third-party dependencies unless there's a specific, documented reason (e.g., `errgroup` for goroutine group management is acceptable and idiomatic)
- **Transport (Milestone 4+):** undecided — raw TCP vs gRPC is an open question (see PRD open questions). Decision to be logged here once made, with reasoning.

## 4. Conventions

These should be decided early and applied consistently. Fill in as established:

- **Error handling:** wrap contextual errors with `fmt.Errorf("...: %w", err)` and expose sentinel errors only for CLI-level outcomes callers need to map to exit codes.
- **Concurrency patterns:** Milestone 1 uses a fixed worker pool fed by a task channel, with a buffered results channel sized to the task count. This keeps the execution model explicit and prepares naturally for later worker/coordinator terminology.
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
