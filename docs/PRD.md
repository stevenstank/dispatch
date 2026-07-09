# Dispatch — Product Requirements Document

**Status:**  — v0.1
**Owner:** stevenstank

---

## 1. Summary

Dispatch is a distributed task execution system, controlled entirely via CLI. A user submits shell tasks (single commands or batches); Dispatch schedules them across a pool of workers — first on a single machine, later across multiple machines over a network — and reports status, output, and results back to the user in real time.

It is a systems/infrastructure project, not a product. The goal is to demonstrate real backend engineering: concurrency correctness, protocol design, fault tolerance, and distributed coordination — without a web UI or REST API surface.

## 2. Problem Statement

Running many independent tasks (builds, data jobs, batch scripts, tests) efficiently requires:
- Running them concurrently, safely, without one bad task taking down the batch
- Knowing what succeeded, what failed, and why
- Not being stuck babysitting a terminal — the ability to check status/logs asynchronously
- At scale, distributing tasks across more than one machine when a single box isn't enough

Existing tools solve slices of this (`xargs -P`, `make -j`, CI runners, Bazel remote execution) but each is either too narrow (local-only) or too heavyweight (full CI system) to build and understand end-to-end. Dispatch is a minimal, from-scratch system that grows from "local parallel runner" into "distributed task execution system," so the learner owns every layer.

## 3. Goals

- Learn and demonstrate correct Go concurrency (goroutines, channels, context cancellation, sync primitives)
- Design a client-server protocol from scratch (no HTTP/REST framework as a crutch)
- Build a system that tolerates failure: a crashed worker or task should not corrupt system state or hang the system
- Progress naturally into distributed-systems concepts: multiple workers across machines, heartbeats/health checks, retry semantics, at-least-once vs exactly-once execution tradeoffs
- End up with something demonstrably impressive: "I designed and built a distributed task execution system in Go" as a real, defensible claim

## 4. Non-Goals (v1 and near-term)

- No web UI or REST API (CLI only, at least through the milestones currently planned)
- No general-purpose scheduling algorithm sophistication (priority queues, fairness policies) — v1 is FIFO/simple parallelism
- No authentication/security hardening in early milestones (revisit once networked)
- No persistence/durability guarantees in Milestone 1 (in-memory state is fine to start)
- Not aiming to replace or compete with real tools (Bazel, Nomad, Celery) — this is a learning-scoped reimplementation of their core ideas

## 5. Users

Primarily the builder (you) — but designed as if it were a real internal tool a small engineering team might use to fan out batch jobs (e.g., running a test suite across shards, processing a batch of files, running data pipeline steps).

## 6. Milestone Roadmap

This is the living roadmap. Each milestone should be demoable and reviewed before moving to the next. Details for each milestone are fleshed out just-in-time, not all upfront.

| # | Milestone | Core Concepts |
|---|-----------|----------------|
| 1 | Single-machine parallel task runner | goroutines, worker pools, output attribution, context cancellation |
| 2 | Client/server split (still one machine) | custom protocol design, IPC, serialization |
| 3 | Task lifecycle & state management | state machines, correctness under concurrency, task IDs |
| 4 | Networked workers (multi-machine) | TCP/RPC, connection handling, network failure modes |
| 5 | Worker health & fault tolerance | heartbeats, timeouts, retry policy, task reassignment |
| 6 | Observability | structured logging, metrics, tracing task execution |
| 7 | Scaling the coordinator | coordinator statelessness, avoiding single point of failure |
| 8 | Distributed coordination | leader election or partitioning, consistency tradeoffs |

Milestones 4+ are where this shifts from "concurrent programming" to genuine "distributed systems."

## 7. Success Criteria

- Each milestone has working, demoable functionality with no known data races (`go test -race` clean) or goroutine leaks
- System behavior under failure (killed worker, killed task, network partition once relevant) is deliberate and documented, not accidental
- By Milestone 5+, a demo can show: kill a worker mid-task, watch the system detect it and recover, without the coordinator crashing or hanging

## 8. Open Questions (to resolve as we go)

- At-least-once vs exactly-once task execution — which do we target, and what does that imply for idempotency?
- Transport protocol: raw TCP with custom framing, or gRPC? (tradeoff: learning value of raw sockets vs. speed of using gRPC)
- How much task state persists across a coordinator restart, if any, before Milestone 6+?

These will be answered explicitly in the SSOT as decisions are made — not left implicit in code.
