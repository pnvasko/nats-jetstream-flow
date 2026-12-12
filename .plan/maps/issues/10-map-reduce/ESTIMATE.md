# Effort estimate: distributed map-reduce

Map: [Distributed map-reduce](../../futures/10-map-reduce.md)
Estimated: 2026-12-12, after charting and the JetStream research (ticket 01) and before any grilling ticket was settled.

**Assumptions**
- One experienced Go developer who knows this repo and NATS JetStream.
- The standing decisions in the map's Notes hold: medium scale, a nested Job tree of any depth, durable progress with several Collector instances, and at-least-once delivery.
- The ranges are wide because the design is still open. Re-estimate once the tickets listed under "What moves the number most" are resolved; the range should then narrow to about ±25%.

## 1. Planning (finishing this map)

| Work | Count | Effort |
|---|---|---|
| Grilling tickets 02–09 | 8 | about 1 session each, 45–90 min of the user's time |
| Prototype ticket 10: public Go API | 1 | 1–2 sessions |
| Task ticket 11: memory cost of the deduplication window | 1 | 1 agent session, no user time |
| Tickets still to come from Not yet specified (throttling, tracing, Worker operations, example and tests, package name) | about 3–5 | about 1 session each |
| `/to-spec` | 1 | 1 session |

**Total: about 14–18 sessions, roughly 12–20 hours of user time.** Once ticket 02 is resolved, most of the other tickets can run in parallel.

## 2. Implementation (after the spec)

| Piece | Days |
|---|---|
| Job/Task/Result message format: IDs (root, parent, Job, Task), limits carried in headers, payload encoding | 1–2 |
| Splitter: consume the source, `Split`, publish Tasks, mark the split finished, ack the source, handle duplicates | 2–3 |
| Worker: Task timeout, deadline and cancel checks, `InProgress` for long Tasks, always one final Result (`failed` on the last attempt), split into a Child Job | 3–4 |
| Collector: Job state in KV, idempotent counting, ownership, `Finish` at most once, a deadline timer that survives restarts | 5–8 |
| Nested Job tree: Child Job reports back, inherits the parent's deadline, statistics roll up | 3–5 |
| Result storage: stream or fold, plus Object Store for MB-sized Results | 1–3 |
| Cancellation across the tree | 2–3 |
| Status, progress and statistics in KV, plus a query API | 1–2 |
| Test setup: pinned NATS server 2.12 in Docker (nothing pins a version today) | 0.5–1 |
| Integration and failure tests: crash, redelivery, timeouts, restart, duplicates | 5–8 |
| Reference example (search → boards → items) and docs | 2–3 |
| **Subtotal** | **26–42** |
| Hardening: distributed edge cases found late, +20–30% | 5–12 |
| **Total** | **~30–55 developer-days (about 6–11 weeks)** |

Coding agents shorten the writing. They don't much shorten testing the failure cases or the review, and those dominate here. Section 3 estimates the agent-assisted case.

## 3. Implementation with coding agents

In this case agents write the code and tests, one ticket per pull request. The developer writes no code, but specifies, reviews, debugs and decides.

| Piece | Solo (days) | With agents (days) | Why the gain is that size |
|---|---|---|---|
| Message format | 1–2 | 0.5 | Mechanical; the spec fixes it |
| Splitter | 2–3 | 1 | Mostly glue around existing `StreamSource` |
| Worker | 3–4 | 1–2 | Clear contract; timeout edge cases still need checking |
| Collector | 5–8 | 3–5 | Races and restart behaviour must be debugged, not just written |
| Nested Job tree | 3–5 | 2–3 | Correctness across levels |
| Result storage | 1–3 | 0.5–1.5 | Mechanical once the model is chosen |
| Cancellation | 2–3 | 1 | |
| Status and statistics | 1–2 | 0.5 | |
| Test setup (NATS 2.12 in Docker) | 0.5–1 | 0.25 | |
| Failure tests | 5–8 | 3–5 | Agents write tests fast; flaky timing tests and wall-clock runs don't speed up |
| Reference example and docs | 2–3 | 0.5–1 | Agents do this well |
| **Subtotal** | **26–42** | **13–21** | |
| Hardening (late edge cases) | 5–12 | 4–8 | Barely shrinks: finding the bug is the slow part |
| **Total** | **30–55** | **17–29 (about 3.5–6 weeks)** | |

**Running agents in parallel** could save about another week of calendar time. That only helps after the message format and the Collector's Job state are stable, because everything depends on them. After that, Splitter, Worker, status, cancellation and the example can be built at the same time. From that point the limit is the reviewer's throughput.

**The halving holds only if:**
1. **The spec is precise.** If an agent meets an undecided question mid-build and guesses, the guess costs days later. Take such questions back to this map rather than letting the agent decide.
2. **There is a real NATS 2.12 server agents can test against.** Nothing pins a server version today. Without one, agents can't verify their own work and the estimate drifts back toward the solo numbers. Set it up first.
3. **Pieces are small**: one per ticket, each its own pull request with its own tests.
4. **Review is independent of the agent that wrote the code.** Tests written by the code's own author share its mistakes, which matters most for "`Finish` at most once" and idempotent Result counting. Use `.independent-review` or `/code-review`.

**What doesn't change**
- **Planning**: about 14–18 sessions, 12–20 hours of user time.
- **Developer review**: about 1–2 h per piece, so **about 15–25 h** across about 11 pieces plus fixes, on top of planning.

**Calibration** (weak): the semaphore (PR #6) and mutex bucket (PR #8) were each built with agents and merged on 2026-12-12. Git shows only their final commits, though, and the semaphore built on an earlier prototype in `potential_new_block/`, so history understates the true effort. Treat the per-piece numbers as judgement, not measurement. Recalibrate after the first two map-reduce pieces land. The Collector and the nested tree are less self-contained, so they carry the wider ranges.

## What moves the number most

1. **Collector and nested tree.** These are about 40% of the work and carry most of the risk: restart-safe completion tracking across several instances, `Finish` at most once, and Child Jobs reporting back. Tickets: [Completion tracking](02-completion-tracking.md), [Nested Job tree mechanics](04-nested-job-tree.md).
2. **NATS 2.12 features** (scheduled messages, atomic batch publish, counters). They simplify the design, but `nats.go` v1.56 has no helpers for them, so it means hand-written header code and a 2.12 server minimum. Avoiding them costs about +3–5 days: a deadline sweeper and read-modify-write counting. Ticket: [Enforcing the Task timeout and the Job deadline](05-timeout-mechanics.md).
3. **Result storage.** One model is cheapest; supporting both a stream and a fold adds about +2–4 days. Ticket: [Where Results live until Finish](03-result-storage.md).
4. **Tree depth.** Any depth costs little more than two fixed levels in code, but more in tests.

## Ways to cut it

- A first version without cancellation saves about 2–3 days.
- Tracing and `Limiter` hooks can wait for a second version.
