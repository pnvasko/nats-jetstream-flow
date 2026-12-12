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

Coding agents shorten the writing. They don't much shorten testing the failure cases or the review, and those dominate here.

## What moves the number most

1. **Collector and nested tree.** These are about 40% of the work and carry most of the risk: restart-safe completion tracking across several instances, `Finish` at most once, and Child Jobs reporting back. Tickets: [Completion tracking](02-completion-tracking.md), [Nested Job tree mechanics](04-nested-job-tree.md).
2. **NATS 2.12 features** (scheduled messages, atomic batch publish, counters). They simplify the design, but `nats.go` v1.56 has no helpers for them, so it means hand-written header code and a 2.12 server minimum. Avoiding them costs about +3–5 days: a deadline sweeper and read-modify-write counting. Ticket: [Enforcing the Task timeout and the Job deadline](05-timeout-mechanics.md).
3. **Result storage.** One model is cheapest; supporting both a stream and a fold adds about +2–4 days. Ticket: [Where Results live until Finish](03-result-storage.md).
4. **Tree depth.** Any depth costs little more than two fixed levels in code, but more in tests.

## Ways to cut it

- A first version without cancellation saves about 2–3 days.
- Tracing and `Limiter` hooks can wait for a second version.
