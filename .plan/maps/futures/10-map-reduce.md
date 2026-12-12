---
type: map
blocked_by: []
undermined_by: []
assignee: Vasilii Pavlov
---

# Distributed map-reduce

<details>
<summary>Original idea (as invoked)</summary>

distribution map reduce:
source (get message from NATS) -> Split -> Create task in Nats queue -> workers consume task, complete, publish result (lib worker only base logic consume/run(get function as params)/publish) -> Collector wait task finish , aggregate result  and finish operation (save into db, puplish Nats , etc)
- limit for all operation (sec)
- limit for one operation (sec)

</details>

## Destination

A written spec for a reusable map-reduce package in this library: Go API, subject/stream/KV layout, completion tracking, timeout, cancellation and failure behaviour. It comes with a reference example (search → boards → items) that replaces `examples/map_reduce.go`. Planning only: once the frontier is empty, feed this map to `/to-spec` and implementation tickets.

## Notes

- **Domain**: Go library on NATS JetStream (`nats.go` v1.56). It builds on the existing `flow` package (StreamSource, Split, Sink) and the `coordination` package (KV store, Mutex, WaitGroup, Counter, Limiter). Vocabulary lives in [GLOSSARY.md](../../../GLOSSARY.md): Job, Root Job, Child Job, Task, Result, Splitter, Worker, Collector, Job deadline, Task timeout, Job statistics.
- **Skills**: `grilling` + `domain-modeling` for every grilling ticket. Use `codebase-design` when the public API is on the table.
- **Effort estimate** (2026-12-12): planning about 14–18 sessions; implementation about 30–55 developer-days solo, or about 17–29 days with coding agents. Full breakdown and what drives it: [ESTIMATE.md](../issues/10-map-reduce/ESTIMATE.md). Re-estimate after tickets 02–05 are resolved.
- **Tickets**: `.plan/maps/issues/10-map-reduce/NN-<slug>.md`, with frontmatter `type`, `status` (`open`/`claimed`/`resolved`), `blocked_by`, `undermined_by` (tickets whose answer could invalidate this one) and `assignee` (the claim).
- **Standing decisions from charting** (2026-12-12). Every ticket must respect these:
  - **Library roles take user functions.** The library owns the plumbing: the Splitter (consume source → user `Split` → publish Tasks), the Worker (consume Task → user `Run` → publish Result) and the Collector (track completion, enforce limits → user `Finish`). It never knows about databases or business payloads.
  - **Limits are set per Job.** The Job deadline and Task timeout travel with the Job and its Tasks, and instance-level defaults apply when a Job doesn't set them.
  - **Motivating case.** A search is stored in the DB; CDC publishes it to NATS. A Splitter cuts it into per-board Tasks. Each board Worker splits its board into per-item Tasks, the item Workers run, and the Collector saves to the DB or publishes to the next subject.
  - **Multi-stage is required, as a nested Job tree.** A Task either returns a Result or splits into a Child Job. The Child Job's outcome *is* that Task's Result. The tree can be any depth, and the Root Job deadline bounds every descendant. Rationale: [ADR 0001](../../../docs/adr/0001-multi-stage-map-reduce-as-nested-job-tree.md).
  - **Scale: medium.** About 1k Tasks per Job, with Results in the MB range, so "hold every Result in memory and then Finish" is not a given.
  - **Every Task ends in exactly one terminal Result** (`ok` / `failed` / `timed_out`), so the Collector always counts to N.
  - **When the Job deadline passes**, the Collector still calls `Finish` with the Results it has and a `deadline_exceeded` status. Workers drop Tasks whose Job deadline has expired.
  - **Job progress is durable**, kept in NATS KV rather than process memory. Several Collector instances can run, and `Finish` is called at most once per Job.
  - **Built-in persistence is only Job statistics**, written to NATS KV. Job status and progress are also queryable through NATS KV. Everything else belongs to the user's `Finish`.
  - **Delivery is at-least-once**, and the spec includes idempotency guidance.

## Decisions so far

<!-- one line per closed ticket: [title](link): gist -->
- [JetStream capabilities the map-reduce design depends on](../issues/10-map-reduce/01-jetstream-capabilities.md): Server 2.12+ gives scheduled `@at` messages (durable Job-deadline timer), atomic batch publish (max 1000 msgs, one stream, no nats.go helper) and counters (no helper); KV per-key TTL (2.11) is watchable; `max_payload` is 1 MB so MB Results need Object Store; MAX_DELIVERIES advisory carries only the stream seq, so it is a backstop for `failed`; no official consumer-scaling data; tests run against an unpinned local server (README floor 2.11).

## Not yet specified

- **Throttling hooks**: per-client or per-user limits on Job or Task intake via `coordination.Limiter`, as in the old search-workflow notes. Where the hook sits depends on the API shape.
- **Tracing**: carrying one trace across Root Job → Child Jobs → Tasks → Results, and what counts as a span.
- **Worker operations**: concurrency per Worker, backpressure, and draining in-flight Tasks at shutdown.
- **Reference example and testing**: how the search → boards → items example is built, how the package is tested (embedded NATS server? failure injection for timeouts and redelivery), and what happens to `examples/map_reduce.go` and `scatter_gather.go`.
- **Package name and placement** in the module.
- **Observability beyond Job statistics**: OTel metrics, if any.

## Out of scope

- **Built-in output targets** (DB writers, etc.): `Finish` is user code, and the library only saves Job statistics.
- **Exactly-once `Finish` under every failure mode**: at-least-once delivery plus idempotency guidance is enough for now.
