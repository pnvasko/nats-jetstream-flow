---
type: research
status: resolved
map: ../../futures/10-map-reduce.md
blocked_by: []
undermined_by: []
assignee:
---

# JetStream capabilities the map-reduce design depends on

## Question

What do the NATS server and `nats.go` v1.56 actually offer for the mechanisms this design will lean on? Answer from primary sources (NATS docs, ADRs, server/client release notes, `nats.go` source), with the minimum server version for each feature:

1. **Payload limits**: the default and maximum message size (`max_payload`), the KV value size limit, and the Object Store as the route for MB-sized Results.
2. **Per-message TTL and KV per-key TTL** (server 2.11+): semantics and whether a TTL expiry is observable (delete markers, a watch event). Could either signal a Job deadline?
3. **Delayed or scheduled messages** (server 2.12?): can a message be published now for delivery at time T? That would be a deadline timer that survives process restarts.
4. **Atomic batch publish** (server 2.12?): can a Splitter publish N Tasks plus a "split sealed" record all-or-nothing? What are the limits on batch size?
5. **KV optimistic concurrency** (`Update` with revision, `Create`): throughput when ~1k Results update one key, and whether KV counters (2.12 distributed counters, `AllowMsgCounter`) can replace read-modify-write cycles.
6. **Consumer delivery controls**: `AckWait`, `MaxDeliver`, `BackOff`, `InProgress()` for long Tasks, `Nak` with delay, and the advisory (`$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES`) emitted when a message runs out of deliveries. Can it drive a `failed` Result?
7. **Deduplication**: the `Nats-Msg-Id` duplicate window, its defaults and limits, and whether it fits deduplicating re-split Jobs and re-published Results.
8. **Consumer scaling**: the cost of many filtered consumers (one per Job?) against one shared consumer with subject filters, plus `FilterSubjects` (multi-filter) limits.

Also record which NATS server version the repo's tests and examples run against, if it's discoverable locally.

## Answer

1. **Payload**: `max_payload` defaults to 1 MB (docs: configurable to 64 MB, not recommended above 8 MB). A KV value has no own limit (`MaxValueSize` -1) but is one message, so effectively 1 MB. Object Store chunks at 128 KiB and takes arbitrary sizes, so use it for MB-sized Results.
2. **TTL** (2.11): `Nats-TTL` (min 1 s) needs `AllowMsgTTL`. KV per-key TTL is set on `Create` only (`KeyTTL`) and needs bucket `LimitMarkerTTL`; expiry then shows up as a `KeyValuePurge` watch event. Plain-stream expiry is silent. A KV key could signal a deadline; expiry precision is not documented.
3. **Scheduled messages** (2.12.0): yes. `Nats-Schedule: @at <time>` plus a target subject, in nats.go as `WithScheduleAt` and `WithScheduleTarget`, on a stream with `AllowMsgSchedules`. It is a stored message, so it is durable. One schedule per subject, and Limits retention is needed. This is the best deadline timer.
4. **Atomic batch** (2.12.0): yes, with `AllowAtomicPublish`. Max 1000 messages per batch, 50 in flight per stream, 10 s idle timeout, all in one stream. nats.go v1.56 has only the config flag and no publisher helper, so the headers are hand-rolled.
5. **KV CAS**: `Create` and `Update(revision)` are available. There is no published throughput figure for ~1k writers on one key, and it is a hot spot. Counters (2.12.0) are server-side atomic via `Nats-Incr`, and `PubAck.Value` returns the total. They are a separate stream, not KV, with no helper in v1.56. Dedup of retried increments is unconfirmed.
6. **Delivery controls**: AckWait defaults to 30 s, MaxDeliver to -1, and BackOff overrides AckWait (applies to timeouts, not Nak). `InProgress` resets the timer, `NakWithDelay` delays, and `TermWithReason` needs 2.10.4. The `MAX_DELIVERIES` advisory carries only `stream_seq` and `deliveries`, goes out as a core message, and the message must be fetched by sequence. It is a backstop, not a sole driver of `failed`.
7. **Dedup** (2.2.0): `Nats-Msg-Id` per stream, default window 2 min (>= 100 ms, <= MaxAge). The window is configurable (`StreamConfig.Duplicates`) from 100 ms up to the stream's `MaxAge` and any server cap. It can cover a long Job deadline, at the cost of server memory per tracked ID and a per-stream window that caps the longest allowed Job deadline. It only deduplicates publishes; a redelivered message to a consumer still needs idempotent processing. (Corrected 2026-12-12: the earlier "short retries only" read the 2-minute default as a limit.)
8. **Consumer scaling**: no official sizing guidance or numeric limits found. `FilterSubjects` (2.10.0) filters must not overlap. Benchmark before relying on a consumer per Job.

**Local fact**: tests connect to `nats.DefaultURL` and need an externally running server. No version is pinned (no Docker, CI or Makefile). The README states a floor of 2.11. Scheduling, batch and counters would raise it to 2.12.

Full findings: [docs/research/jetstream-capabilities.md](../../../../docs/research/jetstream-capabilities.md) on `main` (merged in PR #7).
