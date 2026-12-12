# JetStream capabilities the map-reduce design depends on

Research for the map-reduce planning map (ticket `10-map-reduce/01-jetstream-capabilities`).
Researched 2026-12-12 against primary sources only: the NATS docs source (`nats-io/nats.docs`, the
content of docs.nats.io), the ADRs (`nats-io/nats-architecture-and-design`), the `nats-server` source
and release notes (tags v2.11.0, v2.12.0, v2.14.0, main at v2.15.x), and the `nats.go` v1.56.0 source
(`jetstream` package).

Server versions used below: **2.11** (per-message TTL, KV per-key TTL), **2.12** (scheduling,
atomic batch, counters), **2.14** (fast batch, recurring schedules). Latest tagged server at research
time: v2.15.3.

## Summary table

| # | Topic | Available since | In nats.go v1.56 `jetstream` |
|---|-------|-----------------|------------------------------|
| 1 | Payload: 1 MB default `max_payload`; KV value unlimited but capped by it; Object Store chunks 128 KiB | always | `KeyValueConfig.MaxValueSize`, `jetstream.ObjectStore` |
| 2 | Per-message TTL; KV per-key TTL with observable purge marker | 2.11 | `WithMsgTTL`, `KeyTTL`, `KeyValueConfig.LimitMarkerTTL` |
| 3 | Delayed message (`@at`) | 2.12.0 | `WithScheduleAt` + `WithScheduleTarget` |
| 4 | Atomic batch publish, max 1000 msgs, 10 s timeout | 2.12.0 | Config flag only; **no publisher helper** |
| 5 | KV CAS (`Create`/`Update`); counter streams | CAS always; counters 2.12.0 | CAS yes; counters: `PubAck.Value` only, **no helper** |
| 6 | AckWait, MaxDeliver, BackOff, `InProgress`, `NakWithDelay`, MAX_DELIVERIES advisory | all long-standing (2.2 to 2.10.4) | all exposed |
| 7 | `Nats-Msg-Id` dedup, default window 2 min | 2.2.0 | `WithMsgID`, `StreamConfig.Duplicates` |
| 8 | Filtered consumers, `FilterSubjects` | 2.10.0 for multi-filter | `ConsumerConfig.FilterSubjects` |

---

## 1. Payload limits

**Short answer**

- `max_payload` defaults to **1 MB** (`MAX_PAYLOAD_SIZE = 1024*1024` in `server/const.go`). The docs
  say it is configurable up to 64 MB, but "not recommended" above 8 MB; the server source warns
  at `MAX_PAYLOAD_MAX_SIZE = 8 MB` and notes it "may enforce/reject max_payload above this value" in
  the future. It must be `<= max_pending` (default 64 MB). It applies to client and leafnode payloads.
- A JetStream message (header + body) is limited to `min(max_payload, stream max_msg_size)`
  (`server/jetstream_batching.go`, v2.12.0, `ErrMaxPayload` / `JSStreamMessageExceedsMaximum`).
- **KV value size**: `KeyValueConfig.MaxValueSize` is documented in nats.go as "If not specified,
  the default is -1 (unlimited)". A KV value is one stream message, so in practice it is bounded by
  `max_payload` (1 MB by default). KV has no chunking.
- **Object Store** is the documented route for large payloads: files are "stored and transmitted in
  chunks, allowing files of arbitrary size". Default chunk size is **128 KiB** (ADR-20;
  `objDefaultChunkSize` in nats.go `jetstream/object.go`). It is "not a distributed storage system":
  all files in a bucket have to fit on the target file system. A chunk must also fit in `max_payload`.
  Individual objects have no size cap in the docs. There is no per-object TTL in the sources I read.

**Min server version**: `max_payload` and KV/Object Store are long-standing JetStream features
predating 2.11. Not confirmed: the exact server version that introduced Object Store (I did not
find it stated in the sources I read).

**Sources**
- https://github.com/nats-io/nats-server/blob/main/server/const.go (`MAX_PAYLOAD_SIZE`, `MAX_PAYLOAD_MAX_SIZE`)
- https://github.com/nats-io/nats.docs/blob/master/running-a-nats-service/configuration/README.md (`max_payload` row)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go (`MaxValueSize`)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/object.go (`objDefaultChunkSize`)
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-20.md
- https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/object-store/obj_store.md

---

## 2. Per-message TTL and KV per-key TTL

**Short answer**

- **Per-message TTL** (ADR-43): publisher sets the `Nats-TTL` header (seconds or a Go duration like
  `1h`; `never` opts out of `MaxAge`). Stream needs `AllowMsgTTL: true` (can be enabled later, not
  disabled). Minimum TTL is **1 second**; invalid values reject the publish. nats.go:
  `jetstream.WithMsgTTL(d)`.
- **Observability on a plain stream**: expiry is silent by default. Only if the stream sets
  `SubjectDeleteMarkerTTL` (>= 1 s) does the server leave a marker message when the **last message
  for a subject** expires, with header `Nats-Marker-Reason: MaxAge`. ADR-43 says it "doesn't describe
  any other way to observe expiry events", and that `Remove`/`Purge` markers are "not currently
  implemented" for plain streams as of 2.14 (KV writes its own purge markers).
- **KV per-key TTL** (ADR-48, ADR-8): enabled per bucket via `KeyValueConfig.LimitMarkerTTL` (>= 1 s;
  sets `allow_msg_ttl` and `subject_delete_marker_ttl`; nats.go checks `AccountInfo().API.Level >= 1`
  and returns `ErrLimitMarkerTTLNotSupported` otherwise). The TTL is set **only on `Create`** via
  `jetstream.KeyTTL(d)` (it "cannot be changed later"). ADR-48: "do not accept a TTL" on `Put`, as
  older revisions could come back when the TTL expires. `Purge` accepts `PurgeTTL`; `Delete` with a
  TTL returns `ErrTTLOnDeleteNotSupported`.
- **A TTL expiry is observable in KV**: the server writes a marker with `Nats-Marker-Reason: MaxAge`;
  nats.go `kv.go` maps it to a `KeyValuePurge` entry, so a `Watch` delivers an event for the expired
  key (the marker itself then lives `LimitMarkerTTL` and is removed). Without `LimitMarkerTTL` the key
  just vanishes with no event ("It is required for per-key TTL to work and for watcher to notify
  about TTL expirations", nats.go `kv.go` doc).
- **Could either signal a Job deadline?** Yes, in principle: `Create("job.<id>.deadline", ..., KeyTTL(d))`
  in a bucket with `LimitMarkerTTL` and a Collector watching `job.*.deadline` for `KeyValuePurge`.
  Caveats, all from the sources: (a) the TTL floor is 1 s; (b) the marker is delivered via a normal
  watch, so a watcher that is not running while the marker lives (for `LimitMarkerTTL`) can miss it,
  though a fresh `Watch` replays current state and would see the marker only if it still exists;
  (c) I found **no documented guarantee on expiry timing precision** (when exactly after the TTL the
  server removes the message), so treat it as approximate. Not confirmed from sources: precision and
  jitter of expiry. Scheduled messages (section 3) are a more direct deadline timer.
- Counter streams cannot use per-message TTLs (ADR-49).

**Min server version**: **2.11.0** (API level 1). Stream `allow_msg_ttl` is present in the v2.11.0
source.

**Sources**
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-43.md
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-48.md
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-8.md
- https://github.com/nats-io/nats.docs/blob/master/release_notes/whats_new_211.md
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go (`LimitMarkerTTL`, marker handling ~line 965 and ~1290)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv_options.go (`KeyTTL`, `PurgeTTL`)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/jetstream_options.go (`WithMsgTTL`)

---

## 3. Delayed or scheduled messages

**Short answer**

- **Yes.** Publish a message with header `Nats-Schedule: @at <RFC3339 time>` and
  `Nats-Schedule-Target: <subject>`; the stream "will essentially hold onto a message and publish it
  again at a later time". A time in the past is sent immediately. nats.go v1.56:
  `js.PublishMsg(ctx, msg, jetstream.WithScheduleAt(t), jetstream.WithScheduleTarget("jobs.x.deadline"))`.
- Stream needs `AllowMsgSchedules: true` (can be enabled on existing streams, not disabled; API level
  2). `Nats-Schedule-TTL` / `WithScheduleTTL` additionally needs `AllowMsgTTL`.
- **Persistence**: the schedule is an ordinary stored stream message (replicated per the stream's
  replicas), so it lives in the stream, not in a process. ADR-51 only implies recovery after outage
  ("a schedule missed during a server outage is sent once the server recovers") and does not state a
  durability guarantee outright. Survives *client* restarts by construction.
- **Constraints (ADR-51)**: one schedule per subject (so use a unique schedule subject per Job, e.g.
  `jobs.<id>.sched`); target subject must be covered by the same stream; not allowed on mirrored or
  sourced streams, or with Discard New; **not combinable with counter streams** (ADR-49). A schedule
  stops if its schedule message is removed by *any* limit (`MaxAge` shorter than the fire time deletes
  it; `MaxMsgs`, `MaxBytes`, `DiscardOld` can too). Interest-retention streams are worst: no consumer
  interest means the schedule is not stored. Use Limits retention (or a separate stream). The server
  forces `Nats-Rollup: sub` on schedule messages, so the stream implicitly allows rollups and clears
  `DenyPurge`.
- Recurring (`@every`, cron), time zones, subject sampling, `Nats-Schedule-Rollup` are **2.14.0**; only
  the single `@at` form matters here.
- This is the right primitive for a Job deadline timer: the Splitter publishes
  `@at <deadline>` to a `deadline` subject; the Collector consumes it and finishes with
  `deadline_exceeded`. If the Job finishes early, the timer message still fires, so the Collector must
  ignore it for finished Jobs (or purge the schedule subject, which cancels it: the schedule is removed
  when its message is removed). Cancelling by purging the schedule subject is my inference from "A
  schedule stops once its schedule message is removed from storage"; it is not stated as a cancel API.

**Min server version**: **2.12.0** for `@at` (the `@at ` parser and `Nats-Schedule*` constants exist
in the v2.12.0 `server/stream.go`; ADR-51: "Initial scheduling shipped in 2.12.0").

**Sources**
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-51.md
- https://github.com/nats-io/nats.docs/blob/master/release_notes/whats_new_212.md
- https://github.com/nats-io/nats.docs/blob/master/release_notes/whats_new_214.md
- https://github.com/nats-io/nats-server/blob/v2.12.0/server/stream.go (`JSSchedulePattern`, `@at ` parsing)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/jetstream_options.go (`WithScheduleAt`, `WithScheduleTarget`)

---

## 4. Atomic batch publish

**Short answer**

- **Yes**, all-or-nothing publish of N messages into one stream (ADR-50). Stream flag
  `AllowAtomicPublish` (`allow_atomic`; sets API level 2). Protocol: every message carries
  `Nats-Batch-Id` (UUID, <= 64 chars) and `Nats-Batch-Sequence` (1, 2, 3, ... no gaps); the last carries
  `Nats-Batch-Commit: 1` (stored) or `eob` (commit without storing the final message; `eob` is 2.14).
  The first message is sent as a request and gets an error or a zero-byte ack; the commit gets the
  PubAck.
- **Limits**: max **1000 messages per batch**; **50 batches in flight per stream**, **1000 per server**
  (error 10210 beyond that); an idle batch is abandoned after **10 s** (with an advisory
  `io.nats.jetstream.advisory.v1.stream_batch_abandoned`, reasons `timeout`, `large`, `incomplete`,
  `unsupported`). These are server defaults (`streamDefaultMaxBatch*` in v2.12.0 `stream.go`) and
  operator-configurable (`jetstream { max_batch_size, max_batch_inflight_per_stream,
  max_batch_inflight_total, max_batch_timeout }` per `JetStreamLimits` in `opts.go`).
- **Constraints**: `Nats-Expected-Last-Msg-Id` unsupported (10177); `Nats-Expected-Last-Sequence` only on
  the first message; `Nats-Expected-Last-Subject-Sequence` only if no earlier batch message writes the
  same subject. Not allowed on mirrors; on `PersistMode: async` streams batches fail. `Nats-Msg-Id`
  was rejected in 2.12.0; from **2.12.1** it is accepted, and a duplicate ID in a batch fails the commit
  with 10201 (ADR-50 wording; I read it as a duplicate within the batch or against the window).
- **Fit for the Splitter**: "N Tasks plus a `split sealed` record" fits if N+1 <= 1000 and every message goes
  to **one stream** (Tasks and the seal record would need subjects in the same stream). Over 1000
  Tasks per Job needs several batches, which are individually atomic but not jointly. The ~1k Tasks per Job in the map's scale is right at
  the limit.
- **Client**: nats.go v1.56.0 `jetstream` has only the config flag `StreamConfig.AllowAtomicPublish`
  (and `AllowBatchPublish` for 2.14 fast ingest). **I found no batch publisher API, and no
  `Nats-Batch-*` constants, in v1.56.0.** The caller would set the headers and do the
  request/ack handshake by hand with `nc.RequestMsg` / `js.PublishMsg`. Not confirmed: whether a
  later nats.go or the `orbit.go` module provides a helper.
- Fast batch publish (`AllowBatchPublish`) is a different, non-atomic flow-controlled feature, **2.14.0**.

**Min server version**: **2.12.0** (dedup with `Nats-Msg-Id` inside batches: 2.12.1).

**Sources**
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-50.md
- https://github.com/nats-io/nats.docs/blob/master/release_notes/whats_new_212.md
- https://github.com/nats-io/nats-server/blob/v2.12.0/server/stream.go (`streamDefaultMaxBatch*`)
- https://github.com/nats-io/nats-server/blob/v2.12.0/server/opts.go (`JetStreamLimits`)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/stream_config.go (`AllowAtomicPublish`, `AllowBatchPublish`)

---

## 5. KV optimistic concurrency and counters

**Short answer**

- **CAS exists**: `kv.Create(ctx,key,val)` (fails with `ErrKeyExists`), `kv.Update(ctx,key,val,revision)`
  (compare-and-set on the last revision; mismatch returns an error, `mapRevisionMismatch`). Implemented
  with `Nats-Expected-Last-Subject-Sequence` (2.3.1) on a plain publish. Each attempt is one
  publish round trip, so a CAS loop is get + update = 2 round trips per attempt, with retries
  when another writer wins.
- **Throughput with ~1k Results updating one key**: **I found no published benchmark or figure** in the
  docs, ADRs or release notes, and I did not measure one (no nats-server available locally). Facts that
  bound it: all writes to one key go to one stream leader, which serializes them (and with R3 each
  write waits for Raft commit); under CAS each failed attempt costs a wasted round trip. My inference
  (not a sourced claim): with k concurrent writers contending on one revision, only one succeeds per
  round, so total work grows roughly as k^2 attempts in the worst case; 1k writers on one key is a
  hot-spot design to avoid. Recommend measuring on the target cluster if the design keeps it.
- **Counters** (ADR-49): a stream with `AllowMsgCounter: true` (creation-only, cannot change later)
  treats each message as an increment. Publish with header `Nats-Incr: +1` (signed integer; 0 valid)
  to a subject; the leader loads the last message on the subject, adds the value, stores the new
  total as body `{"val":"<n>"}`, and the **PubAck carries the new total in `val`**. Server-side, atomic,
  **no read-modify-write cycle** and no contention retries. Uses `big.Int`. Counter streams can be
  sourced/mirrored/aggregated.
- **Constraints**: all subjects in the stream must be counters; Limits retention only; no Discard New,
  no per-message TTL, no message schedules, no `Nats-Rollup`, no `Nats-Expected-*` headers (so no CAS on
  a counter); the reading client needs `AllowDirect`. Reset = publish a negative of the current total then purge the subject.
  It is **a stream, not a KV bucket**: ADR-49 argues "against putting them in KV core".
- **Client**: nats.go v1.56.0 `jetstream` exposes `StreamConfig.AllowMsgCounter` and `PubAck.Value`
  (`json:"val"`), but **no `Nats-Incr` constant or Increment helper**. Set the header by hand
  (`msg.Header.Set("Nats-Incr", "+1")`) and read `pubAck.Value`. ADR-49 proposes an Orbit
  counter client; not confirmed whether it is released.
- So counters **can replace** read-modify-write for "N of M Results arrived" counting (one `Nats-Incr:+1`
  per terminal Result, check `Value == N`). Caveat: publishing is at-least-once, and `Nats-Msg-Id`
  dedup is available on counter streams as far as the sources show (the ADR lists the incompatible
  features and dedup is not among them, but it does not say it is supported either: not confirmed), so a
  retried publish could double-count. Treat the dedup interplay as unconfirmed.

**Min server version**: CAS: 2.3.1. Counters: **2.12.0** (API level 2).

**Sources**
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-49.md
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-8.md
- https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/headers.md
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go (`Create`, `Update`, `updateRevision`)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/publish.go (`PubAck.Value`)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/stream_config.go (`AllowMsgCounter`)

---

## 6. Consumer delivery controls

**Short answer** (all long-standing; defaults confirmed in `server/consumer.go`)

- **AckWait**: default **30 s** (`JsAckWaitDefault`); "only effective when `BackOff` is not configured".
- **MaxDeliver**: default **-1** (unlimited). "Messages that have reached the maximum delivery count
  will stay in the stream" (docs): a retained message is not deleted.
- **BackOff**: list of delays for redelivery on **ack timeout** (not on `Nak`). Length must be
  `<= MaxDeliver` (else error `JSConsumerMaxDeliverBackoff`); if MaxDeliver is larger, the last delay
  repeats. It **overrides AckWait entirely**: the first value becomes the AckWait. 2.7.1+.
- **InProgress()**: sends `+WPI`; resets the redelivery timer by another AckWait (BackOff-aware step).
  Use it as a heartbeat for long Tasks. It does not itself bound total time; a Task timeout has to be
  enforced by the Worker.
- **Nak** redelivers immediately (not subject to AckWait/BackOff); **`NakWithDelay(d)`** redelivers after
  `d`. **`Term()`** stops redelivery regardless of MaxDeliver; **`TermWithReason(r)`** adds a reason to
  the `MSG_TERMINATED` advisory (**2.10.4+**; ignored on older servers).
- **MAX_DELIVERIES advisory**: `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<consumer>`, type
  `io.nats.jetstream.advisory.v1.max_deliver`, payload fields: `stream`, `consumer`, `stream_seq`,
  `deliveries`, `domain` (and the standard id/timestamp). Emitted once when a message hits its delivery
  limit (`hasMaxDeliveries` / `notifyDeliveryExceeded` in `consumer.go`).
- **Can it drive a `failed` Result?** Partly. It carries only the **stream sequence**, not the message
  body or subject, so the Collector side must fetch the original Task by sequence
  (`stream.GetMsg(seq)`), and that only works while the message is still in the stream. It is published
  as an ordinary core NATS message (the docs list it under "Optional Events and Advisories"; I found no
  statement that advisories are persisted or redelivered), so a listener that is down at that moment
  misses it. Conclusion from sources: usable as a trigger, but not a sole guarantee. A safer
  "exactly one terminal Result" design is for the Worker itself to check
  `msg.Metadata().NumDelivered` against its limit on the last attempt and publish `failed` before
  `Term()`; keep the advisory as a backstop for crashed Workers. That recommendation is design
  inference, not a documented pattern.
- Related defaults: `MaxAckPending` default **1000** (applies across all subscriptions of the consumer;
  `-1` = unlimited).

**Min server version**: AckWait/MaxDeliver 2.2.0; BackOff 2.7.1; `TermWithReason` and `MSG_TERMINATED`
advisory 2.10.4 (per nats.go doc); `MAX_DELIVERIES` advisory predates 2.10 (listed in the API
reference; I did not pin its introduction version).

**Sources**
- https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md
- https://github.com/nats-io/nats.docs/blob/master/using-nats/jetstream/model_deep_dive.md (ack types table)
- https://github.com/nats-io/nats.docs/blob/master/using-nats/jetstream/nats_api_reference.md (advisory subjects)
- https://github.com/nats-io/nats-server/blob/main/server/consumer.go (`JsAckWaitDefault`, `JsDefaultMaxAckPending`, `hasMaxDeliveries`, `notifyDeliveryExceeded`)
- https://github.com/nats-io/nats-server/blob/main/server/jetstream_events.go (`JSConsumerDeliveryExceededAdvisory`)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/message.go (`Nak`, `NakWithDelay`, `InProgress`, `Term`, `TermWithReason`)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/consumer_config.go

---

## 7. Deduplication

**Short answer**

- Publisher sets header `Nats-Msg-Id` (nats.go: `jetstream.WithMsgID(id)`). The server drops a message
  whose ID was already seen **in that stream within the duplicate window**; the PubAck then has
  `Duplicate: true` and the original sequence. Only the ID is consulted, not the body.
- **Window**: `StreamConfig.Duplicates`; default **2 minutes** (`StreamDefaultDuplicatesWindow`). Rules in
  `server/stream.go`: must be >= 100 ms; cannot exceed `MaxAge` (if set; the default shrinks to MaxAge
  when MaxAge is smaller); cannot exceed any server `JetStreamLimits.Duplicates` cap. The docs "caution
  against large windows" (IDs are tracked by the server for the whole window).
- **Scope**: per stream, keyed by ID only (include the Job/Task id in it). Different subjects in one stream
  share the ID space.
- **Fit**:
  - Re-published Results: fits when the retry happens within the window (use `<jobID>/<taskID>/result`
    as the ID). A redelivery after the window (e.g. a Task redelivered after a long AckWait/BackOff) is
    **not** deduplicated, so Collector-side idempotency (e.g. KV `Create` per Result key, which is
    unbounded in time) is still needed.
  - Re-split Jobs: only when re-split happens inside the window; otherwise needs the same KV
    `Create`-style marker. A long Job deadline (minutes to hours) exceeds the default 2 minutes, and
    raising the window to match costs server memory per ID and needs `MaxAge >= window`.
  - Within atomic batches: `Nats-Msg-Id` accepted from 2.12.1 (see section 4).
  - `Nats-Expected-Last-Msg-Id` also exists (2.2.0) but is not allowed in batches.

**Min server version**: **2.2.0**.

**Sources**
- https://github.com/nats-io/nats.docs/blob/master/using-nats/jetstream/model_deep_dive.md (Message Deduplication)
- https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/headers.md
- https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/streams.md (`DuplicateWindow`)
- https://github.com/nats-io/nats-server/blob/main/server/stream.go (`StreamDefaultDuplicatesWindow`, window validation)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/publish.go (`Duplicate`, `WithMsgID`)

---

## 8. Consumer scaling

**Short answer**

- **No official sizing guidance found.** I searched the docs, ADR-34/42/60 and the release notes for
  statements on the cost or recommended count of consumers and found none. So there is **no sourced
  number** for "one consumer per Job" versus "one shared consumer". Not confirmed: per-consumer memory
  and CPU cost, and how many consumers a stream or account can carry; `MaxConsumers` is configurable
  (default -1, unlimited) on a stream.
- What the sources do establish:
  - Each consumer is a server-side object with its own state (delivery floor, pending, redelivery map)
    that is replicated like the stream. Ephemeral consumers get `InactiveThreshold` 5 s by default
    (`JsDeleteWaitTimeDefault`) and are cleaned up automatically; durable ones persist until deleted
    (or until a set `InactiveThreshold`, which applies to durables too since 2.9).
  - **`FilterSubjects`** (ADR-34): list of filters, **2.10.0+**, exclusive with `FilterSubject`; filters
    **must not overlap each other** (error 10136) and must fit the stream's subjects. It can be changed
    on an existing consumer (docs "Editable: Yes" for FilterSubject(s)). No numeric limit on the number of filters
    is documented (not confirmed in source). Per-filter permissions: a single filter uses
    `$JS.API.CONSUMER.CREATE.{stream}.{consumer}.{filter}`; multiple filters use the generic
    `CONSUMER.DURABLE.CREATE` subject, so fine-grained ACLs by filter do not work with multiple filters.
  - **A shared consumer** with `MaxAckPending` is flow control across all its pullers (default 1000), so
    one slow/large Task consumes a slot.
  - A **stream-per-purpose with subject-based routing** (e.g. `jobs.<id>.tasks`) and a single shared Worker
    consumer with a wildcard filter keeps consumer count constant; per-Job *ephemeral* consumers on a
    Results subject (for the Collector to await one Job's Results) are the intended cheap use of
    `InactiveThreshold`. This is design reasoning on the facts above, not a documented recommendation.
- **Decision-relevant**: since the source gives no scaling data, the design should either benchmark
  a few thousand ephemeral per-Job consumers on the target server or avoid depending on it.

**Min server version**: filtered consumers 2.2.0; `FilterSubjects` 2.10.0.

**Sources**
- https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-34.md
- https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md
- https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/streams.md (`MaxConsumers`)
- https://github.com/nats-io/nats-server/blob/main/server/consumer.go (`JsDeleteWaitTimeDefault`, filter validation errors)
- https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/consumer_config.go (`FilterSubjects`, `InactiveThreshold`)

---

## Local fact: which nats-server the repo's tests run against

**Not pinned anywhere.** The repo has no Docker, compose, CI workflow, Makefile or version file. The tests
assume an already running server: test helpers call `nats.Connect(nats.DefaultURL)`
(`/test_helpers.go:42`, `/coordination/test_utils.go:53`, `/examples/metrics_test.go:922`); `coordination/test_utils.go`
also sets `DSN=nats://localhost:4222`. The only version statement is `README.md` line 69: "A running NATS
server with JetStream enabled. Per-key TTLs (`coordination.Mutex.TryLock` with a TTL) need NATS Server 2.11
or higher." `coordination/mutex.go:110` and `coordination/mutex_lease_test.go` also refer to "NATS 2.11+"
per-key TTL. So the documented floor is **2.11**, and the actual version used is whatever the developer
runs locally (not discoverable from the repo). Using scheduling, atomic batch or counters raises that
floor to **2.12** (and must be stated in the README).
