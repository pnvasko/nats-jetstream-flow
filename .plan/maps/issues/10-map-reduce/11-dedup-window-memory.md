---
type: task
mode: AFK
status: claimed
map: ../../futures/10-map-reduce.md
blocked_by: []
undermined_by: []
assignee: Claude (agent)
---

# Measure the memory cost of a long deduplication window

## Question

How much server memory does JetStream's `Nats-Msg-Id` duplicate tracking cost per tracked ID? The answer should let us project the cost of a window long enough to cover a Root Job deadline at our scale.

[Delivery, duplicates and Finish at most once](06-delivery-and-duplicates.md) has to choose between a long duplicate window and a KV marker per Job and Task. The [JetStream research](01-jetstream-capabilities.md) found no published figure; the docs only "caution against large windows".

## What to do

The agent can do this alone: Docker is available locally.

1. Run NATS server 2.12.x in one of two ways:
   - Docker `nats:2.12` with `-js -m 8222`.
   - Embedded `github.com/nats-io/nats-server/v2` in a throwaway Go program under the scratchpad. This one gives precise `runtime.MemStats`.

   Use a file-storage stream with `Duplicates` = 1 h and `MaxAge` >= 1 h.
2. Publish N messages with unique `Nats-Msg-Id`s (N = 100k, 500k, 1M) and small payloads. Use IDs shaped like the real ones, e.g. `<rootJobID>/<jobID>/<taskID>/result` with xid-style IDs, so their length is realistic.
3. After each N, record the server's memory: `/varz` `mem`, or heap-in-use when embedded. Subtract a baseline taken from a control stream with no message IDs, so message storage itself is excluded.
4. Check whether purging or deleting messages releases the tracked IDs before the window ends, under both WorkQueue and Limits retention.
5. Check whether the tracked IDs survive a server restart, and what the restart costs in time and memory.

## Done when

The answer records:
- Bytes per tracked ID, for the ID shape used.
- A projection formula: memory ≈ bytes-per-ID × IDs-per-Job × Jobs-per-window. Here IDs-per-Job ≈ 2 × Tasks (Task + Result), plus Child Jobs.
- A worked example at ~1k Tasks per Job for a few Job rates.
- The answers to steps 4 and 5.
- The exact server version and the script, linked rather than pasted.
