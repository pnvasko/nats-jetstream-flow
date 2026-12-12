---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [02, 11]
undermined_by: []
assignee:
---

# Delivery, duplicates and Finish at most once

## Question

Under at-least-once delivery, how does each step stay correct when messages repeat?

- **Source message redelivered**: does the Job ID derive from the source message so a re-split is a no-op?
- **Acking the source message**: after every Task is durably published? After the Job finishes?
- **Duplicate Results** after a Worker crash and redelivery: how are they not double-counted?
- **Finish at most once**: how it is guaranteed (ownership via `coordination.Mutex` or a compare-and-set on the Job state record), and what happens when `Finish` itself fails or the process dies mid-`Finish`.
- **Deduplication mechanism for publishes**: a long `Nats-Msg-Id` window sized to the longest allowed Root Job deadline (memory cost; caps per-Job deadlines; `MaxAge` >= window), or a KV `Create` marker per Job and Task (no time bound). Whichever wins, Collector-side processing of a *redelivered* Result must stay idempotent, because the window never sees consumer redeliveries.
- **Idempotency guidance**: what the spec tells users about their `Split`, `Run` and `Finish`.

Builds on [Completion tracking and the Job state record](02-completion-tracking.md). Needs [the measured memory cost of a long deduplication window](11-dedup-window-memory.md) to weigh the window option.
