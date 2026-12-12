---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [01]
undermined_by: [02, 03, 04]
assignee:
---

# Subject, stream, consumer and KV layout

## Question

How are Jobs, Tasks, Results and control messages laid out in NATS?

- **Subject scheme**: pipeline name, stage or level, Job ID, Task ID. Can a Task's subject route by key, such as a board ID, so the right Workers take it?
- **Streams**: one stream or several (tasks / results / control), and the retention of each (work-queue vs limits).
- **Consumers**: one shared durable consumer per role, or one per Job.
- **KV and Object Store buckets**: naming, and how all of this repeats down the nested Job tree.

Builds on [JetStream capabilities](01-jetstream-capabilities.md). It can be undermined by [Completion tracking](02-completion-tracking.md), [Where Results live until Finish](03-result-storage.md) and [Nested Job tree mechanics](04-nested-job-tree.md).
