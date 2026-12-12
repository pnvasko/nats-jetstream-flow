---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [02, 04]
undermined_by: [05]
assignee:
---

# Cancelling a Job from outside

## Question

How does a caller cancel a Job that is in flight, and what happens across the tree?

- **The API**: cancel by Root Job ID only, or any Job ID?
- **Signal**: how cancellation is recorded (the Job state record in KV?) and propagated to Child Jobs.
- **Workers**: how they notice. Checking before `Run`, a KV watch that cancels `ctx` mid-`Run`, or both?
- **Tasks still queued**: are they skipped or terminated?
- **Finishing a cancelled Job**: does the Collector still call `Finish` with status `cancelled` and partial Results, the same way it does at the deadline?

Builds on [Completion tracking and the Job state record](02-completion-tracking.md) and [Nested Job tree mechanics](04-nested-job-tree.md).
