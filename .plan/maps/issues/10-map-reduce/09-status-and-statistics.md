---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [02, 04]
undermined_by: []
assignee:
---

# Job status, progress and statistics in KV

## Question

What does a user see when they look up a Job in NATS KV, during the run and after it finishes?

- **The schema** of progress and Job statistics: Task counts by outcome, timings, final status (`ok` / `partial` / `deadline_exceeded` / `cancelled`), and Child Job roll-up.
- **Records**: is this the same record as the internal Job state, or a separate one?
- **Keys and buckets**: naming.
- **Retention**: how long finished Jobs stay (a TTL?).
- **Query API**: what the library offers to read it, such as a `Status(jobID)` call or a watch.

Builds on [Completion tracking and the Job state record](02-completion-tracking.md) and [Nested Job tree mechanics](04-nested-job-tree.md).
