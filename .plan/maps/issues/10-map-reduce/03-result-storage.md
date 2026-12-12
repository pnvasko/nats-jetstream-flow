---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [01]
undermined_by: []
assignee:
---

# Where Results live until Finish

## Question

At medium scale (about 1k Tasks per Job, Results in the MB range), where do a Job's Results live between the Worker publishing them and the Collector calling `Finish`, and what does `Finish` receive?

The options to weigh:
- **(a) Retained stream**: Results stay in a JetStream stream, and `Finish` gets an iterator over them.
- **(b) Incremental fold**: a user `Aggregate(acc, result)` with a checkpointed accumulator, so `Finish` gets only the accumulator.
- **(c) Both**, chosen per Job.

Also: how a Result larger than the message limit travels (Object Store reference? chunking?), and when stored Results are cleaned up.

Builds on [JetStream capabilities](01-jetstream-capabilities.md).
