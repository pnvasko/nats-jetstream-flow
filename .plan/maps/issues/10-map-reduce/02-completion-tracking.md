---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [01]
undermined_by: []
assignee:
---

# Completion tracking and the Job state record

## Question

How does a Collector know a Job is complete (every Task has its one terminal Result), in a way that survives restarts and works across several Collector instances?

What has to be settled:
- **Expected Task count**: the Splitter may publish Tasks before it knows the total. Is a "split sealed / N tasks" record written at the end, or is N fixed before any Task goes out?
- **Where the Job state record lives** (NATS KV, per the standing decisions) and what it holds at minimum: expected N, counts per outcome, deadline, status.
- **The mechanism**: read-modify-write on a KV key, KV counters, reuse of `coordination.WaitGroup` or `Counter`, or counting Results in a stream.
- **Which Collector instance owns the decision** "this Job is complete, call `Finish`", and how the others step back.

Builds on [JetStream capabilities](01-jetstream-capabilities.md).
