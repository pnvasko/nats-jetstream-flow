---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [01, 02]
undermined_by: [04]
assignee:
---

# Enforcing the Task timeout and the Job deadline

## Question

What exactly do the two limits measure, and what enforces each one when no message happens to arrive?

**Task timeout**:
- Does it cover execution only, or queue wait as well?
- Is it per attempt, or across retries?
- How does it map onto the Worker's `ctx`, `AckWait` and `InProgress`?
- Who emits the `timed_out` Result when a Worker dies mid-Task?

**Job deadline**:
- What fires `deadline_exceeded` when the Job goes quiet: an in-memory timer in the owning Collector, a scheduled or TTL'd message, a KV TTL, or a sweeper?
- How does it survive a Collector restart?
- What happens to Results that arrive after `Finish` ran?

Builds on [JetStream capabilities](01-jetstream-capabilities.md) and [Completion tracking and the Job state record](02-completion-tracking.md).
