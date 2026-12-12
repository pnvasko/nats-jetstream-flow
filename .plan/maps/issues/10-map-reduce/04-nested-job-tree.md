---
type: grilling
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [02]
undermined_by: []
assignee:
---

# Nested Job tree mechanics

## Question

How does a Task turn into a Child Job, and how does that Child Job's outcome become the parent Task's Result?

What has to be settled:
- **How a Worker's `Run` says "split"** as opposed to "here's my Result".
- **Identity**: the Job ID, parent Task ID and Root Job ID carried on every message.
- **Which Collector finishes a Child Job** and how it reports back to the parent: does the Child's `Finish` output *become* the parent Task's Result payload?
- **Limits for a Child Job**: its deadline is the earlier of its own and the Root's remaining time; how it inherits Task timeouts.
- **A depth limit**, if any.
- **How Job statistics roll up** the tree.

Builds on [Completion tracking and the Job state record](02-completion-tracking.md). Why the tree was chosen over a chained pipeline: [ADR 0001](../../../../docs/adr/0001-multi-stage-map-reduce-as-nested-job-tree.md).
