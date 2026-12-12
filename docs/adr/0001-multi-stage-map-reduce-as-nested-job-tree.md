---
status: accepted
---

# Multi-stage map-reduce is a nested Job tree, not a chained pipeline

The map-reduce package has to support work that fans out at more than one level. For example, a search splits into one Task per board, and each board then splits into one Task per item. We model that as a tree of Jobs. A Task either returns a Result or splits into a Child Job, and when the Child Job finishes, its outcome *is* that Task's Result, reported back to the parent. This works at any depth. As a result, a Root Job completes only when every descendant has finished; that completion point is what a "limit for the whole operation" needs. The Root Job deadline bounds every Child Job, cancelling the Root Job cancels the whole tree, and Job statistics roll up from children to parents.

## Considered Options

- **Chained pipeline**: each stage's Worker publishes the next stage's Tasks and immediately reports `ok`. Each stage's Collector finishes its own Jobs and publishes onward, and nothing waits on the original request. It is simpler: there is no parent/child bookkeeping and no report-back message. It was rejected because the original request then has no single point of completion. That leaves the whole-operation deadline unenforceable, cancellation unable to reach downstream stages, and no place to record statistics for the request as a whole.

## Consequences

- Every Job and Task message carries the Root Job ID and its parent Task ID. A Child Job's deadline is the earlier of its own deadline and the Root Job's remaining time.
- A Child Job's Collector must report back to the parent Job when it finishes. That report counts as the parent Task's single terminal Result, so the delivery, deduplication and finish-at-most-once rules apply at every level.
- A Task that splits into a Child Job holds its parent open for as long as the Child Job runs. A deep or slow subtree therefore delays the Root Job's `Finish`, up to the Root Job deadline.
