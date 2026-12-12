# nats-jetstream-flow

Building blocks for distributed workflows on NATS JetStream: stream-processing flows, shared state, and coordination primitives.

## Map-reduce

**Job**:
One source message and the whole map-reduce run it starts, from split to finish.
_Avoid_: Operation, request, search (when meaning the run)

**Task**:
One piece of a Job produced by splitting it, run by exactly one Worker.
_Avoid_: Sub-job, chunk, operation

**Result**:
A Worker's output for one Task.
_Avoid_: Response, answer

**Splitter**:
The role that receives a Job from the source and turns it into Tasks.
_Avoid_: Distributor, scatterer, mapper

**Worker**:
The role that takes one Task, runs it, and publishes its Result.
_Avoid_: Reducer, handler

**Collector**:
The role that gathers a Job's Results, decides the Job is over, and finishes it.
_Avoid_: Aggregator, gatherer, reducer

**Job deadline**:
The time limit on a whole Job, from split to finish.
_Avoid_: Total limit, operation limit

**Task timeout**:
The time limit on a single Task.
_Avoid_: Operation limit, worker timeout
