---
name: flow
import: github.com/pnvasko/nats-jetstream-flow/flow
type: package
language: go
stability: stable
description: Composable in-process stream stages (map, split, fan-out, merge, sinks) connected by channels.
capabilities:
  - stream-processing
  - pipeline-composition
  - parallel-map
  - fan-out
  - predicate-routing
  - stream-merge
  - backpressure
  - message-futures
exports:
  - Flow
  - Source
  - Sink
  - Stoppable
  - Message
  - MessageData
  - Map
  - NewMap
  - MapUnTyped
  - NewMapUnTyped
  - PassThrough
  - FanOut
  - FanOutSlice
  - FanOutSink
  - Split
  - SplitByPredicate
  - SplitByPredicateFlow
  - NewSplitByPredicateFlow
  - Merge
  - ChanSource
  - ChanSink
  - DoStream
  - Future
  - Messages
  - Detach
  - LinkContext
uses:
  - common
dependencies: []
keywords:
  - go-streams
  - operator
  - stage
  - eof-propagation
  - ants-pool
agents: AGENTS.md
---

# flow

Composable stream-processing stages. Each stage reads from an input channel (`In() chan<- any`), writes to an output channel (`Out() <-chan any`), and is chained with `Via` (to another stage) or `To` (to a sink). The package has no NATS dependency: the root package supplies JetStream sources and sinks.

## Interfaces

| Interface | Methods | Role |
|---|---|---|
| `Flow` | `In`, `Out`, `Via`, `To` | A stage in the middle of a pipeline |
| `Source` | `Out`, `Via`, `Run`, `RunCtx`, `Close` | Start of a pipeline |
| `Sink` | `In`, `Run`, `RunCtx`, `AwaitCompletion` | End of a pipeline |
| `Stoppable` | `Stopped() <-chan struct{}` | Signals that a stage no longer reads its input |
| `Message` | ack/nack, subject, payload, metadata, context | A unit of work that must be settled |
| `MessageData` | `MarshalVT`, `UnmarshalVT` | A payload, usually a generated protobuf type |

## Stages

| Stage | Shape | Notes |
|---|---|---|
| `NewMap[T, R]` | 1 → 1 | Typed. Runs the function on a worker pool (`ants`). |
| `NewMapUnTyped` | 1 → 1 | As `Map`, over `any`. |
| `NewPassThrough` | 1 → 1 | Forwards unchanged. |
| `FanOut(outlet, n)` | 1 → n | Copies every element to n flows. |
| `NewFanOutSlice[T]` | 1 → many | Expands one element into a slice of elements. |
| `Split[T]` | 1 → 2 | Copies every element to two flows. |
| `SplitByPredicate[T]` | 1 → 2 | Matching elements to the first flow, the rest to the second. |
| `NewSplitByPredicateFlow` | 1 → k → 1 | Routes to named sub-flows by predicate and merges their output. |
| `Merge(flows...)` | n → 1 | Interleaves several outlets into one flow. |
| `NewChanSource` / `NewChanSink` | edge | Adapt plain Go channels. |
| `NewFanOutSink[T]` | sink | Calls a handler per message on a worker pool. Each call gets a `Future`. |

Helpers: `DoStream` (forward an outlet to an input, then close it), `LinkContext` (a context cancelled by any of several), `Messages` / `Detach` (keep a message usable after its context is cancelled), `IngestSlice` / `ReadSlice` (tests and adapters).

## Pipeline contract

- **End of stream is a closed channel.** When a stage's input closes, it drains, then closes its output. `Via`, `To` and `DoStream` propagate the close downstream.
- **One producer per input.** The stage that feeds an input owns it and closes it exactly once. Use `Merge` to join several producers.
- **Stopping propagates upstream.** A stage whose context ends, or whose downstream stops reading, closes `Stopped()`. Forwarders feeding it give up instead of blocking. `FanOut` and `Split` skip a stopped branch.
- **Run at most once.** A second `Run`/`RunCtx` on a `Map` returns an error.

## Example

```go
double, err := flow.NewMap(ctx, func(n int) (int, error) { return n * 2, nil }, 0, tracer, logger)
if err != nil {
	return err
}
if err := double.Run(); err != nil { // starts the worker loop and returns
	return err
}

in := make(chan any)
sink := flow.NewChanSink(ctx)            // forwards In() to Out() on its own

go flow.NewChanSource(in).Via(double).To(sink) // Via blocks until in is closed

go func() {
	for _, n := range []int{1, 2, 3} {
		in <- n
	}
	close(in) // end of stream travels down the chain
}()

for v := range sink.Out() { // closed once the stream ends
	fmt.Println(v)          // 2, 4, 6 in any order
}
```

Tests in this directory show every stage in use (`*_test.go`).
