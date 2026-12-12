# flow — agent notes

Read [README.md](README.md) for the stage catalog and pipeline contract. This file covers what to know when changing the package.

## Verify

```bash
DSN=nats://localhost:4222 SERVICE_NAME=test ENVIRONMENT=test VERSION=0.1 KEY=test go test -race ./flow/
```

No NATS server is needed. The env vars satisfy `common.NewDevOtlpConfig` in the test logger; without them most tests fail with `DSN is required`.

## Invariants

- **Channel ownership.** A stage closes its own `Out()` exactly once, after its workers finish (`wg.Wait()` before `close`). It closes a downstream `In()` only in `transmit`/`DoStream`, as that input's single producer.
- **Never block on a dead reader.** Send through `send` / `forward` in `flow.go`, which also select on `Stopped()` and a stop channel. A bare `ch <- v` to another stage can hang shutdown.
- **Stoppable.** A stage that can stop reading before its input closes implements `Stoppable` and closes `Stopped()` once. Keep the `var _ Flow = …` / `var _ Stoppable = …` assertions next to each type.
- **Run once.** Guard `RunCtx` with an `atomic.Bool` CAS. Each loop closes `out` and releases the `ants` pool when it ends.
- **Import direction.** `flow` imports only `common` (tests also use `proto`). The root package imports `flow`, so `flow` uses its own `testMessage` (`test_utils.go`) in tests.

## Gotchas

- `Map` / `MapUnTyped` drop an element when the map function returns an error (they only log it). A function handling a `Message` must `Nack` it before returning the error; otherwise `StreamSource` naks it after its process-ack wait (10s).
- A `Map` worker drops its result if downstream does not take it within the await-completion timeout (`WithMapAwaitCompletion`, default 5s).
- `ChanSource.Via` forwards synchronously and returns only after its channel closes.
- `MatchFirst` in `SplitByPredicateFlow` picks the first match in Go map iteration order, which is random. Use `MatchAll` for deterministic routing.
- `NewFanOutSink` buffers 10 000 inputs, so upstream back-pressure starts late.

## New stage checklist

1. Implement `Flow` (or `Sink`) and `Stoppable`.
2. Add tests that end of stream reaches the next stage (model: `do_stream_test.go`) and that a stopped downstream releases the stage (model: `forward_stop_test.go`).
3. Add the stage to the README stage table and its constructor to the frontmatter `exports`.
