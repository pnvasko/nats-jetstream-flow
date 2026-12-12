# common — agent notes

Read [README.md](README.md) for the API. This file covers what to know when changing the package.

## Verify

```bash
DSN=nats://localhost:4222 SERVICE_NAME=test ENVIRONMENT=test VERSION=0.1 KEY=test go test -race ./common/
```

No server is needed; the env vars satisfy `NewDevOtlpConfig`.

## Invariants

- **Leaf package.** `common` imports nothing from this repository; every other package imports it.
- **`Logger` stays one method** (`Ctx`). Every constructor in the library takes it, so a wider interface breaks every caller and every test fake.
- **No global side effects from constructors.** `NewLibLogger` leaves the zap/otelzap globals alone; `ReplaceGlobals` and `InitOpentelemetry` are the only functions that touch process-wide state, and both are meant to be called from `main`.
- **Propagation is W3C Trace Context + Baggage.** `stream_helpers.go` in the root package reads and writes the same headers; change both together.
- **`RunGroup.Run`** waits for every `execute` and `interrupt` to return, bounded by the stop timeout, and allows one active `Run` at a time.
