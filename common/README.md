---
name: common
import: github.com/pnvasko/nats-jetstream-flow/common
type: package
language: go
stability: stable
description: Shared logger, OpenTelemetry setup, process run group and a panic-free wait group.
capabilities:
  - structured-logging
  - distributed-tracing
  - env-configuration
  - graceful-shutdown
  - signal-handling
exports:
  - Logger
  - LibLogger
  - NewLibLogger
  - NewLoggerWithParams
  - OtlpConfig
  - DevOtlpConfig
  - NewDevOtlpConfig
  - InitOpentelemetry
  - RunGroup
  - NewRunGroup
  - WithStopTimeout
  - WithSystemInterrupt
  - SafeWaitGroup
  - MultiError
uses: []
dependencies: []
keywords:
  - zap
  - otelzap
  - opentelemetry
  - uptrace
  - w3c-trace-context
  - oklog-run
agents: AGENTS.md
---

# common

Cross-cutting helpers used by every other package. It imports nothing else from this repository.

## Logging

`Logger` is the one-method interface every constructor in this library accepts:

```go
type Logger interface {
	Ctx(context.Context) otelzap.LoggerWithCtx
}
```

`NewLibLogger(cfg)` returns a `*LibLogger` (an `otelzap.Logger`) writing to stdout: colour console at debug level when `cfg.Debug()`, JSON at info level otherwise. It leaves the process-wide loggers alone. Call `ReplaceGlobals()` once from `main` if `zap.L()` / `otelzap.L()` should use it.

## Configuration

`NewDevOtlpConfig()` reads an `OtlpConfig` from the environment:

| Variable | Required | Meaning |
|---|---|---|
| `DSN` | yes | Uptrace / OTLP DSN |
| `SERVICE_NAME` | yes | `service.name` |
| `ENVIRONMENT` | yes | `deployment.environment` |
| `VERSION` | yes | `service.version` |
| `KEY` | yes | FaaS trigger attribute |
| `Debug` | no | `true` for debug logging (the name is case-sensitive) |

`NewLoggerWithParams` takes the same values as arguments.

## Tracing

`InitOpentelemetry(cfg)` configures the global OpenTelemetry providers through Uptrace and sets W3C Trace Context + Baggage propagation, the format the library writes into NATS headers. Call it once from `main`.

## Process lifecycle

- `RunGroup`: run named actors (`Add(name, execute, interrupt)`). `Run(ctx)` returns when the first actor returns, ctx ends, or SIGINT/SIGTERM/SIGQUIT arrives (`WithSystemInterrupt`). It then interrupts all actors and waits up to `WithStopTimeout` (default 10s).
- `SafeWaitGroup`: a `sync.WaitGroup` whose counter never goes negative. Extra `Done` calls are ignored instead of panicking.
