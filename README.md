---
name: nats-jetstream-flow
import: github.com/pnvasko/nats-jetstream-flow
type: library
language: go
stability: stable
description: Go toolkit for stream-processing pipelines and coordination primitives on NATS JetStream.
capabilities:
  - jetstream-connection
  - stream-consumption
  - stream-publishing
  - ack-nack-handling
  - redelivery-backoff
  - stream-provisioning
exports:
  - Connect
  - ConnectionConfig
  - StreamSource
  - NewStreamSource
  - StreamSinkProducer
  - NewStreamSinkProducer
  - StreamConfig
  - ConsumerConfig
  - Message
  - Delay
  - MaxRetryDelay
  - TermSignal
  - CreateOrUpdateStream
  - CreateOrUpdateConsumer
uses:
  - common
  - flow
  - proto
dependencies:
  - nats-jetstream
keywords:
  - nats
  - jetstream
  - pull-consumer
  - producer
  - pipeline
agents: AGENTS.md
---

# nats-jetstream-flow

[![Go Reference](https://pkg.go.dev/badge/github.com/pnvasko/nats-jetstream-flow.svg)](https://pkg.go.dev/github.com/pnvasko/nats-jetstream-flow)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)

A Go toolkit for building reliable distributed workflows, state management, and coordination primitives on **NATS JetStream** messaging and Key-Value.

## What is it?

`nats-jetstream-flow` provides opinionated building blocks for distributed Go applications that use NATS JetStream for communication and persistent state:

- **Stream processing:** consume JetStream messages, pass them through composable stages (map, split, fan-out, merge), and publish results back to JetStream with explicit ack/nack handling.
- **Distributed shared state:** application state in JetStream KV, readable and writable by many instances, with optimistic concurrency (read-modify-write retried on `ErrWrongLastSequence`).
- **Coordination primitives:** distributed mutexes, FIFO semaphores, wait groups and rate limiters on JetStream KV.
- **Observability:** OpenTelemetry tracing and structured logging wired through every component.

The flow model is inspired by [go-streams](https://github.com/reugn/go-streams), tailored to JetStream and to persistent KV state.

## Modules

| Module | Import path | Use it for |
|---|---|---|
| [root](#root-package) | `github.com/pnvasko/nats-jetstream-flow` | Connecting to NATS, consuming from and publishing to JetStream streams |
| [flow](flow/README.md) | `…/flow` | Composable in-process stages: `Map`, `Split`, `FanOut`, `Merge`, sinks |
| [coordination](coordination/README.md) | `…/coordination` | KV-backed `ObjectStore`, `Mutex`, `Semaphore`, `WaitGroup`, `Limiter` |
| [common](common/README.md) | `…/common` | Logger, OpenTelemetry setup, `RunGroup`, `SafeWaitGroup` |
| [proto](proto/README.md) | `…/proto/v1` | Protobuf wire types (`Message`, metrics, search) |

Runnable demonstrations live in [`examples/`](examples/).

## Architecture

1. **Source → stages → sink.** A `StreamSource` feeds JetStream messages into a chain of `flow` stages that ends in a sink such as `StreamSinkProducer`. Each message is acked, nacked (with a delay) or terminated once processing finishes.
2. **Shared state.** Stages read and update shared state through `coordination.ObjectStore`, which handles KV read-modify-write, retries and per-key locking.
3. **Coordination.** `Mutex`, `Semaphore`, `WaitGroup` and `Limiter` give distributed instances exclusive sections, concurrency limits, barriers and rate limits over the same JetStream server.

`proto` defines the wire format and `common` the observability used across all layers.

## Root package

Package `nats_jetstream_flow` connects the `flow` model to JetStream.

- `Connect` / `ConnectionConfig`: connect to NATS (credentials file, TLS, reconnect and ping settings) and open JetStream. The first attempt fails fast with its real cause, and credentials in server URLs are kept out of errors (a URL whose password holds an unencoded `/`, `?` or `#` is rejected).
- `StreamSource[T]`: a pull consumer that decodes each message into `T` (a `flow.MessageData`, usually a generated protobuf pointer) and acks, nacks or terminates it as downstream stages report back.
- `StreamSinkProducer[T]`: publishes flow messages to a JetStream stream and settles the input message once publishing completes.
- `NewStreamConfig` / `NewConsumerConfig` with `With…` options; `CreateOrUpdateStream` / `CreateOrUpdateConsumer` apply them.
- `Delay` (`StaticDelay`, `MaxRetryDelay`): the nack delay for each redelivery. Returning `TermSignal` terminates the message.

### Settlement rules

- A message that no stage acks or nacks within the process-ack wait (`WithProcessAckWaitStreamSource`, default 10s) is nacked.
- `msg.SetNackDelay(d)` overrides the source's `Delay` for one message; `SetNackDelay(TermSignal)` terminates it.
- A `DiscardNew` stream keeps one message per subject unless `WithMaxMsgsPerSubject` is set.

## Getting started

Requirements:

- Go as declared in [`go.mod`](go.mod).
- A NATS server with JetStream enabled (`nats-server -js`). Per-key TTLs (`coordination.Mutex.TryLock` with a TTL) need NATS Server 2.11 or higher.

```bash
go get github.com/pnvasko/nats-jetstream-flow
```

```go
nc, js, err := nats_jetstream_flow.Connect(ctx, nats_jetstream_flow.ConnectionConfig{
	URL:  "nats://localhost:4222",
	Name: "orders-worker",
})
if err != nil {
	return err
}
defer nc.Close()
// Build a StreamSource on js, chain flow stages with Via, end with a sink.
```

## Module metadata

Every module README starts with YAML frontmatter. It is the single source of truth for the module catalog, library discovery, semantic search and doc validation. The prose below it is for humans.

| Field | Required | Rule |
|---|---|---|
| `name` | yes | Kebab-case. Equals the directory name; `nats-jetstream-flow` for the root. |
| `import` | yes | Go import path of the package. |
| `type` | yes | `library` (root), `package`, or `schema` (generated types). |
| `language` | yes | `go`. |
| `stability` | yes | `stable`, `beta`, or `experimental`. |
| `description` | yes | One sentence, at most 120 characters. Says what it does, not how. |
| `capabilities` | yes | Kebab-case verbs/nouns a caller searches for (`distributed-locking`). |
| `exports` | yes | Exported identifiers worth finding. Each must exist in the package. |
| `uses` | yes | In-repo modules the package imports, by `name`. Empty list if none. |
| `dependencies` | yes | External runtime services (`nats-jetstream`). Empty list if none. |
| `keywords` | no | Extra search terms not already in `capabilities`. |
| `agents` | no | Path to the module's `AGENTS.md`, when one exists. |

Discovery: a module is any directory whose `README.md` has this frontmatter. Modules are sorted by path; hidden directories, `doc/`, `potential_new_block/`, `testdata/` and `vendor/` are skipped.

The frontmatter is read by `tools/docs`:

```bash
go run ./tools/docs check    # validate every module README; fail if the catalog is stale
go run ./tools/docs catalog  # regenerate docs/libraries.md from the frontmatter
go run ./tools/docs json     # print the catalog as JSON, for indexing and search
```

[`docs/libraries.md`](docs/libraries.md) is generated; edit the READMEs instead. `check` runs in CI on every push and pull request and fails when:

- a required field is missing, an unknown field is present, or a value breaks its rule;
- `name` does not match the directory, or two modules share a name;
- `import` is not this module's path or a package below the README's directory;
- an `exports` entry is not an exported top-level identifier in the package's non-test files;
- `uses` differs from the in-repo imports of those files;
- `agents` names a missing file, or the module is missing from the root `AGENTS.md`;
- `docs/libraries.md` differs from what `catalog` would write.

## License

MIT. See [LICENSE](LICENSE).
