# nats-jetstream-flow

[![Go Reference](https://pkg.go.dev/badge/github.com/pnvasko/nats-jetstream-flow.svg)](https://pkg.go.dev/github.com/pnvasko/nats-jetstream-flow)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)

A Go toolkit for building reliable distributed workflows, state management, and coordination primitives leveraging **NATS JetStream** Key-Value and Messaging capabilities.

## What is it?

`nats-jetstream-flow` provides opinionated building blocks to simplify the development of distributed applications that rely on NATS JetStream for communication and persistent state. It abstracts common patterns like:

-   **Distributed Shared State:** Managing application state accessible and writable by multiple distributed instances using JetStream Key-Value.
-   **Optimistic Concurrency Control:** Handling concurrent updates to shared state using Read-Modify-Write (RMW) cycles with automatic retries (`ErrWrongLastSequence`).
-   **Workflow Orchestration:** Processing messages in a flow-like manner, coordinating state updates across distributed workers.
-   **Stream Processing:** Consuming JetStream messages, passing them through composable flow stages (map, split, fan-out, merge), and publishing results back to JetStream with explicit ack/nack handling.
-   **Coordination Primitives:** Distributed mutexes, wait groups and rate limiters built on JetStream KV.
-   **Observability:** Integrating tracing and logging for better insight into distributed operations.

## Inspiration
This project's approach to building data flows and stateful processing pipelines is inspired by the concepts found in stream processing libraries, particularly [go-streams](https://github.com/reugn/go-streams). While `nats-jetstream-flow` is specifically tailored for the NATS JetStream ecosystem and focuses on integrating persistent KV state, the fundamental idea of composing operations on data flowing through a system draws from similar paradigms.

## Why use it?

If you are building a distributed system in Go and are using NATS JetStream, this library can help you:

-   **Reduce Boilerplate:** Provides ready-to-use patterns for common distributed system challenges like state management and concurrency.
-   **Increase Reliability:** Built-in RMW retries and context-aware operations help handle transient failures and concurrent updates.
-   **Improve Structure:** Encourages modular design through interfaces (like `coordination.Object`, `flow.Flow`, `flow.Source` and `flow.Sink`).
-   **Simplify Observability:** Standardized logging and tracing integration across components.

## Features

-   **`coordination/ObjectStore`:** A generic, type-safe store for managing Protobuf-serializable objects in JetStream KV.
    -   Optimistic concurrency (RMW) with retry logic.
    -   Per-key synchronization within a single process instance to reduce internal contention.
    -   Context-aware operations (`Update`, `Read`, `Reset`, `Watch`, `Delete`).
-   **`coordination/Mutex`:** A distributed lock on a JetStream KV key, with lease renewal (`Lock`) or a fixed lease (`TryLock`).
-   **`coordination/WaitGroup`:** A distributed wait group (`Add`, `Done`, `Wait`) keyed by group ID.
-   **`coordination/Limiter`:** A distributed rate limiter (GCRA) on JetStream KV: `Allow` / `AllowN` per key against a `Limit` such as `PerSecond(10)`, enforced across all instances sharing the bucket.
-   **Root package (`nats_jetstream_flow`):** JetStream integration for flows:
    -   `Connect` / `ConnectionConfig`: connects to NATS (credentials file, TLS, reconnect and ping settings) and opens JetStream. The first attempt fails fast with its real cause, and credentials in server URLs are kept out of errors.
    -   `StreamSource`: a pull consumer that decodes messages into `flow.MessageData` and acks, nacks (with configurable delay, see `Delay`) or terminates them as downstream stages report back.
    -   `StreamSinkProducer`: publishes flow messages to a JetStream stream.
    -   `StreamConfig` / `ConsumerConfig`: functional options for stream and consumer setup.
-   **`flow` Package:** Composable stream-processing stages: `Map`, `MapUnTyped`, `PassThrough`, `FanOut`, `FanOutSlice`, `Split`, `SplitByPredicate`, `SplitByPredicateFlow`, `Merge`, `ChanSource`, `ChanSink` and `FanOutSink`.
-   **`common` Package:** Standardized setup for:
    -   Configuration loading from environment variables.
    -   Structured logging (e.g., using Zap, integrated with context).
    -   Distributed tracing (using OpenTelemetry).
-   **`proto` Package:** Protobuf definitions for efficient data serialization and versioning.
-   **Examples:** Demonstrations covering metrics collection with `ObjectStore` and stream-processing pipelines (`examples/`).


## Architecture Highlights

The library's core revolves around a few key concepts:

1.  **`Object` Interface:** Represents any application-specific data structure that needs to be stored and managed in JetStream KV. It defines methods for labeling (mapping application parameters to a unique KV key), serialization (`MarshalVT`, `UnmarshalVT`), and updating (`Update`).
2.  **`ObjectStore[T, R]`:** The generic KV abstraction. It takes an implementation of the `Object` interface (`T`) and an input type for updates (`R`). It handles the low-level JetStream KV interactions, including RMW, retries, and per-key locking.
3.  **Flows:** A `StreamSource` feeds JetStream messages into a chain of `flow` stages that ends in a sink such as `StreamSinkProducer`. Each message is acked or nacked once processing finishes, and stages can read and update shared state in `ObjectStore` instances along the way.

Protobuf (`proto`) and the `common` package for observability are utilized across these layers to ensure consistency and efficiency.

## Getting Started

### Prerequisites

-   Go 1.24.2 or higher (as required by `go.mod`).
-   A running NATS server with JetStream enabled. Per-key TTLs (`coordination.Mutex.TryLock` with a TTL) need NATS Server 2.11 or higher.

### Installation

```bash
go get github.com/pnvasko/nats-jetstream-flow
```

## Examples
Explore the `examples/` directory for usage patterns, including:
- Distributed metrics on `ObjectStore` (`examples/handlers/metrics_collection.go`, `examples/models`, and the tests in `examples/metrics_test.go` and `examples/metrics_watch_test.go`).
- Stream-processing pipelines built from `StreamSource`, `flow` stages and `StreamSinkProducer`: a command-line app with CDC, worker, search-collector and scatter-gather services (`go run ./examples --help`; see `examples/scatter_gather.go` and `examples/workers`). `examples/map_reduce.go` holds a map-reduce pipeline that is not wired into that app.
- Setting up NATS connections, logging, and tracing using the `common` package.

## License
This project is licensed under the MIT License - see the LICENSE file for details.
