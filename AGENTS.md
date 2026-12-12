# nats-jetstream-flow

Go library: stream pipelines and coordination primitives on NATS JetStream.

## Modules

| Path | For |
|---|---|
| `.` | JetStream connect, `StreamSource`, `StreamSinkProducer`, stream/consumer config |
| `flow/` | In-process stages: map, split, fan-out, merge, sinks |
| `coordination/` | KV `ObjectStore`, `Mutex`, `Semaphore`, `WaitGroup`, `Limiter` |
| `common/` | Logger, OpenTelemetry, `RunGroup` |
| `proto/` | Generated protobuf wire types |
| `examples/` | Runnable demos |

To find a library, read the YAML frontmatter at the top of each `README.md` (`capabilities`, `exports`); read the body only when you need usage. Before changing code in a module, read its `AGENTS.md` if the frontmatter lists one.

## Commands

```bash
PKGS=". ./common/... ./coordination/... ./flow/... ./proto/... ./examples/... ./tools/..."
go vet $PKGS
DSN=nats://localhost:4222 SERVICE_NAME=test ENVIRONMENT=test VERSION=0.1 KEY=test go test -race $PKGS
```

Always list packages explicitly: `./...` also picks up `potential_new_block/` and `doc/`, which are gitignored work in progress and do not compile. The root, `coordination` and `examples` tests need `nats-server -js` on `localhost:4222`; `flow` and `common` run offline.

## Docs stay in sync

A change to a module's exported API or imports updates that module's `README.md` in the same change: frontmatter `exports` and `uses`, plus the prose. Then run:

```bash
go run ./tools/docs catalog && go run ./tools/docs check
```

CI runs `check`. `docs/libraries.md` is generated; the schema is in the root [README.md](README.md#module-metadata).
