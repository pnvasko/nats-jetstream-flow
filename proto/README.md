---
name: proto
import: github.com/pnvasko/nats-jetstream-flow/proto/v1
type: schema
language: go
stability: stable
description: Protobuf wire types (stream message envelope, metrics, search) with vtprotobuf fast marshalling.
capabilities:
  - message-serialization
  - wire-format
  - metrics-schema
exports:
  - Message
  - Messages
  - BaseMetric
  - MapMetric
  - Search
uses: []
dependencies: []
keywords:
  - protobuf
  - vtprotobuf
  - MarshalVT
  - envelope
---

# proto

Generated Go types for the library's wire formats. The Go package name is `proto`, so callers often import it under an alias (`streamProto`).

| Message | Source | Used for |
|---|---|---|
| `Message`, `Messages` | `v1/message.proto` | Envelope for every stream message: `uuid`, `metadata` map, `payload` (`google.protobuf.Any`) |
| `BaseMetric`, `MapMetric` | `v1/metric.proto` | Counters and gauges kept in `coordination.ObjectStore` by the examples |
| `Search` | `v1/search.proto` | Payload of the scatter-gather example |

Every type has `MarshalVT` / `UnmarshalVT` (vtprotobuf), so it satisfies `flow.MessageData` and `coordination.Object`'s serialisation methods.

`v1/metrics_board.pb.go` has no `.proto` source in the repository; it can't be regenerated.

## Regenerating

The `*.pb.go` files are generated; edit the `.proto` and regenerate. Tools: `protoc` 3.21, `protoc-gen-go` 1.32, `protoc-gen-go-vtproto` 0.6.0. The `.proto` files import vtprotobuf's `ext.proto` by its module-cache path at `@v0.6.0`, so that version must be in the module cache.

From the repository root:

```bash
go mod download github.com/planetscale/vtprotobuf@v0.6.0
protoc \
  --go_out=. --go_opt=paths=source_relative \
  --go-vtproto_out=. --go-vtproto_opt=paths=source_relative,features=marshal+unmarshal+size,pool=true \
  -I=. -I="$(go env GOMODCACHE)" \
  ./proto/v1/*.proto
```

Changing a field number or type breaks messages already stored in streams and KV buckets. Add new fields with new numbers instead.
