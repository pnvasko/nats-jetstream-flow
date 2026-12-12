---
type: prototype
status: open
map: ../../futures/10-map-reduce.md
blocked_by: [03, 04, 07]
undermined_by: [05, 06, 08]
assignee:
---

# Public Go API for Splitter, Worker and Collector

## Question

What does the package look like to a user? Answer by sketching stub Go code (signatures only) for the search → boards → items case and reacting to it:

- **Constructors and options** for the three roles.
- **User function signatures**: `Split`, `Run` (Result or Child Job), and `Finish` (and `Aggregate`, if [Where Results live until Finish](03-result-storage.md) chose a fold).
- **Payload typing**: generics with protobuf (`MarshalVT`, like `ObjectStore`) or a codec over `[]byte`.
- **Per-Job limits**: how they are set.
- **Relationship to `flow`**: are the roles built from `StreamSource` / `Split` / `StreamSinkProducer` stages, or standalone runners?
- **Composing a nested pipeline**: how the pieces fit together.

Use `codebase-design`.
