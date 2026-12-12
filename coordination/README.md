---
name: coordination
import: github.com/pnvasko/nats-jetstream-flow/coordination
type: package
language: go
stability: stable
description: Distributed state store, mutex, semaphore, wait group and rate limiter on JetStream Key-Value.
capabilities:
  - distributed-state
  - optimistic-concurrency
  - distributed-locking
  - exclusive-job-execution
  - lease-management
  - distributed-wait-group
  - rate-limiting
  - distributed-semaphore
  - fifo-queue
  - kv-watch
exports:
  - Object
  - ObjectStore
  - NewObjectStore
  - LabelParams
  - Mutex
  - NewMutex
  - CreateMutexBucket
  - WaitGroup
  - NewWaitGroup
  - Limiter
  - NewLimiter
  - Limit
  - PerSecond
  - LimitResult
  - Semaphore
  - NewSemaphore
  - Permit
  - SemaphoreStatus
  - WithLeaseTTL
  - StoreOption
  - WithScope
  - WithBucketName
  - WithBucketPrefix
  - WithCleanupTTL
  - WithRetryWait
  - WithMaxRetryAttempts
  - ErrLockAlreadyHeldByOther
  - ErrLockLost
  - ErrMaxRetriesExceeded
  - ErrNoPermitAvailable
  - ErrPermitLost
  - ErrCapacityMismatch
uses:
  - common
  - proto
dependencies:
  - nats-jetstream
keywords:
  - mutex
  - lock
  - gcra
  - read-modify-write
  - compare-and-set
  - barrier
  - concurrency-limit
agents: AGENTS.md
---

# coordination

Primitives for many instances of a service that share one JetStream server. All state lives in JetStream KV buckets, and every write is a compare-and-set on the key's revision, so instances never overwrite each other.

| Type | What it gives you | Default bucket |
|---|---|---|
| `ObjectStore[T, R]` | Typed objects in KV, updated by read-modify-write with retries | `store_object` |
| `Mutex` | An exclusive lock on one KV key, renewed while held | bucket you pass in |
| `WaitGroup` | `Add` / `Done` / `Wait` across instances, per group ID | `wait_group_default` |
| `Limiter` | Rate limits per key (GCRA), shared by every instance | `limiter_default` |
| `Semaphore` | At most N permits held at once, handed out first come, first served | `semaphore_default` |

Bucket names are `<prefix>_<scope>`. Set them with `WithScope`, `WithBucketPrefix` or `WithBucketName`. A constructor creates its bucket, or opens it if it already exists; an existing bucket keeps its own configuration.

## ObjectStore

Stores any type implementing `Object`:

```go
type Object interface {
	Label(params any) (string, error) // LabelParams.Params → KV key
	SpanName() string
	Empty() ([]byte, error)           // initial value for a new key
	MarshalVT() ([]byte, error)
	UnmarshalVT([]byte) error
	Update(any) error                 // applies an R to the object
}
```

`Update(ctx, params, r)` reads the key, applies `r`, and writes it back if the revision is unchanged. On a conflict it re-reads and retries (`WithRetryWait`, `WithMaxRetryAttempts`). Calls for the same key within one process are serialised locally first. `Read`, `Reset`, `Delete` and `Watch(ctx, params, fn)` complete the API. `examples/models` has a full `Object`.

## Mutex

```go
kv, _ := coordination.CreateMutexBucket(ctx, js, "locks", 30*time.Second)
m, err := coordination.NewMutex(kv, "job-42", 10*time.Second, 5, 0, logger)
if err := m.Lock(ctx); err != nil { … }   // waits while another instance holds it
defer m.Unlock(ctx)
```

- The bucket must have a TTL (`ErrKvBucketNoTTL` otherwise): it is the lease, and it frees the lock if the holder crashes.
- `CreateMutexBucket` creates such a bucket, or opens an existing one. On NATS 2.11+ it also turns on limit markers (`LimitMarkerTTL`), so an expired lock is announced to waiting `Lock` calls at once instead of on their next poll (up to about 2s later).
- `Lock` waits until the lock is free, and wakes as soon as the holder releases it. Only `ctx` bounds the wait. `maxRetries` counts lost races for a lock it saw released on the watch (`ErrMaxRetriesExceeded`); a lock that expires silently and is taken before the next poll is not counted. While held, the lease is renewed every third of `renewalInterval`, and at least every third of the bucket TTL.
- `TryLock(ctx, 0)` returns `ErrLockAlreadyHeldByOther` at once if the lock is taken. `TryLock(ctx, ttl)` takes a fixed, unrenewed lease of `ttl`. That needs a bucket with `LimitMarkerTTL` (NATS 2.11+), such as one from `CreateMutexBucket`.
- If renewal fails, the instance stops treating the lock as held. Check `IsAcquired()` before work that must stay exclusive.

## WaitGroup

```go
wg, err := coordination.NewWaitGroup(ctx, js, tracer, logger, coordination.WithScope[*coordination.WaitGroup]("batch"))
wg.Add(ctx, "run-7", 3)   // producer
wg.Done(ctx, "run-7")     // each worker
wg.Wait(ctx, "run-7")     // returns when the counter reaches zero
```

`Close(ctx, group)` deletes one group's state. `Shutdown()` releases this instance only. `Delete(ctx)` removes the whole bucket.

## Limiter

```go
lim, err := coordination.NewLimiter(ctx, js, tracer, logger)
res, err := lim.Allow(ctx, "user:42", coordination.PerSecond(10))
if err == nil && !res.Allowed {
	time.Sleep(res.RetryAfter)
}
```

- A denied request is not an error: check `res.Allowed`. Denied requests write nothing.
- Use `NewLimit(rate, period, burst)` for a burst size different from the rate.
- Keys expire after `WithCleanupTTL` (default 24h) without requests. A limit whose burst window exceeds that TTL is rejected, and so is one whose window would end past the largest Unix-nanosecond time (year 2262).
- `Close` makes calls in progress, including ones waiting on the bucket, return `ErrLimiterClosed`.
- Each instance uses its own clock, so clock skew between instances loosens or tightens the limit by about the skew.

## Semaphore

```go
sem, err := coordination.NewSemaphore(ctx, js, "exports", 3, tracer, logger)
defer sem.Close()

permit, err := sem.Acquire(ctx)   // waits in a FIFO queue shared by every instance
if err != nil { … }
defer permit.Release(ctx)

select {
case <-permit.Lost():             // lease ran out: another instance may hold it now
	return
default:
}
```

- Permits and places in the queue are leases (`WithLeaseTTL`, default 15s), renewed in the background every third of that. An instance that dies frees its permits, and leaves the queue, once its leases run out.
- `Permit.Lost()` is closed if this instance's lease runs out, for example after renewals fail or after `Close`. Check it before work that must stay within the limit.
- If `Release` fails with an error other than `ErrPermitLost`, the permit is still held and renewed: call `Release` again.
- `TryAcquire` returns `ErrNoPermitAvailable` instead of waiting. It does not take a permit that a queued waiter is entitled to.
- If `ctx` ends, `Acquire` gives up its place in the queue. `Close` interrupts waiting `Acquire` calls and stops renewals; it does not release held permits.
- Every instance using a key must use the same capacity (`ErrCapacityMismatch` otherwise). An unused semaphore takes the capacity of the next instance to use it.
- The bucket has no TTL. An existing bucket's TTL must be at least the lease TTL.
- Leases are compared with each instance's clock, so clock skew shortens or lengthens them by about the skew.

## Requirements

A NATS server with JetStream. Tests expect it at `nats://localhost:4222`.
