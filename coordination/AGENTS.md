# coordination — agent notes

Read [README.md](README.md) for what each primitive does. This file covers what to know when changing the package.

## Verify

```bash
nats-server -js &                      # tests dial nats://localhost:4222
go test -race -count=1 ./coordination/
```

Tests set their own env vars (`setEnvironment` in `test_utils.go`). Without a server, every test using `getJSHelpers` fails at connect. Pure-logic tests (such as `TestLimitValidate`) run offline: `go test -run TestLimitValidate ./coordination/`.

## Test style

- Isolate buckets per test with `uniqueScope(...)` (`wait_group_test.go`) and remove them in cleanup (`DeleteBucket` / `Delete`).
- Drive failure paths through a wrapper over `jetstream.KeyValue` that overrides one method, not through sleeps and races. Existing models: `alwaysConflictKV`, `failingUpdateKV`, `countingWatchKV`, `gatedUpdateKV`, `gatedWatchKV`, `deletedKeyKV`.
- Put a fix's regression test in its own file named after the behaviour (`mutex_lock_retries_test.go`).

## Invariants

- **Every write is a compare-and-set.** Use `kv.Create` for a new key and `kv.Update(key, value, revision)` for an existing one. `Put` would silently overwrite another instance.
- **Bucket TTL is the lease** for `Mutex`, `WaitGroup` and `Limiter`. A key that expires by bucket TTL disappears without a watch event. Code waiting on a key needs a polling fallback next to `Watch` (see `Mutex.Lock`).
- **Semaphore leases live in the value**, not in a bucket TTL: each holder and queue entry carries `Expires`, every write first drops expired entries (`prune`), and a waiter sets a timer for the next expiry ahead of it instead of polling. One `renew` write per tick extends all of an instance's entries. A permit is lost only if it was held when the renewal started and is missing afterwards.
- **Waiting on a Semaphore never misses a change:** `Acquire` watches the key without `UpdatesOnly`, so the current value arrives first, and decides only from watched values. A lost compare-and-set is not retried by hand; the watch delivers the newer state.
- **Mutex ownership** is the KV value equal to the instance's `xid`, valid until `leaseUntil`. Every write that extends the lease moves `leaseUntil`. Every path that loses the lease calls `expireLeaseLocked`.
- **Retry loops** end on: success, `maxRetryAttempts`, ctx done, or the store closing. A sleep between attempts selects on ctx and the closing channel. Exception: `Permit.Release` keeps working after `Semaphore.Close`, so shutdown can still release permits.
- **Sentinel errors** are package vars (`ErrLockLost`, …). Wrap them with `%w` so `errors.Is` keeps working.
- **Options** are generic `StoreOption[T]` with a setter-interface constraint. A new option adds a setter on `baseKvStore` (or the type) and a `With…` function in `options.go`.

## Gotchas

- `NewMutex` takes the caller's bucket (`CreateMutexBucket` makes one); the other constructors create their own. Their bucket names, prefixes and TTL options do not apply to an existing bucket.
- `TryLock` with a TTL fails on NATS < 2.11 or on a bucket without `LimitMarkerTTL`. `CreateMutexBucket` sets it when the server supports it and silently leaves it off otherwise; tests that need it skip on older servers (`serverHasLimitMarkers`).
- `WaitGroup` rejects a cleanup TTL of 100ms or less.
- `Semaphore` rejects any cleanup TTL, a lease TTL under 300ms, and an existing bucket whose TTL is shorter than the lease.
- `Counter` (`counter.go`) is an interface with no implementation in this package; `examples/models` implements it.
