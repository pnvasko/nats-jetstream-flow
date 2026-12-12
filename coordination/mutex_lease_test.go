package coordination

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// perKeyTTLKV models server-side per-key TTL on servers without it (NATS < 2.11): a key
// created with a KeyTTL option expires ttl after Create, unless a later write replaced
// that revision (as an Update does, since Update cannot carry a per-key TTL).
type perKeyTTLKV struct {
	jetstream.KeyValue
	ttl time.Duration
}

func (kv *perKeyTTLKV) Create(ctx context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	rev, err := kv.KeyValue.Create(ctx, key, value)
	if err == nil && len(opts) > 0 {
		time.AfterFunc(kv.ttl, func() {
			_ = kv.KeyValue.Delete(context.Background(), key, jetstream.LastRevision(rev))
		})
	}
	return rev, err
}

// failingUpdateKV makes Update fail once failing is set, as during a network partition.
type failingUpdateKV struct {
	jetstream.KeyValue
	failing atomic.Bool
}

func (kv *failingUpdateKV) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if kv.failing.Load() {
		return 0, errors.New("simulated partition")
	}
	return kv.KeyValue.Update(ctx, key, value, revision)
}

// acquireWhenFree polls TryLock on m until it succeeds, then returns.
func acquireWhenFree(t *testing.T, ctx context.Context, m *Mutex, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		err := m.TryLock(ctx, 0)
		if err == nil {
			return
		}
		require.ErrorIs(t, err, ErrLockAlreadyHeldByOther)
		require.True(t, time.Now().Before(deadline), "lock never became free")
		time.Sleep(5 * time.Millisecond)
	}
}

// ASTRA-9: a TryLock lease with a per-key TTL must end locally no later than the key
// expires on the server, so two instances never both believe they hold the lock.
func TestMutexTryLockKeyTTLEndsOwnership(t *testing.T) {
	setEnvironment(t, "test.MutexLease")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	const ttl = time.Second
	kv := &perKeyTTLKV{KeyValue: newTestMutexBucket(t, tc), ttl: ttl}
	holder, err := NewMutex(kv, "lock", 10*time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	other, err := NewMutex(kv, "lock", 10*time.Second, 0, 0, tc.logger)
	require.NoError(t, err)

	require.NoError(t, holder.TryLock(tc.ctx, ttl))
	require.True(t, holder.IsAcquired())

	acquireWhenFree(t, tc.ctx, other, 5*time.Second)
	require.False(t, holder.IsAcquired(), "holder still claims the lock after its key expired and another instance took it")
	require.NoError(t, other.Unlock(tc.ctx))
}

// ASTRA-10: if renewals keep failing past the lease, the holder must stop claiming the lock.
func TestMutexRenewalFailuresEndOwnership(t *testing.T) {
	setEnvironment(t, "test.MutexLease")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	bucket := uniqueScope("test_mutex_lease")
	base, err := tc.js.CreateKeyValue(tc.ctx, jetstream.KeyValueConfig{Bucket: bucket, TTL: 2 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), bucket) })
	kv := &failingUpdateKV{KeyValue: base}

	holder, err := NewMutex(kv, "lock", 300*time.Millisecond, 0, 0, tc.logger)
	require.NoError(t, err)
	other, err := NewMutex(base, "lock", 300*time.Millisecond, 0, 0, tc.logger)
	require.NoError(t, err)

	require.NoError(t, holder.TryLock(tc.ctx, 0))
	time.Sleep(500 * time.Millisecond) // a few successful renewals first
	require.True(t, holder.IsAcquired())

	kv.failing.Store(true)
	acquireWhenFree(t, tc.ctx, other, 10*time.Second)
	require.False(t, holder.IsAcquired(), "holder still claims the lock after its lease expired during failed renewals")
	require.NoError(t, other.Unlock(tc.ctx))
}
