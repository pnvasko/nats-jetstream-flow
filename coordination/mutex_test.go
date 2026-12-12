package coordination

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func newTestMutexBucket(t *testing.T, tc *TestContext) jetstream.KeyValue {
	t.Helper()
	bucket := uniqueScope("test_mutex")
	kv, err := tc.js.CreateKeyValue(tc.ctx, jetstream.KeyValueConfig{Bucket: bucket, TTL: time.Minute})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), bucket) })
	return kv
}

func TestMutexUnlock(t *testing.T) {
	setEnvironment(t, "test.Mutex")

	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	for _, maxRetries := range []int{0, 3} {
		t.Run(map[int]string{0: "UnlimitedRetries", 3: "BoundedRetries"}[maxRetries], func(t *testing.T) {
			kv := newTestMutexBucket(t, tc)

			holder, err := NewMutex(kv, "lock", time.Second, maxRetries, 0, tc.logger)
			require.NoError(t, err)
			other, err := NewMutex(kv, "lock", time.Second, maxRetries, 0, tc.logger)
			require.NoError(t, err)

			require.NoError(t, holder.TryLock(tc.ctx, 0))
			require.ErrorIs(t, other.TryLock(tc.ctx, 0), ErrLockAlreadyHeldByOther)

			ctx, cancel := context.WithTimeout(tc.ctx, 5*time.Second)
			defer cancel()
			require.NoError(t, holder.Unlock(ctx))
			require.False(t, holder.IsAcquired(), "Unlock must clear local state")

			_, err = kv.Get(tc.ctx, "lock")
			require.ErrorIs(t, err, jetstream.ErrKeyNotFound, "Unlock must delete the key")

			require.NoError(t, other.TryLock(tc.ctx, 0), "another instance must be able to acquire after Unlock")
			require.NoError(t, other.Unlock(ctx))
		})
	}

	t.Run("LockLostToOther", func(t *testing.T) {
		kv := newTestMutexBucket(t, tc)

		holder, err := NewMutex(kv, "lock", time.Second, 0, 0, tc.logger)
		require.NoError(t, err)
		require.NoError(t, holder.TryLock(tc.ctx, 0))

		// Simulate the lease expiring and another instance taking the key.
		_, err = kv.Put(tc.ctx, "lock", []byte("someone-else"))
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(tc.ctx, 5*time.Second)
		defer cancel()
		require.ErrorIs(t, holder.Unlock(ctx), ErrLockLost)
		require.False(t, holder.IsAcquired())

		entry, err := kv.Get(tc.ctx, "lock")
		require.NoError(t, err)
		require.Equal(t, []byte("someone-else"), entry.Value(), "Unlock must not delete another owner's key")
	})
}
