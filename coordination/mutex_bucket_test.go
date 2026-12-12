package coordination

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func newMutexBucket(t *testing.T, tc *TestContext, ttl time.Duration) jetstream.KeyValue {
	t.Helper()
	bucket := uniqueScope("test_mutex_bucket")
	kv, err := CreateMutexBucket(tc.ctx, tc.js, bucket, ttl)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), bucket) })
	return kv
}

// serverHasLimitMarkers reports whether the server supports limit markers (NATS 2.11+).
func serverHasLimitMarkers(t *testing.T, tc *TestContext) bool {
	t.Helper()
	info, err := tc.js.AccountInfo(tc.ctx)
	require.NoError(t, err)
	return info.API.Level >= 1
}

func TestCreateMutexBucket(t *testing.T) {
	setEnvironment(t, "test.MutexBucket")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("Creates", func(t *testing.T) {
		kv := newMutexBucket(t, tc, 30*time.Second)
		status, err := kv.Status(tc.ctx)
		require.NoError(t, err)
		require.Equal(t, 30*time.Second, status.TTL())
		if serverHasLimitMarkers(t, tc) {
			require.Equal(t, 30*time.Second, status.LimitMarkerTTL())
		} else {
			require.Zero(t, status.LimitMarkerTTL(), "created without markers on a server before 2.11")
		}
		_, err = NewMutex(kv, "lock", time.Second, 0, 0, tc.logger)
		require.NoError(t, err)
	})

	t.Run("OpensExisting", func(t *testing.T) {
		kv := newMutexBucket(t, tc, 30*time.Second)
		again, err := CreateMutexBucket(tc.ctx, tc.js, kv.Bucket(), 30*time.Second)
		require.NoError(t, err)
		require.Equal(t, kv.Bucket(), again.Bucket())

		// A different TTL does not reconfigure the existing bucket.
		other, err := CreateMutexBucket(tc.ctx, tc.js, kv.Bucket(), time.Minute)
		require.NoError(t, err)
		status, err := other.Status(tc.ctx)
		require.NoError(t, err)
		require.Equal(t, 30*time.Second, status.TTL())
	})

	t.Run("RejectsNoTTL", func(t *testing.T) {
		_, err := CreateMutexBucket(tc.ctx, tc.js, uniqueScope("test_mutex_bucket"), 0)
		require.ErrorIs(t, err, ErrKvBucketNoTTL)

		bucket := uniqueScope("test_mutex_bucket_nottl")
		_, err = tc.js.CreateKeyValue(tc.ctx, jetstream.KeyValueConfig{Bucket: bucket})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), bucket) })
		_, err = CreateMutexBucket(tc.ctx, tc.js, bucket, time.Minute)
		require.ErrorIs(t, err, ErrKvBucketNoTTL)
	})
}

// With limit markers, a lock key that expires is announced to watchers, so a waiting Lock
// does not depend on its poll interval.
func TestMutexBucketAnnouncesExpiry(t *testing.T) {
	setEnvironment(t, "test.MutexBucket")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()
	if !serverHasLimitMarkers(t, tc) {
		t.Skip("limit markers need NATS 2.11+")
	}

	kv := newMutexBucket(t, tc, time.Second)
	_, err = kv.Create(tc.ctx, "lock", []byte("holder"))
	require.NoError(t, err)
	watcher, err := kv.Watch(tc.ctx, "lock", jetstream.UpdatesOnly())
	require.NoError(t, err)
	defer func() { _ = watcher.Stop() }()

	select {
	case entry := <-watcher.Updates():
		require.NotNil(t, entry)
		require.Equal(t, jetstream.KeyValuePurge, entry.Operation())
	case <-time.After(5 * time.Second):
		t.Fatal("no watch event when the lock key expired")
	}
}

// TryLock with a TTL works on the helper's bucket against a real server, with no wrapper:
// the key expires on the server and another instance can take the lock.
func TestMutexBucketTryLockWithTTL(t *testing.T) {
	setEnvironment(t, "test.MutexBucket")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()
	if !serverHasLimitMarkers(t, tc) {
		t.Skip("per-key TTL needs NATS 2.11+")
	}

	kv := newMutexBucket(t, tc, time.Minute)
	holder, err := NewMutex(kv, "lock", 10*time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	other, err := NewMutex(kv, "lock", 10*time.Second, 0, 0, tc.logger)
	require.NoError(t, err)

	require.NoError(t, holder.TryLock(tc.ctx, time.Second))
	require.ErrorIs(t, other.TryLock(tc.ctx, 0), ErrLockAlreadyHeldByOther)

	ctx, cancel := context.WithTimeout(tc.ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	require.NoError(t, other.Lock(ctx), "the 1s key should expire long before the bucket's 1m TTL")
	require.Less(t, time.Since(start), 3*time.Second)
	require.False(t, holder.IsAcquired())
	require.NoError(t, other.Unlock(tc.ctx))
}
