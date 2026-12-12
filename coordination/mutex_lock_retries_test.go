package coordination

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// Waiting while another instance legitimately holds the lock (and keeps renewing it) must
// not use up maxRetries: only ctx bounds the wait.
func TestMutexLockWaitsWhileHeld(t *testing.T) {
	setEnvironment(t, "test.MutexLockRetries")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	kv := newTestMutexBucket(t, tc)
	holder, err := NewMutex(kv, "lock", 300*time.Millisecond, 0, 0, tc.logger) // renews every 100ms
	require.NoError(t, err)
	require.NoError(t, holder.TryLock(tc.ctx, 0))
	defer func() { _ = holder.Unlock(context.Background()) }()

	waiter, err := NewMutex(kv, "lock", time.Second, 3, 0, tc.logger)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(tc.ctx, 2*time.Second)
	defer cancel()
	require.ErrorIs(t, waiter.Lock(ctx), context.DeadlineExceeded)
	require.False(t, waiter.IsAcquired())
}

// attemptSignalKV reports each Create attempt, so a test can act right after one.
type attemptSignalKV struct {
	jetstream.KeyValue
	attempts chan error
}

func (kv attemptSignalKV) Create(ctx context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	rev, err := kv.KeyValue.Create(ctx, key, value, opts...)
	kv.attempts <- err
	return rev, err
}

// A waiter must take the lock promptly when the holder releases it, not on its next poll.
// The release comes right after a failed attempt once the poll interval has reached its
// cap (2s, at least 1.6s with jitter), so only the watch can explain a quick acquisition.
func TestMutexLockWakesOnRelease(t *testing.T) {
	setEnvironment(t, "test.MutexLockRetries")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	kv := newTestMutexBucket(t, tc)
	holder, err := NewMutex(kv, "lock", time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	require.NoError(t, holder.TryLock(tc.ctx, 0))

	signal := attemptSignalKV{KeyValue: kv, attempts: make(chan error, 64)}
	waiter, err := NewMutex(signal, "lock", time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	acquired := make(chan time.Time, 1)
	go func() {
		if err := waiter.Lock(tc.ctx); err != nil {
			t.Errorf("Lock: %v", err)
			return
		}
		acquired <- time.Now()
	}()

	// Backoff doubles from 50ms per failed attempt, so after the sixth it is at the cap.
	for failed := 0; failed < 6; failed++ {
		select {
		case err := <-signal.attempts:
			require.ErrorIs(t, err, jetstream.ErrKeyExists)
		case <-time.After(10 * time.Second):
			t.Fatal("waiter stopped attempting")
		}
	}
	released := time.Now()
	require.NoError(t, holder.Unlock(tc.ctx))
	select {
	case at := <-acquired:
		require.Less(t, at.Sub(released), time.Second, "waiter took the released lock on a poll, not on the watch")
	case <-time.After(5 * time.Second):
		t.Fatal("waiter never took the released lock")
	}
	require.NoError(t, waiter.Unlock(tc.ctx))
}

// A holder that dies leaves its key to expire with the bucket TTL, which the server does
// without telling watchers. A waiter must still find the lock free, however small maxRetries.
func TestMutexLockAfterSilentExpiry(t *testing.T) {
	setEnvironment(t, "test.MutexLockRetries")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	bucket := uniqueScope("test_mutex_expiry")
	kv, err := tc.js.CreateKeyValue(tc.ctx, jetstream.KeyValueConfig{Bucket: bucket, TTL: time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), bucket) })

	holder, err := NewMutex(kv, "lock", time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	require.NoError(t, holder.TryLock(tc.ctx, 0))
	require.NoError(t, holder.CancelRenewal()) // the holder "crashes": no renewals, no delete

	waiter, err := NewMutex(kv, "lock", time.Second, 1, 0, tc.logger)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(tc.ctx, 10*time.Second)
	defer cancel()
	require.NoError(t, waiter.Lock(ctx))
	require.NoError(t, waiter.Unlock(tc.ctx))
}

// maxRetries counts races for a released lock that were lost to another instance; each
// wait still stops its watcher exactly once.
func TestMutexLockCountsLostRaces(t *testing.T) {
	setEnvironment(t, "test.MutexLockRetries")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	bucket := newTestMutexBucket(t, tc)
	holder, err := NewMutex(bucket, "lock", time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	require.NoError(t, holder.TryLock(tc.ctx, 0))

	type waiter struct {
		kv *countingWatchKV
		m  *Mutex
	}
	waiters := make([]waiter, 2)
	for i := range waiters {
		kv := &countingWatchKV{KeyValue: bucket}
		m, err := NewMutex(kv, "lock", time.Second, 1, 0, tc.logger)
		require.NoError(t, err)
		waiters[i] = waiter{kv: kv, m: m}
	}

	ctx, cancel := context.WithTimeout(tc.ctx, 10*time.Second)
	defer cancel()
	errs := make([]error, len(waiters))
	var wg sync.WaitGroup
	for i, w := range waiters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = w.m.Lock(ctx)
		}()
	}
	time.Sleep(500 * time.Millisecond) // both are waiting on the held lock
	require.NoError(t, holder.Unlock(tc.ctx))
	wg.Wait()

	// Exactly one wins; the other lost its one allowed race.
	won := 0
	for i, err := range errs {
		if err == nil {
			won++
			require.NoError(t, waiters[i].m.Unlock(tc.ctx))
			continue
		}
		require.True(t, errors.Is(err, ErrMaxRetriesExceeded), "waiter %d: %v", i, err)
	}
	require.Equal(t, 1, won)

	for i, w := range waiters {
		for j, n := range w.kv.stopCounts() {
			require.Equal(t, 1, n, "waiter %d watcher %d stopped %d times", i, j, n)
		}
	}
}
