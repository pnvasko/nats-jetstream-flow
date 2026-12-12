package coordination

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// countingWatchKV records every watcher Lock opens and how often each is stopped.
type countingWatchKV struct {
	jetstream.KeyValue
	mu       sync.Mutex
	watchers []*countingWatcher
}

type countingWatcher struct {
	jetstream.KeyWatcher
	mu    sync.Mutex
	stops int
}

func (w *countingWatcher) Stop() error {
	w.mu.Lock()
	w.stops++
	w.mu.Unlock()
	return w.KeyWatcher.Stop()
}

func (kv *countingWatchKV) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	inner, err := kv.KeyValue.Watch(ctx, keys, opts...)
	if err != nil {
		return nil, err
	}
	w := &countingWatcher{KeyWatcher: inner}
	kv.mu.Lock()
	kv.watchers = append(kv.watchers, w)
	kv.mu.Unlock()
	return w, nil
}

func (kv *countingWatchKV) stopCounts() []int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	counts := make([]int, len(kv.watchers))
	for i, w := range kv.watchers {
		w.mu.Lock()
		counts[i] = w.stops
		w.mu.Unlock()
	}
	return counts
}

// Observation (arbiter): Lock deferred each attempt's watcher stop inside its retry loop, so
// contended calls accumulated deferred closures and stopped every watcher twice on return.
// Each attempt must stop its own watcher exactly once.
func TestMutexLockStopsEachWatcherOnce(t *testing.T) {
	setEnvironment(t, "test.MutexLockWatcher")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	bucket := newTestMutexBucket(t, tc)
	holder, err := NewMutex(bucket, "lock", time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	require.NoError(t, holder.TryLock(tc.ctx, 0))
	defer func() { _ = holder.Unlock(context.Background()) }()

	t.Run("MaxRetries", func(t *testing.T) {
		kv := &countingWatchKV{KeyValue: bucket}
		waiter, err := NewMutex(kv, "lock", time.Second, 4, 0, tc.logger)
		require.NoError(t, err)
		require.ErrorIs(t, waiter.Lock(tc.ctx), ErrMaxRetriesExceeded)

		counts := kv.stopCounts()
		require.Len(t, counts, 4, "one watcher per contended attempt")
		for i, n := range counts {
			require.Equal(t, 1, n, "watcher %d stopped %d times", i, n)
		}
	})

	t.Run("ContextDeadline", func(t *testing.T) {
		kv := &countingWatchKV{KeyValue: bucket}
		waiter, err := NewMutex(kv, "lock", time.Second, 0, 0, tc.logger)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(tc.ctx, time.Second)
		defer cancel()
		require.ErrorIs(t, waiter.Lock(ctx), context.DeadlineExceeded)

		counts := kv.stopCounts()
		require.NotEmpty(t, counts)
		for i, n := range counts {
			require.Equal(t, 1, n, "watcher %d stopped %d times", i, n)
		}
	})
}
