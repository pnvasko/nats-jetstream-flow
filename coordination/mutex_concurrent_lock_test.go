package coordination

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// ASTRA-16: concurrent Lock calls on one instance back off with jitter at the same time;
// run with -race, they must not share unsynchronised state.
func TestMutexConcurrentLockOnOneInstance(t *testing.T) {
	setEnvironment(t, "test.MutexConcurrentLock")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	kv := newTestMutexBucket(t, tc)
	holder, err := NewMutex(kv, "lock", time.Second, 0, 0, tc.logger)
	require.NoError(t, err)
	require.NoError(t, holder.TryLock(tc.ctx, 0))
	defer func() { _ = holder.Unlock(context.Background()) }()

	waiter, err := NewMutex(kv, "lock", time.Second, 0, 0, tc.logger)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(tc.ctx, 1500*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// The lock stays held by holder, so every call backs off until ctx ends.
			require.ErrorIs(t, waiter.Lock(ctx), context.DeadlineExceeded)
		}()
	}
	wg.Wait()
	require.False(t, waiter.IsAcquired())
}
