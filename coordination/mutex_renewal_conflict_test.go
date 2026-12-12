package coordination

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Observation (arbiter): renewal must treat a revision conflict as a lost lock. The bucket
// TTL here is a minute, so a holder that treated the conflict as a transient error would
// keep claiming the lock until its lease ran out.
func TestMutexRenewalConflictEndsOwnership(t *testing.T) {
	setEnvironment(t, "test.MutexRenewalConflict")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	cases := []struct {
		name  string
		steal func(t *testing.T, m *Mutex)
	}{
		{"Overwritten", func(t *testing.T, m *Mutex) {
			_, err := m.kv.Put(tc.ctx, "lock", []byte("someone-else"))
			require.NoError(t, err)
		}},
		{"Deleted", func(t *testing.T, m *Mutex) {
			require.NoError(t, m.kv.Delete(tc.ctx, "lock"))
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			kv := newTestMutexBucket(t, tc) // TTL: one minute
			holder, err := NewMutex(kv, "lock", 300*time.Millisecond, 0, 0, tc.logger)
			require.NoError(t, err)
			require.NoError(t, holder.Lock(tc.ctx))
			defer func() { _ = holder.Unlock(context.Background()) }()
			time.Sleep(300 * time.Millisecond) // a few successful renewals first
			require.True(t, holder.IsAcquired())

			c.steal(t, holder)
			require.Eventually(t, func() bool { return !holder.IsAcquired() }, 2*time.Second, 20*time.Millisecond,
				"holder still claims the lock after its key was taken away")
		})
	}
}
