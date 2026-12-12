package coordination

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A Release whose write fails leaves the permit held: a retry must release it, and if it is
// never released, Lost must still report the lease running out.
func TestSemaphoreFailedReleaseKeepsPermit(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	cancelled, cancel := context.WithCancel(tc.ctx)
	cancel()

	t.Run("RetrySucceeds", func(t *testing.T) {
		s := newTestSemaphores(t, tc, 1, 1)[0]
		p, err := s.TryAcquire(tc.ctx)
		require.NoError(t, err)

		require.ErrorIs(t, p.Release(cancelled), context.Canceled)
		requireStatus(t, s, 1, 0)
		require.NoError(t, p.Release(tc.ctx))
		requireStatus(t, s, 0, 0)
		require.NoError(t, p.Release(tc.ctx), "releasing again does nothing")
	})

	t.Run("LostStillReported", func(t *testing.T) {
		s := newTestSemaphores(t, tc, 1, 1, WithLeaseTTL[*Semaphore](600*time.Millisecond))[0]
		p, err := s.TryAcquire(tc.ctx)
		require.NoError(t, err)

		require.Error(t, p.Release(cancelled))
		s.Close() // no more renewals: the lease runs out
		select {
		case <-p.Lost():
		case <-time.After(5 * time.Second):
			t.Fatal("Lost not closed after a failed Release and the lease running out")
		}
		require.ErrorIs(t, p.Release(tc.ctx), ErrPermitLost)
	})
}
