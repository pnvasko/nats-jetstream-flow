package coordination

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// releaseTrackingCtx makes context.WithCancel register through AfterFunc, so the test can
// see whether a derived context is ever released: cancelling the child calls the stop
// function AfterFunc returned.
type releaseTrackingCtx struct {
	context.Context
	registered atomic.Int32
	released   atomic.Int32
}

// Value hides the parent's cancelCtx, so WithCancel falls back to AfterFunc.
func (c *releaseTrackingCtx) Value(any) any { return nil }

func (c *releaseTrackingCtx) AfterFunc(f func()) func() bool {
	c.registered.Add(1)
	stop := context.AfterFunc(c.Context, f)
	return func() bool {
		c.released.Add(1)
		return stop()
	}
}

// Observation (arbiter): NewWaitGroup derived a cancellable context and never cancelled it,
// neither when construction failed nor when the instance was done with.
func TestWaitGroupReleasesContext(t *testing.T) {
	setEnvironment(t, "test.WaitGroupShutdown")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("ConstructionFails", func(t *testing.T) {
		parent := &releaseTrackingCtx{Context: tc.ctx}
		_, err := NewWaitGroup(parent, tc.js, tc.tracer, tc.logger,
			WithScope[*WaitGroup](uniqueScope("test_wg_shutdown")),
			WithCleanupTTL[*WaitGroup](50*time.Millisecond)) // rejected: must exceed 100ms
		require.Error(t, err)
		require.EqualValues(t, 1, parent.registered.Load())
		require.EqualValues(t, 1, parent.released.Load(), "the derived context must be released when construction fails")
	})

	t.Run("Shutdown", func(t *testing.T) {
		parent := &releaseTrackingCtx{Context: tc.ctx}
		wg, err := NewWaitGroup(parent, tc.js, tc.tracer, tc.logger,
			WithScope[*WaitGroup](uniqueScope("test_wg_shutdown")))
		require.NoError(t, err)
		defer func() { _ = wg.Delete(context.Background()) }()
		require.Zero(t, parent.released.Load(), "a working instance keeps its context")

		require.NoError(t, wg.Add(tc.ctx, "group", 1))
		waitErr := make(chan error, 1)
		go func() { waitErr <- wg.Wait(context.Background(), "group") }()

		wg.Shutdown()
		select {
		case err := <-waitErr:
			require.ErrorIs(t, err, context.Canceled, "a pending Wait must end when the instance shuts down")
		case <-time.After(5 * time.Second):
			t.Fatal("Wait did not return after Shutdown")
		}
		require.EqualValues(t, 1, parent.released.Load())
		require.ErrorIs(t, wg.Context().Err(), context.Canceled)
	})
}
