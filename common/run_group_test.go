package common

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func waitGoroutines(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	require.LessOrEqual(t, runtime.NumGoroutine(), want, "goroutines leaked after Run returned")
}

func TestRunGroupNoSignalGoroutineLeak(t *testing.T) {
	runOnce := func() {
		rg, err := NewRunGroup(WithSystemInterrupt(true))
		require.NoError(t, err)
		require.NoError(t, rg.Add("quick", func() error { return nil }, func(error) {}))
		require.NoError(t, rg.Run(context.Background()))
	}
	// The first signal.Notify starts os/signal's process-lifetime loop goroutine.
	runOnce()
	waitGoroutines(t, runtime.NumGoroutine())
	before := runtime.NumGoroutine()
	for i := 0; i < 20; i++ {
		rg, err := NewRunGroup(WithSystemInterrupt(true))
		require.NoError(t, err)
		require.NoError(t, rg.Add("quick", func() error { return nil }, func(error) {}))
		require.NoError(t, rg.Run(context.Background()))
	}
	waitGoroutines(t, before)
}

func TestRunGroupRejectsConcurrentRun(t *testing.T) {
	rg, err := NewRunGroup(WithSystemInterrupt(false))
	require.NoError(t, err)
	stop := make(chan struct{})
	require.NoError(t, rg.Add("blocker", func() error { <-stop; return nil }, func(error) {
		select {
		case <-stop:
		default:
			close(stop)
		}
	}))

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- rg.Run(ctx) }()

	require.Eventually(t, func() bool {
		rg.mu.Lock()
		defer rg.mu.Unlock()
		return rg.started
	}, time.Second, 5*time.Millisecond)
	require.Error(t, rg.Run(ctx), "a second concurrent Run must be rejected")

	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)

	rg.mu.Lock()
	started := rg.started
	rg.mu.Unlock()
	require.False(t, started)
}

func TestRunGroupWaitsForActorsToReturn(t *testing.T) {
	rg, err := NewRunGroup(WithSystemInterrupt(false), WithStopTimeout(2*time.Second))
	require.NoError(t, err)

	var slowReturned atomic.Bool
	slowStop := make(chan struct{})
	boom := errors.New("boom")

	require.NoError(t, rg.Add("failing", func() error { return boom }, func(error) {}))
	require.NoError(t, rg.Add("slow", func() error {
		<-slowStop
		time.Sleep(100 * time.Millisecond) // shutdown work after being interrupted
		slowReturned.Store(true)
		return nil
	}, func(error) { close(slowStop) }))

	require.ErrorIs(t, rg.Run(context.Background()), boom)
	require.True(t, slowReturned.Load(), "Run must not return before every actor's execute has returned")
}

func TestRunGroupStopTimeout(t *testing.T) {
	rg, err := NewRunGroup(WithSystemInterrupt(false), WithStopTimeout(100*time.Millisecond))
	require.NoError(t, err)
	hang := make(chan struct{})
	defer close(hang)
	require.NoError(t, rg.Add("done", func() error { return nil }, func(error) {}))
	require.NoError(t, rg.Add("stuck", func() error { <-hang; return nil }, func(error) {}))

	start := time.Now()
	err = rg.Run(context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second)
}

func TestRunGroupWaitsForInterrupts(t *testing.T) {
	rg, err := NewRunGroup(WithSystemInterrupt(false), WithStopTimeout(2*time.Second))
	require.NoError(t, err)

	var interruptFinished atomic.Bool
	require.NoError(t, rg.Add("done", func() error { return nil }, func(error) {
		time.Sleep(100 * time.Millisecond) // e.g. flushing or closing a connection
		interruptFinished.Store(true)
	}))

	require.NoError(t, rg.Run(context.Background()))
	require.True(t, interruptFinished.Load(), "Run must not return while an interrupt callback is still running")
}

func TestRunGroupStopTimeoutCoversInterrupts(t *testing.T) {
	rg, err := NewRunGroup(WithSystemInterrupt(false), WithStopTimeout(100*time.Millisecond))
	require.NoError(t, err)
	hang := make(chan struct{})
	defer close(hang)
	require.NoError(t, rg.Add("done", func() error { return nil }, func(error) { <-hang }))

	start := time.Now()
	require.ErrorIs(t, rg.Run(context.Background()), context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second)
}
