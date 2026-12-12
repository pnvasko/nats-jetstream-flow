package flow

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFutureAwaitReturnsContextErrorOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := NewFuture[int](ctx, 0)
	cancel()

	v, err := f.Await()
	require.ErrorIs(t, err, context.Canceled, "Await must report cancellation, not a nil error")
	require.Zero(t, v)
}

func TestFutureAwaitPrefersPublishedResult(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := NewFuture[int](ctx, 0)
	f.SetValue(42)
	cancel()

	for i := 0; i < 100; i++ {
		v, err := f.Await()
		require.NoError(t, err)
		require.Equal(t, 42, v)
	}
}

// Run with -race: Await racing SetError on a cancelled context must not read err unsynchronised.
func TestFutureAwaitNoRaceWithWriter(t *testing.T) {
	for i := 0; i < 200; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		f := NewFuture[int](ctx, 0)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); f.SetError(errors.New("boom")) }()
		go func() { defer wg.Done(); cancel(); _, _ = f.Await(); _ = f.Done() }()
		wg.Wait()
	}
}

func TestFutureDoneOnlyAfterPublish(t *testing.T) {
	f := NewFuture[int](context.Background(), 0)
	require.False(t, f.Done())
	f.SetValue(1)
	require.True(t, f.Done())

	select {
	case <-f.Inner():
	case <-time.After(time.Second):
		t.Fatal("Inner must be closed after SetValue")
	}
}
