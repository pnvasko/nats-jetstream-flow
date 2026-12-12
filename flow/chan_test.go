package flow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func drain(t *testing.T, ch <-chan any) []any {
	t.Helper()
	var got []any
	timeout := time.After(2 * time.Second)
	for {
		select {
		case v, ok := <-ch:
			if !ok {
				return got
			}
			got = append(got, v)
		case <-timeout:
			t.Fatal("Out() was not closed")
		}
	}
}

func TestChanSinkUpstreamCloseEndsOut(t *testing.T) {
	sink := NewChanSink(context.Background())
	require.NoError(t, sink.Run())

	go func() {
		for i := 0; i < 3; i++ {
			sink.In() <- i
		}
		close(sink.In()) // upstream owns In() and signals EOF by closing it
	}()

	require.Equal(t, []any{0, 1, 2}, drain(t, sink.Out()))
}

// Previously the sink closed the very channel the upstream also closed: a double close panic.
func TestChanSinkCancelAndUpstreamCloseDoNotPanic(t *testing.T) {
	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		sink := NewChanSink(ctx)
		require.NoError(t, sink.RunCtx(ctx))
		require.NoError(t, sink.RunCtx(ctx), "repeated RunCtx must be safe")

		sink.In() <- "x"
		cancel()
		close(sink.In())
		drain(t, sink.Out())
	}
}

func TestChanSinkClose(t *testing.T) {
	sink := NewChanSink(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, sink.Close(ctx))
	drain(t, sink.Out())
}

func TestChanSinkAwaitCompletionWaitsForEOF(t *testing.T) {
	sink := NewChanSink(context.Background())

	// Open and momentarily empty is not complete.
	require.Error(t, sink.AwaitCompletion(50*time.Millisecond), "an open sink with empty buffers must not report completion")

	sink.In() <- "late"
	close(sink.In())
	require.Equal(t, []any{"late"}, drain(t, sink.Out()))
	require.NoError(t, sink.AwaitCompletion(time.Second))
}
