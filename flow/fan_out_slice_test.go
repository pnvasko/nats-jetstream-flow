package flow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func requireClosed(t *testing.T, ch <-chan any, msg string) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal(msg)
		}
	}
}

func toSlice(v any) ([]any, error) { return []any{v}, nil }

// ASTRA-4: an idle FanOutSlice must close its output when its context is cancelled.
func TestFanOutSliceClosesOutputWhenCancelledIdle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fo := NewFanOutSlice[any](ctx, toSlice, nil, testLogger(t))
	cancel()
	requireClosed(t, fo.Out(), "output not closed after cancelling an idle FanOutSlice")
}

// ASTRA-4: cancelling while an element is waiting to be sent must still close the output.
func TestFanOutSliceClosesOutputWhenCancelledMidSend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fo := NewFanOutSlice[any](ctx, toSlice, nil, testLogger(t))
	fo.In() <- "pending" // accepted by stream, which now blocks sending to the unread output
	cancel()
	requireClosed(t, fo.Out(), "output not closed after cancelling mid-send")
}

// ASTRA-4: a convert error must not block on an unread or nil errors channel.
func TestFanOutSliceErrorReportDoesNotBlock(t *testing.T) {
	failing := func(any) ([]any, error) { return nil, errors.New("bad element") }
	for name, errorsCh := range map[string]chan error{"unread": make(chan error), "nil": nil} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fo := NewFanOutSlice[any](ctx, failing, errorsCh, testLogger(t))
			next := NewFanOutSlice[any](context.Background(), toSlice, nil, testLogger(t))
			fo.Via(next)
			fo.In() <- "x"
			cancel()
			// transmit closes next's input once it returns; next then closes its output.
			requireClosed(t, next.Out(), "transmit blocked reporting the convert error")
		})
	}
}

// ASTRA-4: ReadSlice must return when its context is done even if the channel stays open.
func TestReadSliceHonoursContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan []string, 1)
	go func() { done <- ReadSlice[string](ctx, make(chan any)) }()
	select {
	case got := <-done:
		require.Empty(t, got)
	case <-time.After(2 * time.Second):
		t.Fatal("ReadSlice ignored a cancelled context")
	}
}
