package flow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func requireSignalled(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

// ASTRA-11: a stage whose downstream stops reading stops too, and the stop travels upstream.
func TestStopPropagatesUpstream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tracer := trace.NewNoopTracerProvider().Tracer("test.stop.propagation")
	m, err := NewMap(ctx, func(s string) (string, error) { return s, nil }, 1, tracer, testLogger(t))
	require.NoError(t, err)
	require.NoError(t, m.Run())

	head := NewPassThrough()
	down := newStoppingInlet()
	head.Via(m).Via(down)
	go func() { head.In() <- "a" }()
	time.Sleep(100 * time.Millisecond)

	down.stop()
	requireSignalled(t, m.Stopped(), "Map did not stop after its downstream stopped")
	requireSignalled(t, head.Stopped(), "upstream PassThrough did not stop after the Map stopped")
	requireClosed(t, m.Out(), "Map output not closed after stopping")
}

func TestStoppedSignalsOnCancel(t *testing.T) {
	tracer := trace.NewNoopTracerProvider().Tracer("test.stopped")

	ctx, cancel := context.WithCancel(context.Background())
	sink := NewChanSink(ctx)
	m, err := NewMapUnTyped(ctx, func(v any) (any, error) { return v, nil }, 1, tracer, testLogger(t))
	require.NoError(t, err)
	require.NoError(t, m.Run())
	fo := NewFanOutSlice[any](ctx, toSlice, nil, testLogger(t))
	sf, err := NewSplitByPredicateFlow(ctx, SplitFlowHandlers{}, testLogger(t))
	require.NoError(t, err)

	cancel()
	requireSignalled(t, sink.Stopped(), "ChanSink.Stopped not closed after cancel")
	requireSignalled(t, m.Stopped(), "MapUnTyped.Stopped not closed after cancel")
	requireSignalled(t, fo.Stopped(), "FanOutSlice.Stopped not closed after cancel")
	requireSignalled(t, sf.Stopped(), "SplitByPredicateFlow.Stopped not closed after cancel")
}
