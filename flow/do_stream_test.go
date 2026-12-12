package flow

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/pnvasko/nats-jetstream-flow/common"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func testLogger(t *testing.T) common.Logger {
	t.Helper()
	cfg, err := common.NewDevOtlpConfig()
	require.NoError(t, err)
	logger, err := common.NewLibLogger(cfg)
	require.NoError(t, err)
	return logger
}

func sortedStrings(vs []any) []string {
	out := make([]string, 0, len(vs))
	for _, v := range vs {
		out = append(out, v.(string))
	}
	sort.Strings(out)
	return out
}

// ASTRA-1: closing the source must reach the end of the pipeline.
func TestDoStreamPropagatesEOF(t *testing.T) {
	in := make(chan any)
	sink := NewChanSink(context.Background())
	go NewChanSource(in).Via(NewPassThrough()).To(sinkWithoutWait{sink})

	go func() {
		in <- "a"
		in <- "b"
		close(in)
	}()
	require.Equal(t, []string{"a", "b"}, sortedStrings(drain(t, sink.Out())))
}

func TestMapToPropagatesEOF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tracer := trace.NewNoopTracerProvider().Tracer("test.do_stream")

	m, err := NewMap(ctx, func(s string) (string, error) { return strings.ToUpper(s), nil }, 1, tracer, testLogger(t))
	require.NoError(t, err)
	require.NoError(t, m.Run())

	in := make(chan any)
	sink := NewChanSink(ctx)
	viaDone := make(chan struct{})
	go func() {
		defer close(viaDone)
		NewChanSource(in).Via(m).To(sink)
	}()

	start := time.Now()
	go func() {
		for _, v := range []string{"a", "b", "c"} {
			in <- v
		}
		close(in)
	}()

	require.Equal(t, []string{"A", "B", "C"}, sortedStrings(drain(t, sink.Out())))
	select {
	case <-viaDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Map.To must return once the stream ends, not wait out its completion timeout")
	}
	require.Less(t, time.Since(start), 3*time.Second)
}

func TestMapUnTypedViaPropagatesEOF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tracer := trace.NewNoopTracerProvider().Tracer("test.do_stream")

	m, err := NewMapUnTyped(ctx, func(v any) (any, error) { return strings.ToUpper(v.(string)), nil }, 1, tracer, testLogger(t))
	require.NoError(t, err)
	require.NoError(t, m.Run())

	in := make(chan any)
	sink := NewChanSink(ctx)
	go NewChanSource(in).Via(m).Via(NewPassThrough()).To(sinkWithoutWait{sink})

	go func() {
		in <- "x"
		close(in)
	}()
	require.Equal(t, []string{"X"}, sortedStrings(drain(t, sink.Out())))
}

// sinkWithoutWait lets PassThrough.To return without blocking the test on AwaitCompletion.
type sinkWithoutWait struct{ *ChanSink }

func (s sinkWithoutWait) AwaitCompletion(time.Duration) error { return nil }

// ASTRA-6: a second Run must be rejected instead of starting a second loop that would
// double-close the output channel.
func TestMapRejectsSecondRun(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	tracer := trace.NewNoopTracerProvider().Tracer("test.map.run")

	typed, err := NewMap(ctx, func(s string) (string, error) { return s, nil }, 1, tracer, testLogger(t))
	require.NoError(t, err)
	untyped, err := NewMapUnTyped(ctx, func(v any) (any, error) { return v, nil }, 1, tracer, testLogger(t))
	require.NoError(t, err)

	require.NoError(t, typed.Run())
	require.Error(t, typed.Run(), "a second Run must be rejected")
	require.Error(t, typed.RunCtx(ctx), "a second RunCtx must be rejected")
	require.NoError(t, untyped.Run())
	require.Error(t, untyped.Run(), "a second Run must be rejected")

	// Stopping must close each output exactly once (a second loop would panic here).
	cancel()
	drain(t, typed.Out())
	drain(t, untyped.Out())
	time.Sleep(100 * time.Millisecond) // give any second loop time to reach its close
}
