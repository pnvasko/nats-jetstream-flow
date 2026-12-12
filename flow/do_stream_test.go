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
