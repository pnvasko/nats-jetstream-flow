package flow

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// collectUntilClosed reads ch until it closes, failing if that takes longer than within.
func collectUntilClosed(t *testing.T, ch <-chan any, within time.Duration) []any {
	t.Helper()
	var got []any
	deadline := time.After(within)
	for {
		select {
		case v, ok := <-ch:
			if !ok {
				return got
			}
			got = append(got, v)
		case <-deadline:
			t.Fatalf("output not closed within %s; got %v so far", within, got)
		}
	}
}

func mapSubFlow(t *testing.T, ctx context.Context, fn func(any) (any, error)) *SubFlowDefinition {
	t.Helper()
	tracer := trace.NewNoopTracerProvider().Tracer("test.split.flow")
	m, err := NewMapUnTyped(ctx, fn, 1, tracer, testLogger(t))
	require.NoError(t, err)
	require.NoError(t, m.Run())
	return &SubFlowDefinition{Input: m, Flow: m}
}

func feedAndClose(sf *SplitByPredicateFlow, values ...any) {
	for _, v := range values {
		sf.In() <- v
	}
	close(sf.in)
}

func always(any) bool { return true }

// ASTRA-12: a sub-flow emitting several outputs per input must have all of them forwarded.
func TestSplitByPredicateFlowExpandingSubFlow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	expand := NewFanOutSlice[any](ctx, func(v any) ([]any, error) {
		return []any{v, v.(string) + "!"}, nil
	}, nil, testLogger(t))
	sub := &SubFlowDefinition{Input: expand, Flow: expand.Via(NewPassThrough())}

	sf, err := NewSplitByPredicateFlow(ctx, SplitFlowHandlers{
		"all": {Predicate: always, Flow: sub},
	}, testLogger(t))
	require.NoError(t, err)

	go feedAndClose(sf, "a", "b")
	got := collectUntilClosed(t, sf.Out(), 3*time.Second)
	require.ElementsMatch(t, []any{"a", "a!", "b", "b!"}, got)
}

// ASTRA-12: a sub-flow emitting nothing for an input must not stall the flow until timeout
// nor steal another input's output.
func TestSplitByPredicateFlowFilteringSubFlow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := mapSubFlow(t, ctx, func(v any) (any, error) {
		if v == "drop" {
			return nil, errors.New("filtered")
		}
		return v, nil
	})

	sf, err := NewSplitByPredicateFlow(ctx, SplitFlowHandlers{
		"all": {Predicate: always, Flow: sub},
	}, testLogger(t), WithTimeout(10*time.Second))
	require.NoError(t, err)

	go feedAndClose(sf, "drop", "keep")
	got := collectUntilClosed(t, sf.Out(), 5*time.Second)
	require.Equal(t, []any{"keep"}, got)
}

// ASTRA-12: when the input ends, the flow closes its sub-flows' inputs, waits for them to
// finish and calls their Close before closing its own output.
func TestSplitByPredicateFlowShutsDownSubFlows(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pt := NewPassThrough()
	var closed atomic.Int32
	sub := &SubFlowDefinition{Input: pt, Flow: pt, Close: func() error {
		closed.Add(1)
		return nil
	}}
	// Two handlers sharing one sub-flow: its input must be closed and Close called once.
	sf, err := NewSplitByPredicateFlow(ctx, SplitFlowHandlers{
		"one": {Predicate: always, Flow: sub},
		"two": {Predicate: always, Flow: sub},
	}, testLogger(t), WithMatchMode(MatchFirst))
	require.NoError(t, err)

	go feedAndClose(sf, "x")
	got := collectUntilClosed(t, sf.Out(), 3*time.Second)
	require.Equal(t, []any{"x"}, got)
	require.Equal(t, int32(1), closed.Load(), "sub-flow Close must be called exactly once")
	requireClosed(t, pt.Out(), "sub-flow output not closed")
}

// Elements are routed by predicate, with unmatched ones going to the default handler.
func TestSplitByPredicateFlowRoutes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tag := func(prefix string) *SubFlowDefinition {
		return mapSubFlow(t, ctx, func(v any) (any, error) { return prefix + v.(string), nil })
	}
	sf, err := NewSplitByPredicateFlow(ctx, SplitFlowHandlers{
		"a":                        {Predicate: func(v any) bool { return v.(string)[0] == 'a' }, Flow: tag("A:")},
		"b":                        {Predicate: func(v any) bool { return v.(string)[0] == 'b' }, Flow: tag("B:")},
		DefaultPredicateHandlerKey: {Flow: tag("D:")},
	}, testLogger(t))
	require.NoError(t, err)

	go feedAndClose(sf, "a1", "b1", "c1", "a2")
	got := collectUntilClosed(t, sf.Out(), 3*time.Second)
	require.ElementsMatch(t, []any{"A:a1", "B:b1", "D:c1", "A:a2"}, got)
}

func TestSplitByPredicateFlowRejectsIncompleteHandler(t *testing.T) {
	_, err := NewSplitByPredicateFlow(context.Background(), SplitFlowHandlers{
		"broken": {Predicate: always},
	}, testLogger(t))
	require.Error(t, err)
}
