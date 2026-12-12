package flow

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// ASTRA-17: the poolSizePerPool argument of NewMap/NewMapUnTyped must size the pool;
// an explicit option still overrides it.
func TestMapPoolSizePerPoolArgument(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tracer := trace.NewNoopTracerProvider().Tracer("test.map.pool")

	typed, err := NewMap(ctx, func(s string) (string, error) { return s, nil }, 7, tracer, testLogger(t))
	require.NoError(t, err)
	require.Equal(t, DefaultPoolSize*7, typed.mapPool.Cap())

	untyped, err := NewMapUnTyped(ctx, func(v any) (any, error) { return v, nil }, 7, tracer, testLogger(t))
	require.NoError(t, err)
	require.Equal(t, DefaultPoolSize*7, untyped.mapPool.Cap())

	overridden, err := NewMap(ctx, func(s string) (string, error) { return s, nil }, 7, tracer, testLogger(t),
		WithMapPoolSizePerPool[string, string](3))
	require.NoError(t, err)
	require.Equal(t, DefaultPoolSize*3, overridden.mapPool.Cap())

	fallback, err := NewMap(ctx, func(s string) (string, error) { return s, nil }, 0, tracer, testLogger(t))
	require.NoError(t, err)
	require.Equal(t, DefaultPoolSize*DefaultPoolSizePerPool, fallback.mapPool.Cap())
}
