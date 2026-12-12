package common

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// InitOpentelemetry used the deprecated AWS X-Ray propagator. It must install W3C Trace
// Context and Baggage, also when Uptrace itself is disabled.
func TestInitOpentelemetryUsesW3CPropagation(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
	t.Setenv("UPTRACE_DISABLED", "1") // no exporters; uptrace leaves the propagator alone

	cfg, err := NewDevOtlpConfig()
	require.NoError(t, err)
	require.NoError(t, InitOpentelemetry(cfg))

	fields := otel.GetTextMapPropagator().Fields()
	require.ElementsMatch(t, []string{"traceparent", "tracestate", "baggage"}, fields)

	// A span context written through the global propagator comes back intact.
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(trace.ContextWithSpanContext(context.Background(), sc), carrier)
	require.Contains(t, carrier, "traceparent")
	got := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(context.Background(), carrier))
	require.Equal(t, sc.TraceID(), got.TraceID())
	require.Equal(t, sc.SpanID(), got.SpanID())
}
