package flow

import (
	"context"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestFanOutSinkCloseReleasesOwnPoolOnly(t *testing.T) {
	logConfig, err := common.NewDevOtlpConfig()
	require.NoError(t, err)
	logger, err := common.NewLibLogger(logConfig)
	require.NoError(t, err)
	tracer := trace.NewNoopTracerProvider().Tracer("test.fanout")

	for _, run := range []bool{false, true} {
		sink, err := NewFanOutSink[Message](context.Background(), "fanout", func(context.Context, *Future[Message]) error { return nil }, tracer, logger)
		require.NoError(t, err)
		if run {
			require.NoError(t, sink.Run())
			require.Error(t, sink.Run(), "a second Run must be rejected")
		}

		// Releasing the sink's ants pools takes up to ~2s (100 sub-pools, slower under -race).
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		start := time.Now()
		require.NoError(t, sink.Close(ctx), "run=%v", run)
		require.NoError(t, sink.Close(ctx), "Close must be idempotent")
		cancel()
		require.Less(t, time.Since(start), 5*time.Second, "Close must not wait for its deadline")
		require.True(t, sink.consumePool.IsClosed())

		done := make(chan struct{})
		require.NoError(t, ants.Submit(func() { close(done) }), "closing a sink must not release the process-wide ants pool")
		<-done
	}
}
