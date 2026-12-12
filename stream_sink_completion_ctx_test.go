package nats_jetstream_flow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/pnvasko/nats-jetstream-flow/flow"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

type completionCtxKey struct{}

// Observation (arbiter): completion spans started from the constructor's context, so the
// completion handler neither joined the input message's trace nor stopped on Close.
func TestStreamSinkProducerCompletionContext(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	defer nc.Close()

	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_sink_producer.completion_ctx")
	streamConfig, err := NewStreamConfig("test_stream_completion_ctx_01", []string{"test.completionctx.>"}, WithCleanupTtl(5*time.Minute))
	require.NoError(t, err)
	sinkConfig, err := NewStreamSinkConfig(streamConfig)
	require.NoError(t, err)

	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch=%v", batch), func(t *testing.T) {
			noop := func(context.Context, *flow.Future[*Message]) error { return nil }
			sawValue := make(chan any, 1)
			running := make(chan struct{})
			complete := func(ctx context.Context, _ *flow.Messages) error {
				sawValue <- ctx.Value(completionCtxKey{})
				close(running)
				<-ctx.Done() // a long downstream write that only stops when cancelled
				return ctx.Err()
			}
			sink, err := NewStreamSinkProducer[*Message](baseCtx, "completion_ctx_sink", js, noop, complete, sinkConfig, tracer, logger)
			require.NoError(t, err)
			require.NoError(t, sink.Run())

			input, err := NewMessage("completion-ctx", []byte("x"))
			require.NoError(t, err)
			input.SetContext(context.WithValue(baseCtx, completionCtxKey{}, "from-message"))
			if batch {
				msgs := flow.NewMessages(input)
				part, err := NewMessage("part", []byte("y"))
				require.NoError(t, err)
				msgs.Messages = append(msgs.Messages, part)
				sink.In() <- msgs
			} else {
				sink.In() <- input
			}

			select {
			case <-running:
			case <-time.After(5 * time.Second):
				t.Fatal("completion handler never ran")
			}
			require.Equal(t, "from-message", <-sawValue, "the completion handler must run in the input message's context")

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			require.NoError(t, sink.Close(ctx), "Close must cancel a running completion handler")
			select {
			case <-input.Nacked():
			case <-input.Acked():
				t.Fatal("a completion cancelled by Close must nack the input, not ack it")
			case <-time.After(time.Second):
				t.Fatal("input was not settled")
			}
		})
	}
}
