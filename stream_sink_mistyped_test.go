package nats_jetstream_flow

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pnvasko/nats-jetstream-flow/flow"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// foreignMessage is a flow.Message that is not *Message, so a StreamSinkProducer[*Message]
// cannot process it. Ack and Nack reach the embedded message.
type foreignMessage struct{ *Message }

func requireSettled(t *testing.T, m *Message, wantAcked bool, what string) {
	t.Helper()
	select {
	case <-m.Acked():
		require.True(t, wantAcked, "%s was acked, want nacked", what)
	case <-m.Nacked():
		require.False(t, wantAcked, "%s was nacked, want acked", what)
	case <-time.After(5 * time.Second):
		t.Fatalf("%s was never settled", what)
	}
}

// Observation (arbiter): a single mistyped message made the sink 'break LOOP', shutting it
// down for good and leaving the input unsettled. It must be nacked and the sink must go on.
func TestStreamSinkProducerRejectsMistypedMessage(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	defer nc.Close()

	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_sink_producer.mistyped")
	streamConfig, err := NewStreamConfig("test_stream_mistyped_01", []string{"test.mistyped.>"}, WithCleanupTtl(5*time.Minute))
	require.NoError(t, err)
	sinkConfig, err := NewStreamSinkConfig(streamConfig)
	require.NoError(t, err)

	newMsg := func(id string) *Message {
		m, err := NewMessage(id, []byte(id))
		require.NoError(t, err)
		return m
	}

	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch=%v", batch), func(t *testing.T) {
			var consumed atomic.Int32
			consume := func(context.Context, *flow.Future[*Message]) error { consumed.Add(1); return nil }
			complete := func(context.Context, *flow.Messages) error { return nil }
			sink, err := NewStreamSinkProducer[*Message](baseCtx, "mistyped_sink", js, consume, complete, sinkConfig, tracer, logger)
			require.NoError(t, err)
			require.NoError(t, sink.Run())
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				require.NoError(t, sink.Close(ctx))
			}()

			bad := newMsg("bad")
			if batch {
				msgs := flow.NewMessages(bad)
				msgs.Messages = append(msgs.Messages, newMsg("good-part"), &foreignMessage{newMsg("foreign-part")})
				sink.In() <- msgs
			} else {
				sink.In() <- &foreignMessage{bad}
			}
			requireSettled(t, bad, false, "the mistyped input")
			require.Zero(t, consumed.Load(), "no handler may run for an input that is rejected")

			// The sink must still be running and processing.
			good := newMsg("good")
			select {
			case sink.In() <- good:
			case <-sink.Stopped():
				t.Fatal("sink stopped after a mistyped message")
			case <-time.After(5 * time.Second):
				t.Fatal("sink no longer reads its input")
			}
			requireSettled(t, good, true, "the next valid input")
		})
	}
}
