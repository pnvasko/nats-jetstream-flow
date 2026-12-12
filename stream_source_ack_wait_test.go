package nats_jetstream_flow

import (
	"context"
	"fmt"
	"testing"
	"time"

	proto "github.com/pnvasko/nats-jetstream-flow/proto/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// ASTRA-14: with BackOff configured the server's ack deadline for each delivery is a
// BackOff entry, not AckWait, so every entry must exceed processAckWait.
func TestStreamSourceConfigValidatesBackOff(t *testing.T) {
	cases := []struct {
		name    string
		backOff []int // milliseconds
		wantErr bool
	}{
		{"NoBackOff", nil, false},
		{"AllEntriesLonger", []int{20000, 60000}, false},
		{"FirstEntryTooShort", []int{1000, 60000}, true},
		{"LaterEntryTooShort", []int{60000, 5000}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			consumerOpts := []ConsumerConfigOption{WithAckWait(30 * time.Second)}
			if tc.backOff != nil {
				consumerOpts = append(consumerOpts, WithBackOff(tc.backOff))
			}
			_, err := NewJetStreamSourceConfig(nil, "test_stream_backoff", []string{"test.backoff"}, nil, consumerOpts,
				WithProcessAckWaitStreamSource(10*time.Second))
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// ASTRA-14: time spent waiting for downstream to take a message counts against
// processAckWait; a message not taken in time is nacked for redelivery instead of being
// held past the broker's ack deadline.
func TestStreamSourceNaksMessageNotTakenInTime(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	subject := "test.ackwait.enqueue"
	config, err := NewJetStreamSourceConfig(js, "test_stream_ackwait_enqueue", []string{subject},
		[]StreamConfigOption{WithCleanupTtl(5 * time.Minute)},
		[]ConsumerConfigOption{WithDurableName("test_consumer_ackwait_enqueue"), WithAckWait(5 * time.Second)},
		WithProcessAckWaitStreamSource(time.Second),
		WithOutputChannelBufferSizeStreamSource(0), // nothing is taken until the test reads
	)
	require.NoError(t, err)
	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_source.ackwait")
	ss, err := NewStreamSource[*proto.Search](baseCtx, "ackwait_source", js, config, tracer, logger)
	require.NoError(t, err)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = ss.Close(ctx)
	}()
	require.NoError(t, ss.Run())

	data, err := (&proto.Search{Id: 1}).MarshalVT()
	require.NoError(t, err)
	msg, err := NewMessage(fmt.Sprintf("ackwait-%d", time.Now().UnixNano()), data)
	require.NoError(t, err)
	msg.SetSubject(subject)
	msg.SetContext(baseCtx)
	natsMsg, err := NewNatsMessage(msg)
	require.NoError(t, err)
	_, err = js.PublishMsg(baseCtx, natsMsg)
	require.NoError(t, err)

	// Longer than processAckWait, shorter than AckWait: the first delivery must have been
	// given back by now, so what downstream finally takes is a redelivery.
	time.Sleep(2500 * time.Millisecond)
	select {
	case raw := <-ss.Out():
		got := raw.(*Message)
		delivered := ParseStringToUInt64(got.GetMessageMetadata(DefaultNumDeliveredKey))
		require.GreaterOrEqual(t, delivered, uint64(2), "the first delivery was held past processAckWait instead of being nacked")
		require.True(t, got.Ack())
	case <-time.After(5 * time.Second):
		t.Fatal("no message received")
	}
}
