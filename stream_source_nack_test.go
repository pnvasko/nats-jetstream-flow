package nats_jetstream_flow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	proto "github.com/pnvasko/nats-jetstream-flow/proto/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// ASTRA-22: workers ack out of order, so AckAll would let a later ack cover earlier
// messages that are still in flight or were nacked.
func TestStreamSourceConfigRejectsAckAllPolicy(t *testing.T) {
	cases := []struct {
		policy  jetstream.AckPolicy
		wantErr bool
	}{
		{jetstream.AckExplicitPolicy, false},
		{jetstream.AckNonePolicy, false},
		{jetstream.AckAllPolicy, true},
	}
	for _, tc := range cases {
		t.Run(tc.policy.String(), func(t *testing.T) {
			_, err := NewJetStreamSourceConfig(nil, "test_stream_ackpolicy", []string{"test.ackpolicy"}, nil,
				[]ConsumerConfigOption{WithAckPolicy(tc.policy)})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// ASTRA-20: TermSignal set on the message must terminate it, not fall through to the
// configured nak delay and get redelivered.
func TestStreamSourceHonoursMessageNackDelay(t *testing.T) {
	cases := []struct {
		name        string
		delay       time.Duration // set on the message before Nack; 0 leaves it unset
		redelivered bool
	}{
		{"Unset", 0, true},
		{"TermSignal", TermSignal, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseCtx, logger, nc, js, err := getJS(t)
			require.NoError(t, err)
			t.Cleanup(nc.Close)

			name := "test_nack_delay_" + tc.name
			subject := "test.nackdelay." + tc.name
			config, err := NewJetStreamSourceConfig(js, name, []string{subject},
				[]StreamConfigOption{WithCleanupTtl(5 * time.Minute)},
				[]ConsumerConfigOption{WithDurableName(name), WithAckWait(30 * time.Second)},
				WithNakDelayStreamSource(NewStaticDelay(200*time.Millisecond)),
			)
			require.NoError(t, err)
			tracer := trace.NewNoopTracerProvider().Tracer("test.stream_source.nackdelay")
			ss, err := NewStreamSource[*proto.Search](baseCtx, name, js, config, tracer, logger)
			require.NoError(t, err)
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_ = ss.Close(ctx)
			}()
			require.NoError(t, ss.Run())

			data, err := (&proto.Search{Id: 1}).MarshalVT()
			require.NoError(t, err)
			msg, err := NewMessage(fmt.Sprintf("nackdelay-%d", time.Now().UnixNano()), data)
			require.NoError(t, err)
			msg.SetSubject(subject)
			msg.SetContext(baseCtx)
			natsMsg, err := NewNatsMessage(msg)
			require.NoError(t, err)
			_, err = js.PublishMsg(baseCtx, natsMsg)
			require.NoError(t, err)

			select {
			case raw := <-ss.Out():
				got := raw.(*Message)
				if tc.delay != 0 {
					got.SetNackDelay(tc.delay)
				}
				require.True(t, got.Nack())
			case <-time.After(5 * time.Second):
				t.Fatal("no message received")
			}

			// The configured nak delay is 200ms, so a redelivery shows up well within 2s.
			select {
			case raw := <-ss.Out():
				got := raw.(*Message)
				require.True(t, got.Ack())
				require.True(t, tc.redelivered, "message was redelivered although it was nacked with TermSignal")
			case <-time.After(2 * time.Second):
				require.False(t, tc.redelivered, "nacked message was not redelivered")
			}
		})
	}
}
