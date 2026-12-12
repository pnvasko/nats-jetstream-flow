package nats_jetstream_flow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	proto "github.com/pnvasko/nats-jetstream-flow/proto/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// ASTRA-17: an explicit per-subject limit applies under any discard policy; the defaults
// are unchanged (one message per subject for DiscardNew, no limit for DiscardOld).
func TestCreateOrUpdateStreamMaxMsgsPerSubject(t *testing.T) {
	baseCtx, _, nc, js, err := getJS(t)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	cases := []struct {
		name          string
		opts          []StreamConfigOption
		wantMax       int64
		wantPerSubjct bool
	}{
		{"ExplicitDiscardOld", []StreamConfigOption{WithMaxMsgsPerSubject(3)}, 3, false},
		{"DefaultDiscardOld", nil, -1, false},
		{"DefaultDiscardNew", []StreamConfigOption{WithDiscardPolicy(jetstream.DiscardNew)}, 1, true},
		{"ExplicitDiscardNew", []StreamConfigOption{WithDiscardPolicy(jetstream.DiscardNew), WithMaxMsgsPerSubject(5)}, 5, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name := "test_stream_max_per_subject_" + tc.name
			opts := append([]StreamConfigOption{WithCleanupTtl(5 * time.Minute)}, tc.opts...)
			cfg, err := NewStreamConfig(name, []string{"test.max_per_subject." + tc.name}, opts...)
			require.NoError(t, err)
			_ = js.DeleteStream(baseCtx, name)
			stream, err := CreateOrUpdateStream(baseCtx, js, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = js.DeleteStream(context.Background(), name) })

			info, err := stream.Info(baseCtx)
			require.NoError(t, err)
			require.Equal(t, tc.wantMax, info.Config.MaxMsgsPerSubject)
			require.Equal(t, tc.wantPerSubjct, info.Config.DiscardNewPerSubject)
		})
	}

	_, err = NewStreamConfig("x", []string{"x"}, WithMaxMsgsPerSubject(0))
	require.Error(t, err, "a non-positive limit must be rejected")
}

// captureConsumer records the pull options Consume receives and refuses to start.
type captureConsumer struct {
	jetstream.Consumer
	opts []jetstream.PullConsumeOpt
}

var errCaptured = errors.New("captured")

func (c *captureConsumer) Consume(_ jetstream.MessageHandler, opts ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	c.opts = opts
	return nil, errCaptured
}

// ASTRA-17: WithFetchBatchSizeStreamSource must reach Consume as PullMaxMessages, ahead of
// explicit pull options so that those take precedence.
func TestStreamSourceFetchBatchSize(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	config, err := NewJetStreamSourceConfig(js, "test_stream_fetch_batch", []string{"test.fetch_batch"},
		[]StreamConfigOption{WithCleanupTtl(5 * time.Minute)},
		[]ConsumerConfigOption{WithDurableName("test_consumer_fetch_batch"), WithPullOptions(jetstream.PullExpiry(5 * time.Second))},
		WithFetchBatchSizeStreamSource(7))
	require.NoError(t, err)
	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_source.fetch_batch")
	ss, err := NewStreamSource[*proto.Search](baseCtx, "fetch_batch_source", js, config, tracer, logger)
	require.NoError(t, err)

	capture := &captureConsumer{Consumer: ss.consumer}
	ss.consumer = capture
	require.ErrorIs(t, ss.Run(), errCaptured)

	require.Len(t, capture.opts, 2)
	require.Equal(t, jetstream.PullMaxMessages(7), capture.opts[0])
	require.Equal(t, jetstream.PullExpiry(5*time.Second), capture.opts[1])

	_, err = NewJetStreamSourceConfig(js, "x", []string{"x"}, nil, nil, WithFetchBatchSizeStreamSource(0))
	require.Error(t, err, "a non-positive batch size must be rejected")
}
