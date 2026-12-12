package nats_jetstream_flow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/panjf2000/ants/v2"
	proto "github.com/pnvasko/nats-jetstream-flow/proto/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func newLifecycleSource(t *testing.T, name string) (*StreamSource[*proto.Search], func(int)) {
	t.Helper()
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	subject := "test.lifecycle." + name
	config, err := NewJetStreamSourceConfig(js, "test_stream_lifecycle_"+name, []string{subject},
		[]StreamConfigOption{WithCleanupTtl(5 * time.Minute)},
		[]ConsumerConfigOption{WithDurableName("test_consumer_lifecycle_" + name)})
	require.NoError(t, err)
	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_source.lifecycle")
	ss, err := NewStreamSource[*proto.Search](baseCtx, "lifecycle_source", js, config, tracer, logger)
	require.NoError(t, err)

	publish := func(i int) {
		data, err := (&proto.Search{Id: int32(i)}).MarshalVT()
		require.NoError(t, err)
		msg, err := NewMessage(fmt.Sprintf("lifecycle-%s-%d", name, i), data)
		require.NoError(t, err)
		msg.SetSubject(subject)
		msg.SetContext(baseCtx)
		natsMsg, err := NewNatsMessage(msg)
		require.NoError(t, err)
		_, err = js.PublishMsg(baseCtx, natsMsg)
		require.NoError(t, err)
	}
	return ss, publish
}

func requireClosed(t *testing.T, ch <-chan any) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("Out() must be closed after the source stops")
		}
	}
}

func requireDefaultAntsPoolUsable(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	require.NoError(t, ants.Submit(func() { close(done) }), "closing a component must not release the process-wide ants pool")
	<-done
}

func TestStreamSourceRunThenClose(t *testing.T) {
	ss, publish := newLifecycleSource(t, "run_close")
	require.NoError(t, ss.Run())
	require.Error(t, ss.Run(), "a second Run must be rejected")

	publish(1)
	select {
	case raw := <-ss.Out():
		msg := raw.(*Message)
		require.True(t, msg.Ack())
	case <-time.After(5 * time.Second):
		t.Fatal("no message received")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, ss.Close(ctx))
	requireClosed(t, ss.Out())
	require.NoError(t, ss.AwaitCompletion(time.Second))
	require.True(t, ss.pool.IsClosed(), "the source must release its own pool")
	requireDefaultAntsPoolUsable(t)
}

func TestStreamSourceStopsOnRunContext(t *testing.T) {
	ss, _ := newLifecycleSource(t, "run_ctx")
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, ss.RunCtx(runCtx))
	cancelRun()

	require.NoError(t, ss.AwaitCompletion(3*time.Second))
	// Completion must mean fully stopped, including the worker pool.
	require.True(t, ss.pool.IsClosed(), "the pool must be released before completion is signalled")
	requireClosed(t, ss.Out())
}

func TestStreamSourceCloseWithoutRun(t *testing.T) {
	ss, _ := newLifecycleSource(t, "never_run")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	require.NoError(t, ss.Close(ctx))
	require.Less(t, time.Since(start), time.Second)
	requireClosed(t, ss.Out())
	require.Error(t, ss.Run(), "Run after Close must be rejected")
	requireDefaultAntsPoolUsable(t)
}
