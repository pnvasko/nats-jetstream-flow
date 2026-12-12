package nats_jetstream_flow

import (
	"context"
	"fmt"
	"github.com/pnvasko/nats-jetstream-flow/flow"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"sync/atomic"
	"testing"
	"time"
)

func TestStreamSinkProducerWithRealNATS(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	require.NotNil(t, baseCtx)
	require.NotNil(t, logger)
	require.NotNil(t, nc)
	require.NotNil(t, js)
	defer nc.Close()
	baseCtx, baseCancel := context.WithCancel(baseCtx)
	defer baseCancel()

	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_sink_producer.tracer")
	require.NotNil(t, tracer)
	testStreamName := "test_stream_01"
	testStreamSubjects := []string{"test.subject.>"}
	testCleanupTtl := 5 * time.Minute

	var streamOpts []StreamConfigOption
	streamOpts = append(streamOpts, WithCleanupTtl(testCleanupTtl))

	streamConfig, err := NewStreamConfig(testStreamName, testStreamSubjects, streamOpts...)
	require.NoError(t, err)

	sinkConfig, err := NewStreamSinkConfig(streamConfig)
	require.NoError(t, err)
	require.NotNil(t, sinkConfig)

	in := make(chan any)
	source := flow.NewChanSource(in)

	jsProducerFunction := func(ctx context.Context, future *flow.Future[*Message]) error {
		fmt.Printf("jsProducerFunction:  %+v\n", future)
		return nil
		// return BaseJsProducerFunction(ctx, js, future, tracer, logger)
	}

	var completions atomic.Int32
	completed := make(chan struct{}, 8)
	jsCompletionFunction := func(ctx context.Context, messages *flow.Messages) error {
		completions.Add(1)
		completed <- struct{}{}
		return nil
	}

	sink, err := NewStreamSinkProducer[*Message](baseCtx,
		"test_sink",
		js,
		jsProducerFunction,
		jsCompletionFunction,
		sinkConfig,
		tracer,
		logger,
	)
	// sink, err := NewStreamSinkProducer[*Message](baseCtx, js, BaseJsProducerFunction, sinkConfig, tracer, logger)
	require.NoError(t, err)
	require.NotNil(t, sink)
	t.Logf("start sink %s", sink.Name())

	err = source.RunCtx(baseCtx)
	require.NoError(t, err)
	err = sink.RunCtx(baseCtx)
	require.NoError(t, err)

	inputValues := []string{"a", "b", "c"}
	originalMsg, err := NewMessage("original-msg-01", []byte("original-msg-data"))
	require.NoError(t, err)
	go func() {
		in <- originalMsg
	}()

	msgs := flow.NewMessages(originalMsg)

	for _, v := range inputValues {
		msg, err := NewMessage(v, []byte(v))
		require.NoError(t, err)
		msgs.Messages = append(msgs.Messages, msg)
	}
	inputMessages := []*flow.Messages{msgs}
	go flow.IngestSlice(inputMessages, in)
	go flow.CloseDeferred(baseCtx, in)

	go func() {
		source.
			Via(flow.NewPassThrough()).
			To(sink)
	}()

	// One single message and one batch were sent: expect two completions.
	for i := 0; i < 2; i++ {
		select {
		case <-completed:
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for completion %d, got %d", i+1, completions.Load())
		}
	}
	select {
	case <-originalMsg.Acked():
	default:
		t.Fatal("original message must be acked after a successful batch")
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	require.NoError(t, sink.Close(closeCtx))
	require.NoError(t, sink.AwaitCompletion(time.Second))
}

func TestStreamSinkProducerCloseReturns(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	defer nc.Close()

	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_sink_producer.close")
	streamConfig, err := NewStreamConfig("test_stream_close_01", []string{"test.close.>"}, WithCleanupTtl(5*time.Minute))
	require.NoError(t, err)
	sinkConfig, err := NewStreamSinkConfig(streamConfig)
	require.NoError(t, err)

	noop := func(context.Context, *flow.Future[*Message]) error { return nil }
	noopComplete := func(context.Context, *flow.Messages) error { return nil }

	for _, run := range []bool{false, true} {
		t.Run(fmt.Sprintf("started=%v", run), func(t *testing.T) {
			sink, err := NewStreamSinkProducer[*Message](baseCtx, "close_sink", js, noop, noopComplete, sinkConfig, tracer, logger)
			require.NoError(t, err)
			if run {
				require.NoError(t, sink.Run())
				require.Error(t, sink.Run(), "a second Run must be rejected")
			}

			// Close also releases the sink's ants pools, which can take a couple of seconds.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			start := time.Now()
			require.NoError(t, sink.Close(ctx), "Close on an idle sink must return without hitting its deadline")
			require.Less(t, time.Since(start), 5*time.Second)
			require.NoError(t, sink.Close(ctx), "Close must be idempotent")
			require.True(t, sink.consumePool.IsClosed() && sink.completePool.IsClosed(), "Close must release the sink's own pools")
			requireDefaultAntsPoolUsable(t)
		})
	}
}
