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
	// The input is acked by the completion worker after the completion handler returns.
	select {
	case <-originalMsg.Acked():
	case <-time.After(5 * time.Second):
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

// ASTRA-13: the input must be settled only after the completion handler has finished, and
// a failing completion must nack it so it is redelivered.
func TestStreamSinkProducerSettlesAfterCompletion(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	defer nc.Close()

	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_sink_producer.settle")
	streamConfig, err := NewStreamConfig("test_stream_settle_01", []string{"test.settle.>"}, WithCleanupTtl(5*time.Minute))
	require.NoError(t, err)
	sinkConfig, err := NewStreamSinkConfig(streamConfig)
	require.NoError(t, err)

	noop := func(context.Context, *flow.Future[*Message]) error { return nil }

	cases := []struct {
		name      string
		complete  func() error
		wantAcked bool
	}{
		{"success", func() error { return nil }, true},
		{"error", func() error { return fmt.Errorf("downstream write failed") }, false},
		{"panic", func() error { panic("boom") }, false},
	}
	for _, tc := range cases {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batch=%v", tc.name, batch), func(t *testing.T) {
				original, err := NewMessage("settle-"+tc.name, []byte("x"))
				require.NoError(t, err)

				var ackedDuringHandler atomic.Bool
				var gotMessages atomic.Int32
				complete := func(_ context.Context, msgs *flow.Messages) error {
					select {
					case <-original.Done():
						ackedDuringHandler.Store(true)
					default:
					}
					gotMessages.Store(int32(len(msgs.Messages)))
					return tc.complete()
				}

				sink, err := NewStreamSinkProducer[*Message](baseCtx, "settle_sink", js, noop, complete, sinkConfig, tracer, logger)
				require.NoError(t, err)
				require.NoError(t, sink.Run())
				defer func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					require.NoError(t, sink.Close(ctx))
				}()

				if batch {
					msgs := flow.NewMessages(original)
					part, err := NewMessage("part", []byte("y"))
					require.NoError(t, err)
					msgs.Messages = append(msgs.Messages, part)
					sink.In() <- msgs
				} else {
					sink.In() <- original
				}

				select {
				case <-original.Done():
				case <-time.After(5 * time.Second):
					t.Fatal("input was never settled")
				}
				require.False(t, ackedDuringHandler.Load(), "input must not be settled before the completion handler finishes")
				require.EqualValues(t, 1, gotMessages.Load(), "the completion handler must receive the processed message")

				select {
				case <-original.Acked():
					require.True(t, tc.wantAcked, "a failed completion must not ack the input")
				case <-original.Nacked():
					require.False(t, tc.wantAcked, "a successful completion must ack the input")
				}
			})
		}
	}
}

// ASTRA-8: AwaitCompletion must wait for submitted completion tasks, not only for the input loop.
func TestStreamSinkProducerAwaitCompletionWaitsForTasks(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	defer nc.Close()

	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_sink_producer.await")
	streamConfig, err := NewStreamConfig("test_stream_await_01", []string{"test.await.>"}, WithCleanupTtl(5*time.Minute))
	require.NoError(t, err)
	sinkConfig, err := NewStreamSinkConfig(streamConfig)
	require.NoError(t, err)

	gate := make(chan struct{})
	started := make(chan struct{})
	noop := func(context.Context, *flow.Future[*Message]) error { return nil }
	complete := func(context.Context, *flow.Messages) error {
		close(started)
		<-gate // completion work still in progress
		return nil
	}

	sink, err := NewStreamSinkProducer[*Message](baseCtx, "await_sink", js, noop, complete, sinkConfig, tracer, logger)
	require.NoError(t, err)
	require.NoError(t, sink.Run())

	msg, err := NewMessage("await-1", []byte("x"))
	require.NoError(t, err)
	sink.In() <- msg
	<-started
	close(sink.In()) // input ends while the completion task is still running

	require.Error(t, sink.AwaitCompletion(300*time.Millisecond), "AwaitCompletion must not return while a completion task is running")
	select {
	case <-msg.Done():
		t.Fatal("input must not be settled before its completion finishes")
	default:
	}

	close(gate)
	require.NoError(t, sink.AwaitCompletion(5*time.Second))
	select {
	case <-msg.Acked():
	default:
		t.Fatal("after AwaitCompletion returns, the input must already be acked")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, sink.Close(ctx))
}

// ASTRA-7: stopping the sink must reach a context-aware consume handler; the input is
// nacked so it is redelivered.
func TestStreamSinkProducerStopReachesHandler(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	defer nc.Close()

	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_sink_producer.stop")
	streamConfig, err := NewStreamConfig("test_stream_stop_01", []string{"test.stop.>"}, WithCleanupTtl(5*time.Minute))
	require.NoError(t, err)
	sinkConfig, err := NewStreamSinkConfig(streamConfig)
	require.NoError(t, err)
	noopComplete := func(context.Context, *flow.Messages) error { return nil }

	for _, viaClose := range []bool{false, true} {
		t.Run(fmt.Sprintf("viaClose=%v", viaClose), func(t *testing.T) {
			handlerStarted := make(chan struct{})
			handlerStopped := make(chan struct{})
			handler := func(ctx context.Context, f *flow.Future[*Message]) error {
				close(handlerStarted)
				<-ctx.Done()
				close(handlerStopped)
				return ctx.Err()
			}
			sink, err := NewStreamSinkProducer[*Message](baseCtx, "stop_sink", js, handler, noopComplete, sinkConfig, tracer, logger)
			require.NoError(t, err)

			runCtx, cancelRun := context.WithCancel(context.Background())
			defer cancelRun()
			require.NoError(t, sink.RunCtx(runCtx))

			msg, err := NewMessage("stop-1", []byte("x"))
			require.NoError(t, err)
			sink.In() <- msg
			<-handlerStarted

			closeCtx, cancelClose := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancelClose()
			if viaClose {
				require.NoError(t, sink.Close(closeCtx), "Close must not hang on a handler waiting on its context")
			} else {
				cancelRun()
				require.NoError(t, sink.AwaitCompletion(5*time.Second), "cancelling RunCtx must end the sink")
			}

			select {
			case <-handlerStopped:
			case <-time.After(5 * time.Second):
				t.Fatal("the handler's context was never cancelled")
			}
			select {
			case <-msg.Nacked():
			case <-time.After(5 * time.Second):
				t.Fatal("an input whose handler was stopped must be nacked for redelivery")
			}
			require.NoError(t, sink.Close(closeCtx))
		})
	}
}
