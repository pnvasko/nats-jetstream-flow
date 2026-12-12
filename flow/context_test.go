package flow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestLinkContext(t *testing.T) {
	parent := context.WithValue(context.Background(), "k", "v")
	stop, cancelStop := context.WithCancelCause(context.Background())
	ctx, release := LinkContext(parent, nil, stop)
	defer release()

	require.Equal(t, "v", ctx.Value("k"))
	require.NoError(t, ctx.Err())

	why := errors.New("sink closed")
	cancelStop(why)
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("a done stop context must cancel the linked context")
	}
	require.ErrorIs(t, context.Cause(ctx), why)
}

func TestLinkContextReleaseUnlinks(t *testing.T) {
	stop, cancelStop := context.WithCancel(context.Background())
	defer cancelStop()
	ctx, release := LinkContext(context.Background(), stop)
	release()
	require.ErrorIs(t, ctx.Err(), context.Canceled, "release cancels the linked context")
	require.NoError(t, stop.Err(), "release must not touch the stop context")
}

// ASTRA-7: stopping the sink must reach a context-aware handler.
func TestFanOutSinkStopReachesHandler(t *testing.T) {
	tracer := trace.NewNoopTracerProvider().Tracer("test.fanout.stop")
	for _, viaClose := range []bool{false, true} {
		handlerStarted := make(chan struct{})
		handlerStopped := make(chan struct{})
		handler := func(ctx context.Context, f *Future[Message]) error {
			close(handlerStarted)
			<-ctx.Done() // cooperative handler: waits until told to stop
			close(handlerStopped)
			return ctx.Err()
		}
		sink, err := NewFanOutSink[Message](context.Background(), "fanout_stop", handler, tracer, testLogger(t))
		require.NoError(t, err)

		runCtx, cancelRun := context.WithCancel(context.Background())
		require.NoError(t, sink.RunCtx(runCtx))

		msg, err := NewMessage("stop", []byte("x"))
		require.NoError(t, err)
		sink.In() <- msg
		<-handlerStarted

		closeCtx, cancelClose := context.WithTimeout(context.Background(), 10*time.Second)
		if viaClose {
			require.NoError(t, sink.Close(closeCtx), "Close must not hang on a handler waiting on its context")
		} else {
			cancelRun()
			require.NoError(t, sink.AwaitCompletion(5*time.Second), "cancelling RunCtx must end the sink")
		}
		select {
		case <-handlerStopped:
		case <-time.After(5 * time.Second):
			t.Fatalf("viaClose=%v: the handler's context was never cancelled", viaClose)
		}
		require.NoError(t, sink.Close(closeCtx))
		cancelClose()
		cancelRun()
	}
}
