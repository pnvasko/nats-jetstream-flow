package flow

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/ants/v2"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

type FanOutSinkConsumeFunction[T any] func(context.Context, *Future[T]) error
type FanOutSink[T Message] struct {
	ctx    context.Context
	cancel context.CancelFunc

	closing   chan struct{} // always non-nil
	done      chan struct{} // closed when process() exits
	closeOnce sync.Once
	started   atomic.Bool

	wg sync.WaitGroup

	in chan any

	name     string
	spanName string
	tracer   trace.Tracer
	logger   common.Logger

	consumePool     *ants.MultiPoolWithFunc
	consumeHandler  FanOutSinkConsumeFunction[T]
	poolSize        int
	poolSizePerPool int
}

const (
	defaultFanOutSinkPoolSize        = 100
	defaultFanOutSinkPoolSizePerPool = 1000
)

func NewFanOutSink[T Message](ctx context.Context,
	spanName string,
	consumeHandler FanOutSinkConsumeFunction[T],
	tracer trace.Tracer,
	logger common.Logger,
) (*FanOutSink[T], error) {
	var err error
	fos := &FanOutSink[T]{
		name:            fmt.Sprintf("%s sink.", spanName),
		spanName:        spanName,
		in:              make(chan any, 10000),
		closing:         make(chan struct{}),
		done:            make(chan struct{}),
		poolSize:        defaultFanOutSinkPoolSize,
		poolSizePerPool: defaultFanOutSinkPoolSizePerPool,
		tracer:          tracer,
		logger:          logger,
		consumeHandler:  consumeHandler,
	}
	fos.ctx, fos.cancel = context.WithCancel(ctx)

	fos.consumePool, err = ants.NewMultiPoolWithFunc(fos.poolSize, fos.poolSizePerPool, func(im interface{}) {
		defer fos.wg.Done()

		future, ok := im.(*Future[T])
		if !ok {
			fos.logger.Ctx(fos.ctx).Error("fanout sink: received non-*Future")
			return
		}
		defer future.CloseInner()

		msgSpanCtx, msgSpan := fos.tracer.Start(future.Context(), fos.spanName+".sink.consume")
		defer msgSpan.End()

		if err := fos.consumeHandler(msgSpanCtx, future); err != nil {
			future.SetError(err)
			msgSpan.SetStatus(codes.Error, err.Error())
		}
	}, ants.RoundRobin)

	if err != nil {
		fos.cancel()
		return nil, err
	}

	return fos, nil
}

func (fos *FanOutSink[T]) Name() string {
	return fos.name
}

func (fos *FanOutSink[T]) In() chan<- any {
	return fos.in
}

func (fos *FanOutSink[T]) Run() error {
	return fos.RunCtx(fos.ctx)
}

func (fos *FanOutSink[T]) RunCtx(ctx context.Context) error {
	if !fos.started.CompareAndSwap(false, true) {
		return fmt.Errorf("fanout sink %q already started", fos.name)
	}
	go fos.process(ctx)
	return nil
}

func (fos *FanOutSink[T]) AwaitCompletion(timeout time.Duration) error {
	timer := time.NewTimer(timeout)

	select {
	case <-fos.done:
		return nil
	case <-timer.C:
		return fmt.Errorf("await completion timeout")
	}
}

// Close stops intake, then waits (until ctx is done) for the processing loop and in-flight
// work, and releases this sink's own worker pool.
func (fos *FanOutSink[T]) Close(ctx context.Context) error {
	fos.closeOnce.Do(func() {
		close(fos.closing)
		fos.cancel()
	})

	// Once the loop has exited nothing calls wg.Add, so waiting on wg is safe.
	if fos.started.Load() {
		select {
		case <-fos.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	waitWG := make(chan struct{})
	go func() {
		fos.wg.Wait()
		close(waitWG)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-waitWG:
	}

	// Every handler has returned by now; a slow release only means ants' idle worker
	// goroutines are still winding down, so log it rather than fail Close.
	if err := fos.consumePool.ReleaseTimeout(releaseTimeout(ctx)); err != nil && !errors.Is(err, ants.ErrPoolClosed) {
		fos.logger.Ctx(fos.ctx).Warn("fanout sink: pool release did not finish in time", zap.Error(err), zap.String("sink", fos.name))
	}
	return nil
}

// releaseTimeout bounds a pool release by ctx's deadline, defaulting to 2s.
func releaseTimeout(ctx context.Context) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		if d := time.Until(deadline); d > 0 {
			return d
		}
		return time.Millisecond
	}
	return 2 * time.Second
}

// Stopped is closed once the processing loop has exited and no longer reads In().
func (fos *FanOutSink[T]) Stopped() <-chan struct{} {
	return fos.done
}

func (fos *FanOutSink[T]) Complete() error {
	<-fos.ctx.Done()
	return fos.ctx.Err()
}

func (fos *FanOutSink[T]) process(ctx context.Context) {
	defer close(fos.done)

	for {
		select {
		case <-fos.closing:
			return
		case <-ctx.Done():
			return
		case <-fos.ctx.Done():
			return
		case msg, ok := <-fos.in:
			if !ok {
				fos.logger.Ctx(ctx).Debug("stream sink received message from a context cancelled")
				return
			}
			message, ok := msg.(Message)
			if !ok {
				fos.logger.Ctx(ctx).Sugar().Errorf("fanout sink: unsupported type %T; expected Message", msg)
				continue
			}
			typedMsg, ok := any(message).(T)
			if !ok {
				fos.logger.Ctx(ctx).Sugar().Errorf("fanout sink: message type %T not assignable to %T", message, *new(T))
				continue
			}

			// The handler's context also ends when the sink stops (Close or the constructor
			// context) or the RunCtx context ends, so a context-aware handler is not stranded.
			jobCtx, release := LinkContext(message.Context(), ctx, fos.ctx)
			future := NewFuture[T](jobCtx, typedMsg)

			fos.wg.Add(1)
			if err := fos.consumePool.Invoke(future); err != nil {
				fos.wg.Done()
				future.CloseInner()
				release()
				fos.logger.Ctx(ctx).Warn("fanout sink: submit to pool failed", zap.Error(err))
				return
			}

			select {
			case <-future.Inner():
				release()
			case <-fos.closing:
				release()
				return
			case <-fos.ctx.Done():
				release()
				return
			case <-ctx.Done():
				release()
				return
			}

			// The pool goroutine writes future.err before close(ch) (SetError) or leaves it nil (CloseInner),
			// so this read happens after the write.
			if err := future.err; err != nil {
				fos.logger.Ctx(ctx).Error("fanout sink: consume failed", zap.Error(err))
			} else {
				fos.logger.Ctx(ctx).Debug("success processed.")
			}

			// errs := futures.Await()

			//if len(errs) == 0 {
			//	fos.logger.Ctx(ctx).Debug("success processed.")
			//} else {
			//	fos.logger.Ctx(ctx).Sugar().Errorf("failed processed with %d errors.", len(errs))
			//}
		}
	}
}

var _ Sink = (*FanOutSink[Message])(nil)
var _ Stoppable = (*FanOutSink[Message])(nil)
