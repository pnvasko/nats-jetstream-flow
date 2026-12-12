package nats_jetstream_flow

import (
	"context"
	"errors"
	"fmt"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/panjf2000/ants/v2"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"github.com/pnvasko/nats-jetstream-flow/flow"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultProducerSinkPublishAsyncWait = 10 * time.Millisecond
)

type SinkConsumeFunction[T any] func(context.Context, *flow.Future[T]) error
type SinkCompleteFunction[T any] func(context.Context, *flow.Messages) error

type StreamSinkConfig struct {
	*StreamConfig
	sendPoolSize        int
	sendPoolSizePerPool int
}

type StreamSinkConfigOption func(*StreamSinkConfig) error

func WithPoolSizeStreamSink(n int) StreamSinkConfigOption {
	return func(cfg *StreamSinkConfig) error {
		cfg.sendPoolSize = n
		return nil
	}
}

func WithPoolSizePerPoolStreamSink(n int) StreamSinkConfigOption {
	return func(cfg *StreamSinkConfig) error {
		cfg.sendPoolSizePerPool = n
		return nil
	}
}

func NewStreamSinkConfig(config StreamConfiguration, opts ...StreamSinkConfigOption) (*StreamSinkConfig, error) {
	streamConfig, ok := config.(*StreamConfig)
	if !ok {
		return nil, fmt.Errorf("stream sink configuration must be of type StreamConfig")
	}
	ssc := &StreamSinkConfig{
		StreamConfig:        streamConfig,
		sendPoolSize:        flow.DefaultPoolSize,
		sendPoolSizePerPool: flow.DefaultPoolSizePerPool,
	}

	for _, opt := range opts {
		if err := opt(ssc); err != nil {
			return nil, err
		}
	}

	return ssc, nil
}

func (sc *StreamSinkConfig) StreamName() string {
	return sc.StreamConfig.StreamName()
}

func (sc *StreamSinkConfig) Subjects() []string {
	return sc.StreamConfig.Subjects()
}

type StreamSinkProducer[T flow.Message] struct {
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	started   atomic.Bool

	config *StreamSinkConfig
	stream jetstream.Stream

	in   chan any
	done chan struct{}

	name                string
	spanName            string
	sendPoolSize        int
	sendPoolSizePerPool int

	consumePool  *ants.MultiPoolWithFunc
	completePool *ants.MultiPoolWithFunc

	consumeHandler  SinkConsumeFunction[T]
	completeHandler SinkCompleteFunction[T]
	tracer          trace.Tracer
	logger          common.Logger
}

func NewStreamSinkProducer[T flow.Message](ctx context.Context,
	spanName string,
	js jetstream.JetStream,
	consumeHandler SinkConsumeFunction[T],
	completeHandler SinkCompleteFunction[T],
	config *StreamSinkConfig,
	tracer trace.Tracer,
	logger common.Logger,
) (*StreamSinkProducer[T], error) {
	var err error
	ss := &StreamSinkProducer[T]{
		spanName:            spanName,
		config:              config,
		in:                  make(chan any),
		done:                make(chan struct{}),
		sendPoolSize:        config.sendPoolSize,
		sendPoolSizePerPool: config.sendPoolSizePerPool,
		consumeHandler:      consumeHandler,
		completeHandler:     completeHandler,
		tracer:              tracer,
		logger:              logger,
	}
	ss.ctx, ss.cancel = context.WithCancel(ctx)

	if ss.config.StreamInstance() == nil {
		ss.stream, err = CreateOrUpdateStream(ss.ctx, js, ss.config.StreamConfig)
		if err != nil {
			return nil, err
		}
	} else {
		ss.stream = ss.config.StreamInstance()
	}
	ss.name = fmt.Sprintf("%s sink on stream: [%s]", ss.spanName, ss.config.StreamName())

	ss.consumePool, err = ants.NewMultiPoolWithFunc(ss.sendPoolSize, ss.sendPoolSizePerPool, func(im interface{}) {
		// fmt.Println("todo.stream_sink.NewStreamProducerSink: ", im)
		defer ss.wg.Done()
		future, ok := im.(*flow.Future[T])
		if !ok {
			ss.logger.Ctx(ss.ctx).Error("stream sink consume input not *Future type")
			return
		}
		defer future.CloseInner()

		msgSpanCtx, msgSpan := ss.tracer.Start(future.Context(), fmt.Sprintf("%s.message.consume", ss.spanName))

		defer func() {
			if x := recover(); x != nil {
				future.SetError(fmt.Errorf("consume future with error: %v", x))
				ss.logger.Ctx(ss.ctx).Error("consume future error", zap.Error(fmt.Errorf("%v", x)))
			}
			msgSpan.End()
		}()

		// if err := ss.consumeHandler(msgSpanCtx, js, future, ss.tracer, ss.logger); err != nil {
		if err := ss.consumeHandler(msgSpanCtx, future); err != nil {
			future.SetError(err)
			msgSpan.SetStatus(codes.Error, err.Error())
			return
		}
	}, ants.RoundRobin)
	if err != nil {
		ss.cancel()
		return nil, fmt.Errorf("stream sink %q: create consume pool: %w", ss.name, err)
	}

	ss.completePool, err = ants.NewMultiPoolWithFunc(ss.sendPoolSize, ss.sendPoolSizePerPool, func(im interface{}) {
		defer ss.wg.Done()
		task, ok := im.(*completionTask)
		if !ok {
			ss.logger.Ctx(ss.ctx).Sugar().Errorf("stream sink complete input not *completionTask type [%T]", im)
			return
		}
		defer task.release()
		messages := task.messages
		msgCompleteSpanCtx, msgCompleteSpan := ss.tracer.Start(task.ctx, fmt.Sprintf("%s.message.complete", ss.spanName))

		// The input is settled only once the completion handler has finished: acked if it
		// succeeded, nacked (so it is redelivered) if it returned an error or panicked.
		var completeErr error
		defer func() {
			if x := recover(); x != nil {
				completeErr = fmt.Errorf("complete handler panic: %v", x)
			}
			if completeErr != nil {
				msgCompleteSpan.SetStatus(codes.Error, completeErr.Error())
				ss.logger.Ctx(ss.ctx).Error("stream sink completion failed; nacking input", zap.Error(completeErr), zap.String("sink", ss.name))
			}
			ss.settle(messages.OriginalMessage, completeErr)
			msgCompleteSpan.End()
		}()

		completeErr = ss.completeHandler(msgCompleteSpanCtx, messages)
	}, ants.RoundRobin)
	if err != nil {
		_ = ss.consumePool.ReleaseTimeout(time.Second)
		ss.cancel()
		return nil, fmt.Errorf("stream sink %q: create complete pool: %w", ss.name, err)
	}

	return ss, nil
}

// Stopped is closed once the processing loop has exited and no longer reads In().
func (ss *StreamSinkProducer[T]) Stopped() <-chan struct{} {
	return ss.done
}

func (ss *StreamSinkProducer[T]) Name() string {
	return ss.name
}

func (ss *StreamSinkProducer[T]) Run() error {
	return ss.RunCtx(ss.ctx)
}

func (ss *StreamSinkProducer[T]) RunCtx(ctx context.Context) error {
	if !ss.started.CompareAndSwap(false, true) {
		return fmt.Errorf("stream sink %q is already running", ss.name)
	}
	go ss.process(ctx)
	return nil
}

func (ss *StreamSinkProducer[T]) In() chan<- any {
	return ss.in
}

// AwaitCompletion waits until the input has ended (the processing loop has exited) and every
// consume and completion task it submitted has finished, so every input has been settled.
func (ss *StreamSinkProducer[T]) AwaitCompletion(timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-ss.done:
	case <-timer.C:
		return fmt.Errorf("stream sink %q: timeout after %s waiting for input to end", ss.name, timeout)
	}

	// The loop has exited, so nothing calls wg.Add any more and waiting on wg is safe.
	tasksDone := make(chan struct{})
	go func() {
		ss.wg.Wait()
		close(tasksDone)
	}()
	select {
	case <-tasksDone:
		return nil
	case <-timer.C:
		return fmt.Errorf("stream sink %q: timeout after %s waiting for submitted tasks", ss.name, timeout)
	}
}

// Close stops the sink from taking new input, then waits until the processing loop has
// exited and every submitted consume/complete task has finished, or until ctx is done.
func (ss *StreamSinkProducer[T]) Close(ctx context.Context) error {
	ss.closeOnce.Do(func() { ss.cancel() })

	// Wait for the processing loop first: once it has exited nothing calls wg.Add,
	// so waiting on wg afterwards is safe.
	if ss.started.Load() {
		select {
		case <-ss.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	waitChan := make(chan struct{})
	go func() {
		ss.wg.Wait()
		close(waitChan)
	}()

	select {
	case <-waitChan:
	case <-ctx.Done():
		return ctx.Err()
	}

	// No more work can be submitted: release this sink's own pools. Every task has returned
	// by now; a slow release only means ants' idle worker goroutines are still winding down,
	// so log it rather than fail Close.
	timeout := 2 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = max(time.Until(deadline), time.Millisecond)
	}
	if err := errors.Join(
		ignorePoolClosed(ss.consumePool.ReleaseTimeout(timeout)),
		ignorePoolClosed(ss.completePool.ReleaseTimeout(timeout)),
	); err != nil {
		ss.logger.Ctx(ss.ctx).Warn("stream sink: pool release did not finish in time", zap.Error(err), zap.String("sink", ss.name))
	}
	return nil
}

// submitCompletion hands msgs to the completion pool. If it cannot be submitted, the input
// is nacked so it is redelivered, and false is returned.
func (ss *StreamSinkProducer[T]) submitCompletion(ctx context.Context, msgs *flow.Messages) bool {
	// Like the consume handlers, the completion handler runs in the input message's context
	// (so its span joins the message's trace) and is cancelled when the sink stops or the
	// RunCtx context ends; it then fails and the input is nacked for redelivery.
	var parent context.Context
	if msgs.OriginalMessage != nil {
		parent = msgs.OriginalMessage.Context()
	}
	taskCtx, release := flow.LinkContext(parent, ctx, ss.ctx)
	task := &completionTask{ctx: taskCtx, release: release, messages: msgs}

	ss.wg.Add(1)
	if err := ss.completePool.Invoke(task); err != nil {
		release()
		ss.wg.Done()
		ss.logger.Ctx(ctx).Warn("stream sink failed to submit completion; nacking input", zap.Error(err), zap.String("sink", ss.name))
		ss.settle(msgs.OriginalMessage, err)
		return false
	}
	return true
}

// completionTask is one completion handler call: the processed messages and the context
// the handler runs in, released once it returns.
type completionTask struct {
	ctx      context.Context
	release  func()
	messages *flow.Messages
}

// settle acks the input message after a successful completion, or nacks it otherwise.
func (ss *StreamSinkProducer[T]) settle(msg flow.Message, err error) {
	if msg == nil {
		return
	}
	if err == nil {
		if !msg.Ack() {
			ss.logger.Ctx(ss.ctx).Error("failed to Ack message: it was already nacked", zap.String("sink", ss.name))
		}
		return
	}
	if !msg.Nack() {
		ss.logger.Ctx(ss.ctx).Error("failed to Nack message: it was already acked", zap.String("sink", ss.name))
	}
}

// rejectMistyped nacks an input that holds a message of a type this sink does not handle,
// so it is settled instead of being left to time out; the sink keeps processing.
func (ss *StreamSinkProducer[T]) rejectMistyped(ctx context.Context, input flow.Message, got any) {
	ss.logger.Ctx(ctx).Error("stream sink received a message of the wrong type; nacking input",
		zap.String("sink", ss.name), zap.Stringer("want", reflect.TypeOf((*T)(nil)).Elem()), zap.String("got", fmt.Sprintf("%T", got)))
	if input != nil && !input.Nack() {
		ss.logger.Ctx(ctx).Error("failed to Nack message: it was already acked", zap.String("sink", ss.name))
	}
}

// ignorePoolClosed treats releasing an already-released pool as success, so Close is idempotent.
func ignorePoolClosed(err error) error {
	if errors.Is(err, ants.ErrPoolClosed) {
		return nil
	}
	return err
}

func (ss *StreamSinkProducer[T]) Complete() error {
	<-ss.ctx.Done()
	return ss.ctx.Err()
}

func (ss *StreamSinkProducer[T]) process(ctx context.Context) {
	defer close(ss.done)

LOOP:
	for {
		select {
		case <-ctx.Done():
			return
		case <-ss.ctx.Done():
			return
		case msg, ok := <-ss.in:
			if !ok {
				ss.logger.Ctx(ctx).Warn("stream sink received message from a context cancelled")
				return
			}

			var err error
			switch message := msg.(type) {
			case flow.Message:
				var futures flow.Futures[T]
				msgs := flow.NewMessages(message)
				msgs.Messages = append(msgs.Messages, message)
				mm, ok := msgs.Messages[0].(T)
				if !ok {
					// This input can never be processed here; reject it and keep serving the rest.
					ss.rejectMistyped(ctx, message, message)
					continue LOOP
				}
				// The handler's context also ends when the sink stops or the RunCtx context
				// ends; Await then returns, and the input is nacked for redelivery.
				jobCtx, release := flow.LinkContext(mm.Context(), ctx, ss.ctx)
				future := flow.NewFuture[T](jobCtx, mm)
				futures = append(futures, future)
				ss.wg.Add(1)
				if err := ss.consumePool.Invoke(future); err != nil {
					ss.wg.Done()
					ss.logger.Ctx(ctx).Warn("stream sink failed to invoke processing function for input message", zap.Error(err))
					future.CloseInner()
					release()
					return
				}
				errs := futures.Await()
				release()
				if len(errs) == 0 {
					// Acked by the completion worker once the completion handler succeeds.
					if !ss.submitCompletion(ctx, msgs.Copy()) {
						return
					}
				} else {
					ss.logger.Ctx(ctx).Sugar().Errorf("stream sink total errors [%d] : ", len(errs))
					for _, err := range errs {
						ss.logger.Ctx(ctx).Error("stream sink error: ", zap.Error(err))
					}
					if ok := message.Nack(); !ok {
						ss.logger.Ctx(ctx).Sugar().Errorf("failed to Nack message")
					}
				}
			case *flow.Messages:
				var futures flow.Futures[T]
				var releases []func()
				releaseAll := func() {
					for _, release := range releases {
						release()
					}
				}
				// Check every part before starting any handler, so a mistyped part rejects the
				// whole input without leaving earlier parts running.
				parts := make([]T, 0, len(message.Messages))
				for _, m := range message.Messages {
					mm, ok := m.(T)
					if !ok {
						ss.rejectMistyped(ctx, message.OriginalMessage, m)
						continue LOOP
					}
					parts = append(parts, mm)
				}
				for _, mm := range parts {
					// See the single-message path: stopping the sink cancels the handler.
					jobCtx, release := flow.LinkContext(mm.Context(), ctx, ss.ctx)
					releases = append(releases, release)
					future := flow.NewFuture[T](jobCtx, mm)
					futures = append(futures, future)
					ss.wg.Add(1)
					if err := ss.consumePool.Invoke(future); err != nil {
						ss.wg.Done()
						ss.logger.Ctx(ctx).Warn("stream sink failed to invoke processing function for input messages", zap.Error(err))
						future.CloseInner()
						releaseAll()
						return
					}
				}
				errs := futures.Await()
				releaseAll()
				// todo. select func for Ack or Nack by error
				if len(errs) == 0 {
					// Acked by the completion worker once the completion handler succeeds.
					if !ss.submitCompletion(ctx, message.Copy()) {
						return
					}
				} else {
					ss.logger.Ctx(ctx).Sugar().Errorf("stream sink messages total errors [%d] : ", len(errs))
					for _, err := range errs {
						ss.logger.Ctx(ctx).Error("stream sink messages error: ", zap.Error(err))
					}
					if ok := message.OriginalMessage.Nack(); !ok {
						ss.logger.Ctx(ctx).Sugar().Errorf("failed to Nack message")
					}
				}
			default:
				ss.logger.Ctx(ctx).Sugar().Errorf("todo.StreamProducerSink.process unsupported message type %T. Support only [*flow.Messages]", message)
			}

			if err != nil {
				ss.logger.Ctx(ctx).Error("error processing message", zap.Error(err))
			}
		}
	}
}

var _ flow.Sink = (*StreamSinkProducer[flow.Message])(nil)
var _ flow.Stoppable = (*StreamSinkProducer[flow.Message])(nil)
