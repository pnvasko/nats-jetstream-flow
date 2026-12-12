package flow

import (
	"context"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"go.uber.org/zap"
	"time"
)

type FanOutSlice[T any] struct {
	ctx       context.Context
	in        chan any
	out       chan any
	errorsCh  chan error
	convertFn func(any) ([]T, error)
	logger    common.Logger
}

func NewFanOutSlice[T any](ctx context.Context, convertFn func(any) ([]T, error), errorsCh chan error, logger common.Logger) *FanOutSlice[T] {
	passThrough := &FanOutSlice[T]{
		ctx:       ctx,
		in:        make(chan any),
		out:       make(chan any),
		errorsCh:  errorsCh,
		convertFn: convertFn,
		logger:    logger,
	}
	go passThrough.stream()
	return passThrough
}

func (pt *FanOutSlice[T]) Via(flow Flow) Flow {
	go pt.transmit(flow)
	return flow
}

func (pt *FanOutSlice[T]) To(sink Sink) {
	pt.transmit(sink)
	err := sink.AwaitCompletion(60 * time.Second)
	if err != nil {
		pt.logger.Ctx(pt.ctx).Error("sink completion timeout", zap.Error(err))
		pt.reportError(err)
		return
	}
}

// reportError delivers err to errorsCh without blocking shutdown: a nil channel is
// skipped, and an unread channel is abandoned once the context is cancelled.
func (pt *FanOutSlice[T]) reportError(err error) {
	if pt.errorsCh == nil {
		return
	}
	select {
	case pt.errorsCh <- err:
	case <-pt.ctx.Done():
	}
}

func (pt *FanOutSlice[T]) In() chan<- any {
	return pt.in
}

func (pt *FanOutSlice[T]) Out() <-chan any {
	return pt.out
}

func (pt *FanOutSlice[T]) transmit(inlet Input) {
	defer close(inlet.In())
	for element := range pt.Out() {
		data, err := pt.convertFn(element)
		if err != nil {
			pt.logger.Ctx(pt.ctx).Sugar().Errorf("convert data error: %v", err)
			pt.reportError(err)
			return
		}
		for _, elm := range data {
			select {
			case <-pt.ctx.Done():
				return
			case inlet.In() <- elm:
			}
		}
	}
}

// stream forwards in to out until in is closed or the context is cancelled, and
// closes out in either case so downstream readers always terminate.
func (pt *FanOutSlice[T]) stream() {
	defer close(pt.out)
	for {
		select {
		case <-pt.ctx.Done():
			return
		case element, ok := <-pt.in:
			if !ok {
				return
			}
			select {
			case <-pt.ctx.Done():
				return
			case pt.out <- element:
			}
		}
	}
}

var _ Flow = (*FanOutSlice[any])(nil)
