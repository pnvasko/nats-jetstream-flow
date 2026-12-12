package flow

import (
	"context"
	"fmt"
	"time"
)

type ChanSource struct {
	in chan any
}

func (cs *ChanSource) Name() string {
	return "ChanSource"
}

func (cs *ChanSource) Run() error {
	return nil
}

func (cs *ChanSource) RunCtx(ctx context.Context) error {
	return nil
}

func (cs *ChanSource) Close(ctx context.Context) error {
	return nil
}

func NewChanSource(in chan any) *ChanSource {
	return &ChanSource{in}
}

func (cs *ChanSource) Via(operator Flow) Flow {
	DoStream(cs, operator)
	return operator
}

func (cs *ChanSource) Out() <-chan any {
	return cs.in
}

var _ Source = (*ChanSource)(nil)

// ChanSink exposes everything written to In() on Out().
//
// The upstream owns In(): it may close it to signal end of stream, and ChanSink never closes
// it. ChanSink owns Out() and closes it exactly once, when In() is closed and drained or
// when its context (or a RunCtx context) is done.
type ChanSink struct {
	ctx    context.Context
	cancel context.CancelFunc
	in     chan any
	out    chan any
	done   chan struct{}
}

func NewChanSink(ctx context.Context) *ChanSink {
	cs := &ChanSink{
		in:   make(chan any, 100),
		out:  make(chan any, 100),
		done: make(chan struct{}),
	}
	cs.ctx, cs.cancel = context.WithCancel(ctx)
	go cs.forward()
	return cs
}

func (cs *ChanSink) In() chan<- any {
	return cs.in
}

func (cs *ChanSink) Out() <-chan any {
	return cs.out
}

func (cs *ChanSink) Run() error {
	return nil
}

// RunCtx additionally stops the sink when ctx is done. It may be called more than once.
func (cs *ChanSink) RunCtx(ctx context.Context) error {
	context.AfterFunc(ctx, cs.cancel)
	return nil
}

// Close stops forwarding and closes Out().
func (cs *ChanSink) Close(ctx context.Context) error {
	cs.cancel()
	select {
	case <-cs.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// AwaitCompletion waits until the sink has stopped: In() was closed and every element was
// forwarded to Out(), or the sink was cancelled or closed. Empty buffers alone do not count,
// since an open sink can still receive more input.
func (cs *ChanSink) AwaitCompletion(timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-cs.done:
		return nil
	case <-timer.C:
		return fmt.Errorf("chan sink: timeout after %s waiting for completion", timeout)
	}
}

// Stopped is closed once the sink no longer reads In().
func (cs *ChanSink) Stopped() <-chan struct{} {
	return cs.done
}

func (cs *ChanSink) Name() string {
	return "ChanSink"
}

func (cs *ChanSink) forward() {
	defer close(cs.done)
	defer close(cs.out)
	for {
		select {
		case <-cs.ctx.Done():
			return
		case v, ok := <-cs.in:
			if !ok {
				return
			}
			select {
			case cs.out <- v:
			case <-cs.ctx.Done():
				return
			}
		}
	}
}

var _ Sink = (*ChanSink)(nil)
var _ Stoppable = (*ChanSink)(nil)
