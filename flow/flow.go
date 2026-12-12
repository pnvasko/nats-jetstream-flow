package flow

import (
	"context"
	"sync"
	"time"
)

type Input interface {
	In() chan<- any
}

type Output interface {
	Out() <-chan any
}

type Flow interface {
	Input
	Output
	Via(Flow) Flow
	To(Sink)
}

type Outlet interface {
	Out() <-chan any
}

type Source interface {
	Output
	Name() string
	Via(Flow) Flow
	Run() error
	RunCtx(context.Context) error
	Close(context.Context) error
}

type Sink interface {
	Input
	Name() string
	Run() error
	RunCtx(context.Context) error
	AwaitCompletion(time.Duration) error
}

// Stoppable is implemented by stages that can stop consuming their input before it is
// closed: their context was cancelled, they were closed, or their own downstream went away.
// Stopped is closed at that point and stays closed. Forwarders feeding a Stoppable stage
// watch it, so they give up instead of blocking forever on a stage that no longer reads.
type Stoppable interface {
	Stopped() <-chan struct{}
}

// stoppedOf returns in's Stopped channel, or nil (never ready) if in is not Stoppable.
func stoppedOf(in Input) <-chan struct{} {
	if s, ok := in.(Stoppable); ok {
		return s.Stopped()
	}
	return nil
}

// send delivers v to in. It returns false without delivering if in has stopped or stop
// is closed. A nil stop never fires.
func send(in Input, v any, stop <-chan struct{}) bool {
	select {
	case in.In() <- v:
		return true
	case <-stoppedOf(in):
		return false
	case <-stop:
		return false
	}
}

// forward sends every element of out to in. It returns true once out is closed, and false
// as soon as in has stopped or stop is closed (also while waiting for the next element).
// It does not close in.
func forward(out Outlet, in Input, stop <-chan struct{}) bool {
	stopped := stoppedOf(in)
	for {
		select {
		case v, ok := <-out.Out():
			if !ok {
				return true
			}
			if !send(in, v, stop) {
				return false
			}
		case <-stopped:
			return false
		case <-stop:
			return false
		}
	}
}

// newSignal returns a channel and a func that closes it; the func is safe to call repeatedly.
func newSignal() (<-chan struct{}, func()) {
	ch := make(chan struct{})
	var once sync.Once
	return ch, func() { once.Do(func() { close(ch) }) }
}
