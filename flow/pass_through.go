package flow

import "time"

// PassThrough retransmits incoming elements downstream as they are.
//
// in  -- 1 -- 2 ---- 3 -- 4 ------ 5 --
//
// out -- 1 -- 2 ---- 3 -- 4 ------ 5 --
type PassThrough struct {
	in  chan any
	out chan any
	// stopped is closed when the downstream stops reading; the PassThrough then stops too.
	stopped <-chan struct{}
	stop    func()
}

// NewPassThrough returns a new PassThrough operator.
func NewPassThrough() *PassThrough {
	passThrough := &PassThrough{
		in:  make(chan any),
		out: make(chan any),
	}
	passThrough.stopped, passThrough.stop = newSignal()

	// start processing stream elements
	go passThrough.stream()

	return passThrough
}

// Via asynchronously streams data to the given Flow and returns it.
func (pt *PassThrough) Via(flow Flow) Flow {
	go pt.transmit(flow)
	return flow
}

// To streams data to the given Sink and blocks until the Sink has completed
// processing all data.
func (pt *PassThrough) To(sink Sink) {
	pt.transmit(sink)
	err := sink.AwaitCompletion(60 * time.Second)
	if err != nil {
		return
	}
}

// Out returns the output channel of the PassThrough operator.
func (pt *PassThrough) Out() <-chan any {
	return pt.out
}

// In returns the input channel of the PassThrough operator.
func (pt *PassThrough) In() chan<- any {
	return pt.in
}

// Stopped is closed once the PassThrough stops reading its input because its downstream
// stopped reading.
func (pt *PassThrough) Stopped() <-chan struct{} {
	return pt.stopped
}

func (pt *PassThrough) transmit(inlet Input) {
	defer close(inlet.In())
	if !forward(pt, inlet, nil) {
		pt.stop()
	}
}

func (pt *PassThrough) stream() {
	defer close(pt.out)
	for {
		select {
		case <-pt.stopped:
			return
		case element, ok := <-pt.in:
			if !ok {
				return
			}
			select {
			case pt.out <- element:
			case <-pt.stopped:
				return
			}
		}
	}
}

var _ Flow = (*PassThrough)(nil)
var _ Stoppable = (*PassThrough)(nil)
