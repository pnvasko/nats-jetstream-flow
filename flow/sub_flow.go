package flow

import "time"

type SubFlowDefinition struct {
	Input Input
	Flow  Flow
	Close func() error
}

func (sf *SubFlowDefinition) Out() <-chan any {
	return sf.Flow.Out()
}

func (sf *SubFlowDefinition) In() chan<- any {
	return sf.Input.In()
}

func (sf *SubFlowDefinition) To(sink Sink) {
	sf.transmit(sink)
	err := sink.AwaitCompletion(60 * time.Second)
	if err != nil {
		return
	}
}

func (sf *SubFlowDefinition) Via(next Flow) Flow {
	go sf.transmit(next)
	return next
}

// Stopped reports when the sub-flow's input stops reading, if Input is Stoppable; otherwise
// it returns nil, which never fires.
func (sf *SubFlowDefinition) Stopped() <-chan struct{} {
	return stoppedOf(sf.Input)
}

func (sf *SubFlowDefinition) transmit(inlet Input) {
	defer close(inlet.In())
	forward(sf, inlet, nil)
}
