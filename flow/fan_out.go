package flow

// FanOut copies every element of outlet to each of magnitude new flows. A flow that stops
// reading (see Stoppable) is skipped from then on; once all have stopped, FanOut stops
// reading outlet. Every flow's input is closed when FanOut ends.
func FanOut(outlet Outlet, magnitude int) []Flow {
	out := make([]Flow, magnitude)
	for i := 0; i < magnitude; i++ {
		out[i] = NewPassThrough()
	}
	go broadcast(outlet, out)
	return out
}

// broadcast sends every element of outlet to each live flow, then closes all their inputs.
func broadcast(outlet Outlet, flows []Flow) {
	defer func() {
		for _, flow := range flows {
			close(flow.In())
		}
	}()
	live := make([]bool, len(flows))
	remaining := len(flows)
	for i := range live {
		live[i] = true
	}
	for element := range outlet.Out() {
		for i, flow := range flows {
			if live[i] && !send(flow, element, nil) {
				live[i] = false
				remaining--
			}
		}
		if remaining == 0 {
			return
		}
	}
}
