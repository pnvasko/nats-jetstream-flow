package flow

// Split copies every element of outlet to two flows. A flow that stops reading is skipped
// from then on (see FanOut).
func Split[T any](outlet Outlet) (Flow, Flow) {
	flowOne := NewPassThrough()
	flowTwo := NewPassThrough()
	go broadcast(outlet, []Flow{flowOne, flowTwo})
	return flowOne, flowTwo
}

// SplitByPredicate sends elements matching predicate to the first flow and the rest to the
// second. Elements for a flow that has stopped reading are dropped; once both have stopped,
// SplitByPredicate stops reading outlet.
func SplitByPredicate[T any](outlet Outlet, predicate func(T) bool) [2]Flow {
	branches := [...]Flow{NewPassThrough(), NewPassThrough()}

	go func() {
		defer close(branches[0].In())
		defer close(branches[1].In())
		live := [2]bool{true, true}
		for element := range outlet.Out() {
			i := 1
			if predicate(element.(T)) {
				i = 0
			}
			if live[i] && !send(branches[i], element, nil) {
				live[i] = false
			}
			if !live[0] && !live[1] {
				return
			}
		}
	}()

	return branches
}
