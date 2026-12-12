package flow

// DoStream forwards every element of out to in, then closes in once out is closed, so end of
// stream reaches the next stage. If in is Stoppable and stops reading, DoStream gives up and
// closes in instead of blocking. in must have no other producer.
func DoStream(out Output, in Input) {
	go func() {
		defer close(in.In())
		forward(out, in, nil)
	}()
}
