package flow

// DoStream forwards every element of out to in, then closes in once out is closed, so end of
// stream reaches the next stage. in must have no other producer.
func DoStream(out Output, in Input) {
	go func() {
		defer close(in.In())
		for element := range out.Out() {
			in.In() <- element
		}
	}()
}
