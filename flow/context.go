package flow

import "context"

// LinkContext returns a context derived from parent (keeping its values and cancellation)
// that is also cancelled when any of stops is done, with that context's cause. Call release
// once the work using the context has finished: it unregisters the links and cancels the
// derived context.
func LinkContext(parent context.Context, stops ...context.Context) (ctx context.Context, release func()) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancelCause(parent)
	unlinks := make([]func() bool, 0, len(stops))
	for _, stop := range stops {
		if stop == nil {
			continue
		}
		stop := stop
		unlinks = append(unlinks, context.AfterFunc(stop, func() { cancel(context.Cause(stop)) }))
	}
	return ctx, func() {
		for _, unlink := range unlinks {
			unlink()
		}
		cancel(nil)
	}
}
