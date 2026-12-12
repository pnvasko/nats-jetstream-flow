package flow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// stoppingInlet is a downstream stage that never reads its input and reports, via Stopped,
// that it has gone away once stop is called.
type stoppingInlet struct {
	in      chan any
	stopped chan struct{}
}

func newStoppingInlet() *stoppingInlet {
	return &stoppingInlet{in: make(chan any), stopped: make(chan struct{})}
}

func (s *stoppingInlet) In() chan<- any           { return s.in }
func (s *stoppingInlet) Out() <-chan any          { return nil }
func (s *stoppingInlet) Via(f Flow) Flow          { return f }
func (s *stoppingInlet) To(Sink)                  {}
func (s *stoppingInlet) Stopped() <-chan struct{} { return s.stopped }
func (s *stoppingInlet) stop()                    { close(s.stopped) }
func (s *stoppingInlet) requireAbandoned(t *testing.T) {
	requireClosed(t, s.in, "forwarder kept blocking on a stopped downstream")
}

// ASTRA-11: every forwarder blocked sending to a downstream that stops reading must give up
// and close the downstream's input rather than block forever.
func TestForwardersGiveUpOnStoppedDownstream(t *testing.T) {
	tracer := trace.NewNoopTracerProvider().Tracer("test.forward.stop")
	identity := func(s string) (string, error) { return s, nil }
	identityAny := func(v any) (any, error) { return v, nil }

	cases := map[string]func(ctx context.Context, t *testing.T, down *stoppingInlet){
		"DoStream": func(_ context.Context, _ *testing.T, down *stoppingInlet) {
			src := make(chan any, 1)
			src <- "a"
			DoStream(NewChanSource(src), down)
		},
		"PassThrough": func(_ context.Context, _ *testing.T, down *stoppingInlet) {
			pt := NewPassThrough()
			pt.Via(down)
			go func() { pt.In() <- "a" }()
		},
		"SubFlowDefinition": func(_ context.Context, _ *testing.T, down *stoppingInlet) {
			pt := NewPassThrough()
			sf := &SubFlowDefinition{Input: pt, Flow: pt}
			sf.Via(down)
			go func() { pt.In() <- "a" }()
		},
		"Map": func(ctx context.Context, t *testing.T, down *stoppingInlet) {
			m, err := NewMap(ctx, identity, 1, tracer, testLogger(t))
			require.NoError(t, err)
			require.NoError(t, m.Run())
			m.Via(down)
			m.In() <- "a"
		},
		"MapUnTyped": func(ctx context.Context, t *testing.T, down *stoppingInlet) {
			m, err := NewMapUnTyped(ctx, identityAny, 1, tracer, testLogger(t))
			require.NoError(t, err)
			require.NoError(t, m.Run())
			m.Via(down)
			m.In() <- "a"
		},
		"FanOutSlice": func(ctx context.Context, t *testing.T, down *stoppingInlet) {
			fo := NewFanOutSlice[any](ctx, toSlice, nil, testLogger(t))
			fo.Via(down)
			fo.In() <- "a"
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			down := newStoppingInlet()
			build(ctx, t, down)
			time.Sleep(100 * time.Millisecond) // let the forwarder block on the send
			down.stop()
			down.requireAbandoned(t)
		})
	}
}

// feed sends values into a new channel from a goroutine and returns it as an Outlet.
func feed(values ...any) Outlet {
	src := make(chan any)
	go func() {
		for _, v := range values {
			src <- v
		}
	}()
	return NewChanSource(src)
}

// receive waits for want to arrive on ch, ignoring other values.
func receive(t *testing.T, ch <-chan any, want any, msg string) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case v := <-ch:
			if v == want {
				return
			}
		case <-deadline:
			t.Fatal(msg)
		}
	}
}

// ASTRA-11: one stopped branch must not stall the other branches.
func TestFanOutSkipsStoppedBranch(t *testing.T) {
	down := newStoppingInlet()
	down.stop()
	branches := FanOut(feed(1, 2, 3), 2)
	branches[0].Via(down)
	receive(t, branches[1].Out(), 3, "FanOut stalled on a stopped branch")
}

func TestSplitSkipsStoppedBranch(t *testing.T) {
	down := newStoppingInlet()
	down.stop()
	one, two := Split[any](feed(1, 2, 3))
	one.Via(down)
	receive(t, two.Out(), 3, "Split stalled on a stopped branch")
}

func TestSplitByPredicateSkipsStoppedBranch(t *testing.T) {
	down := newStoppingInlet()
	down.stop()
	branches := SplitByPredicate[int](feed(1, 2, 3, 100), func(v int) bool { return v < 10 })
	branches[0].Via(down)
	receive(t, branches[1].Out(), 100, "SplitByPredicate stalled on a stopped branch")
}
