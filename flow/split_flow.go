package flow

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/panjf2000/ants/v2"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"go.uber.org/zap"
)

const (
	DefaultPredicateHandlerKey = "default"
	DefaultTimeout             = 5 * time.Second
	DefaultChanBufferSize      = 100
	DefaultSinkAwaitTimeout    = 60 * time.Second
)

// MatchMode controls how predicates are evaluated against an element.
type MatchMode int

const (
	// MatchAll dispatches the element to every handler whose predicate returns true.
	MatchAll MatchMode = iota
	// MatchFirst dispatches the element to the first handler (in map iteration order)
	// whose predicate returns true, then stops.
	MatchFirst
)

type splitFlowTask struct {
	Handler *SplitFlowPredicateHandler
	Data    any
}

type SplitFlowHandlers map[string]*SplitFlowPredicateHandler

// SplitFlowPredicateHandler routes the elements matching Predicate into Flow.
type SplitFlowPredicateHandler struct {
	Predicate func(any) bool
	Flow      *SubFlowDefinition
}

// Option configures a SplitByPredicateFlow.
type Option func(*SplitByPredicateFlow)

// WithTimeout bounds how long dispatching one element may wait for a sub-flow to accept it.
func WithTimeout(d time.Duration) Option {
	return func(sf *SplitByPredicateFlow) { sf.timeout = d }
}

func WithMatchMode(m MatchMode) Option {
	return func(sf *SplitByPredicateFlow) { sf.matchMode = m }
}

func WithSinkAwaitTimeout(d time.Duration) Option {
	return func(sf *SplitByPredicateFlow) { sf.sinkAwaitTimeout = d }
}

// SplitByPredicateFlow routes each input element to the sub-flows whose predicate matches
// and merges everything the sub-flows emit onto Out(). A sub-flow may emit any number of
// outputs per input, including none; outputs are not paired with inputs.
//
// The flow owns its sub-flows' inputs. When its own input is closed (or its context ends,
// or its downstream stops reading) it waits for in-flight dispatches, closes each sub-flow's
// input once, drains each sub-flow's output until it closes, calls each sub-flow's Close,
// and only then closes Out(). A sub-flow must close its output once its input is closed.
type SplitByPredicateFlow struct {
	ctx              context.Context
	in               chan any
	out              chan any
	handlers         SplitFlowHandlers
	pool             *ants.MultiPoolWithFunc
	timeout          time.Duration
	sinkAwaitTimeout time.Duration
	matchMode        MatchMode
	logger           common.Logger

	wg       sync.WaitGroup // tracks in-flight worker tasks
	closeOut sync.Once

	subFlows   []*SubFlowDefinition // distinct sub-flows of all handlers
	collectors sync.WaitGroup       // one collect goroutine per sub-flow

	// stopped is closed when stream exits; abandoned is closed when transmit gives up
	// because the downstream stopped reading, which stops stream and the workers.
	stopped       <-chan struct{}
	markStopped   func()
	abandoned     <-chan struct{}
	markAbandoned func()
}

func NewSplitByPredicateFlow(
	ctx context.Context,
	handlers SplitFlowHandlers,
	logger common.Logger,
	opts ...Option,
) (*SplitByPredicateFlow, error) {
	subFlows, err := distinctSubFlows(handlers)
	if err != nil {
		return nil, err
	}
	sf := &SplitByPredicateFlow{
		ctx:              ctx,
		in:               make(chan any, DefaultChanBufferSize),
		out:              make(chan any, DefaultChanBufferSize),
		handlers:         handlers,
		logger:           logger,
		timeout:          DefaultTimeout,
		sinkAwaitTimeout: DefaultSinkAwaitTimeout,
		matchMode:        MatchAll,
		subFlows:         subFlows,
	}
	for _, opt := range opts {
		opt(sf)
	}
	sf.stopped, sf.markStopped = newSignal()
	sf.abandoned, sf.markAbandoned = newSignal()

	pool, err := ants.NewMultiPoolWithFunc(
		DefaultPoolSize,
		DefaultPoolSizePerPool,
		sf.worker,
		ants.RoundRobin,
	)
	if err != nil {
		return nil, err
	}
	sf.pool = pool

	sf.collectors.Add(len(sf.subFlows))
	for _, sub := range sf.subFlows {
		go sf.collect(sub)
	}
	go sf.stream()
	return sf, nil
}

// distinctSubFlows validates the handlers and returns their sub-flows, each once even if
// several handlers share it.
func distinctSubFlows(handlers SplitFlowHandlers) ([]*SubFlowDefinition, error) {
	seen := make(map[*SubFlowDefinition]bool)
	var subFlows []*SubFlowDefinition
	for key, handler := range handlers {
		if handler == nil || handler.Flow == nil || handler.Flow.Input == nil || handler.Flow.Flow == nil {
			return nil, fmt.Errorf("split flow handler %q: sub-flow with Input and Flow is required", key)
		}
		if handler.Predicate == nil && key != DefaultPredicateHandlerKey {
			return nil, fmt.Errorf("split flow handler %q: predicate is required", key)
		}
		if !seen[handler.Flow] {
			seen[handler.Flow] = true
			subFlows = append(subFlows, handler.Flow)
		}
	}
	return subFlows, nil
}

// collect forwards everything sub emits to Out() until sub's output closes or the flow is
// cancelled or abandoned.
func (sf *SplitByPredicateFlow) collect(sub *SubFlowDefinition) {
	defer sf.collectors.Done()
	for {
		select {
		case <-sf.ctx.Done():
			return
		case <-sf.abandoned:
			return
		case v, ok := <-sub.Out():
			if !ok {
				return
			}
			select {
			case sf.out <- v:
			case <-sf.ctx.Done():
				return
			case <-sf.abandoned:
				return
			}
		}
	}
}

// worker hands one element to a sub-flow's input. Outputs are picked up by collect, so a
// sub-flow may emit any number of them. The send gives up when the sub-flow stops reading,
// the flow is cancelled or abandoned, or the dispatch timeout expires.
func (sf *SplitByPredicateFlow) worker(im interface{}) {
	defer sf.wg.Done()

	task, ok := im.(*splitFlowTask)
	if !ok {
		sf.logger.Ctx(sf.ctx).Error("failed to cast pool argument to *splitFlowTask",
			zap.String("got_type", fmt.Sprintf("%T", im)))
		return
	}

	timer := time.NewTimer(sf.timeout)
	defer timer.Stop()
	input := task.Handler.Flow.Input
	select {
	case input.In() <- task.Data:
	case <-stoppedOf(input):
		sf.logger.Ctx(sf.ctx).Warn("sub-flow stopped; element dropped", zap.Any("element", task.Data))
	case <-sf.ctx.Done():
	case <-sf.abandoned:
	case <-timer.C:
		sf.logger.Ctx(sf.ctx).Error("timeout sending to sub-flow input", zap.Any("element", task.Data))
	}
}

func (sf *SplitByPredicateFlow) Out() <-chan any { return sf.out }
func (sf *SplitByPredicateFlow) In() chan<- any  { return sf.in }

func (sf *SplitByPredicateFlow) Via(next Flow) Flow {
	go sf.transmit(next)
	return next
}

func (sf *SplitByPredicateFlow) To(sink Sink) {
	sf.transmit(sink)
	if err := sink.AwaitCompletion(sf.sinkAwaitTimeout); err != nil {
		sf.logger.Ctx(sf.ctx).Error("sink await error", zap.Error(err))
	}
}

// transmit forwards everything from sf.out into target.In() and closes
// target.In() exactly once when the source drains. The caller of Via/To owns
// the target; if multiple producers fan into the same target, that needs to
// be coordinated at a higher level — we do NOT silently swallow double-close.
func (sf *SplitByPredicateFlow) transmit(target Input) {
	defer close(target.In())
	if !forward(sf, target, sf.ctx.Done()) {
		sf.markAbandoned()
	}
}

// Stopped is closed once the flow no longer reads In(): its context was cancelled, its
// input was closed, or its downstream stopped reading.
func (sf *SplitByPredicateFlow) Stopped() <-chan struct{} {
	return sf.stopped
}

func (sf *SplitByPredicateFlow) stream() {
	defer func() {
		sf.markStopped()
		// No dispatch may still be sending into a sub-flow input when it is closed.
		sf.wg.Wait()
		for _, sub := range sf.subFlows {
			close(sub.Input.In())
		}
		// Let every sub-flow finish and drain its outputs, then release it. Only after
		// the collectors are done can out be closed without a send on a closed channel.
		sf.collectors.Wait()
		for _, sub := range sf.subFlows {
			if sub.Close == nil {
				continue
			}
			if err := sub.Close(); err != nil {
				sf.logger.Ctx(sf.ctx).Warn("sub-flow close", zap.Error(err))
			}
		}
		sf.closeOut.Do(func() { close(sf.out) })
		// No task can be submitted any more: release this flow's own pool.
		if err := sf.pool.ReleaseTimeout(2 * time.Second); err != nil {
			sf.logger.Ctx(sf.ctx).Warn("split flow pool release", zap.Error(err))
		}
	}()

	for {
		select {
		case <-sf.ctx.Done():
			return
		case <-sf.abandoned:
			return
		case element, ok := <-sf.in:
			if !ok {
				return
			}
			sf.dispatch(element)
		}
	}
}

func (sf *SplitByPredicateFlow) dispatch(element any) {
	dispatched := false
	for key, handler := range sf.handlers {
		if key == DefaultPredicateHandlerKey {
			continue
		}
		if !handler.Predicate(element) {
			continue
		}
		sf.invoke(handler, element)
		dispatched = true
		if sf.matchMode == MatchFirst {
			return
		}
	}
	if !dispatched {
		if defaultHandler, ok := sf.handlers[DefaultPredicateHandlerKey]; ok {
			sf.invoke(defaultHandler, element)
		}
	}
}

func (sf *SplitByPredicateFlow) invoke(handler *SplitFlowPredicateHandler, element any) {
	sf.wg.Add(1)
	task := &splitFlowTask{Handler: handler, Data: element}
	if err := sf.pool.Invoke(task); err != nil {
		// Pool rejected the task — undo the WaitGroup increment so Wait() can return.
		sf.wg.Done()
		sf.logger.Ctx(sf.ctx).Error("failed to invoke split handler",
			zap.String("handler_predicate_match", "true"),
			zap.Error(err))
		// If the pool is closed, propagate by cancelling? Up to the embedder.
		if errors.Is(err, ants.ErrPoolClosed) {
			return
		}
	}
}
