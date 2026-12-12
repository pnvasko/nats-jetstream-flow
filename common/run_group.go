package common

import (
	"context"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"os"
	"os/signal"
	"sync"
	"time"
)

type actor struct {
	name      string
	execute   func() error
	interrupt func(error)
}

type RunGroupOption func(*RunGroup) error

func WithSystemInterrupt(ok bool) RunGroupOption {
	return func(rg *RunGroup) error {
		rg.systemInterrupt = ok
		return nil
	}
}

func WithStopTimeout(td time.Duration) RunGroupOption {
	return func(rg *RunGroup) error {
		rg.stopTimeout = td
		return nil
	}
}

type RunGroup struct {
	ctx             context.Context
	cancel          context.CancelFunc
	mu              sync.Mutex
	actors          []actor
	systemInterrupt bool
	stopTimeout     time.Duration
	started         bool
}

const (
	defaultSystemInterrupt = true
	defaultStopTimeout     = 10 * time.Second
)

func NewRunGroup(opts ...RunGroupOption) (*RunGroup, error) {
	rg := &RunGroup{
		systemInterrupt: defaultSystemInterrupt,
		stopTimeout:     defaultStopTimeout,
	}

	for _, opt := range opts {
		if err := opt(rg); err != nil {
			return nil, err
		}
	}
	return rg, nil
}

func (g *RunGroup) Add(name string, execute func() error, interrupt func(error)) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.started {
		return fmt.Errorf("cannot add actor after Run has started")
	}
	g.actors = append(g.actors, actor{name, execute, interrupt})
	return nil
}

// Run starts every actor and blocks until the first one returns (or baseCtx is done, or a
// system signal arrives when enabled). It then calls every actor's interrupt and waits, up
// to stopTimeout, for every interrupt and every execute to return. Only one Run may be
// active at a time. If stopTimeout expires, Run returns an error wrapping
// context.DeadlineExceeded; the callbacks still running are left behind.
func (g *RunGroup) Run(baseCtx context.Context) error {
	g.mu.Lock()
	if g.started {
		g.mu.Unlock()
		return fmt.Errorf("RunGroup is already running")
	}
	g.started = true
	ctx, cancel := context.WithCancel(baseCtx)
	g.ctx, g.cancel = ctx, cancel
	actors := append([]actor(nil), g.actors...)
	g.mu.Unlock()

	defer func() {
		// Cancelling stops the signal goroutine; reset under the lock so Add/Run see it.
		cancel()
		g.mu.Lock()
		g.started = false
		g.mu.Unlock()
	}()

	if g.systemInterrupt {
		g.watchSignals(ctx, cancel)
	}

	if len(actors) == 0 {
		return nil
	}

	var err error
	executeErrors := make(chan error, len(actors))
	executeComplete := make(chan struct{}, len(actors))
	var executeWG sync.WaitGroup

	for _, a := range actors {
		executeWG.Add(1)
		go func(a actor) {
			defer executeWG.Done()
			if err := a.execute(); err != nil && !errors.Is(err, context.Canceled) {
				executeErrors <- err
			} else {
				executeComplete <- struct{}{}
			}
		}(a)
	}

	// Wait for the first actor to stop or context cancel.
	select {
	case err = <-executeErrors:
	case <-executeComplete:
	case <-ctx.Done():
		if baseErr := baseCtx.Err(); baseErr != nil {
			err = baseErr
		}
		// Otherwise ctx was cancelled by a system signal: a normal shutdown.
	}
	cancel()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), g.stopTimeout)
	defer stopCancel()

	var interruptWG sync.WaitGroup
	for _, a := range actors {
		interruptWG.Add(1)
		go func(a actor) {
			defer interruptWG.Done()
			a.interrupt(err)
		}(a)
	}

	// Join both the interrupt callbacks and the actors themselves.
	stopped := make(chan struct{})
	go func() {
		interruptWG.Wait()
		executeWG.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
		return err
	case <-stopCtx.Done():
		return errors.Join(err, fmt.Errorf("actors did not stop within %s: %w", g.stopTimeout, stopCtx.Err()))
	}
}

// watchSignals cancels the run on SIGINT/SIGQUIT/SIGTERM and stops listening when ctx is done.
func (g *RunGroup) watchSignals(ctx context.Context, cancel context.CancelFunc) {
	term := make(chan os.Signal, 1)
	signal.Notify(term, os.Interrupt, unix.SIGINT, unix.SIGQUIT, unix.SIGTERM)
	go func() {
		defer signal.Stop(term)
		select {
		case <-term:
			cancel()
		case <-ctx.Done():
		}
	}()
}
