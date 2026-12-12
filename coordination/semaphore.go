package coordination

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"github.com/rs/xid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var (
	// ErrInvalidCapacity is returned by NewSemaphore for a capacity below 1.
	ErrInvalidCapacity = errors.New("semaphore capacity must be at least 1")
	// ErrNoPermitAvailable is returned by TryAcquire when no permit is free, or when free
	// permits are promised to instances already waiting in Acquire.
	ErrNoPermitAvailable = errors.New("no semaphore permit available")
	// ErrPermitLost is returned by Release when the permit's lease had already run out, so
	// another instance may have been given the permit meanwhile.
	ErrPermitLost = errors.New("semaphore permit lost")
	// ErrCapacityMismatch is returned when the semaphore is in use with a different capacity.
	ErrCapacityMismatch = errors.New("semaphore is in use with a different capacity")
	// ErrSemaphoreClosed is returned by calls made after Close, and by Acquire calls that
	// Close interrupts.
	ErrSemaphoreClosed = errors.New("semaphore is closed")
)

// semaphoreState is the JSON value of a semaphore's key. Every entry carries a lease that
// its instance renews; whoever writes next drops entries whose lease has run out, so a
// crashed holder frees its permit and a crashed waiter leaves the queue.
type semaphoreState struct {
	Capacity int              `json:"capacity"`
	Holders  []semaphoreEntry `json:"holders"`
	Queue    []semaphoreEntry `json:"queue"`
}

type semaphoreEntry struct {
	ID string `json:"id"`
	// Expires is the end of the lease, in Unix nanoseconds.
	Expires int64 `json:"expires"`
}

// semaphoreView is the semaphore's key as last read: its state and the revision to
// compare-and-set against. exists is false for a missing or deleted key, which is written
// with Create.
type semaphoreView struct {
	state    semaphoreState
	revision uint64
	exists   bool
}

// prune drops the entries whose lease ended before now.
func (st *semaphoreState) prune(now int64) {
	keep := func(entries []semaphoreEntry) []semaphoreEntry {
		out := entries[:0]
		for _, e := range entries {
			if e.Expires >= now {
				out = append(out, e)
			}
		}
		return out
	}
	st.Holders = keep(st.Holders)
	st.Queue = keep(st.Queue)
}

func (st semaphoreState) clone() semaphoreState {
	st.Holders = append([]semaphoreEntry(nil), st.Holders...)
	st.Queue = append([]semaphoreEntry(nil), st.Queue...)
	return st
}

func entryIndex(entries []semaphoreEntry, id string) int {
	for i, e := range entries {
		if e.ID == id {
			return i
		}
	}
	return -1
}

func removeEntry(entries []semaphoreEntry, id string) ([]semaphoreEntry, bool) {
	i := entryIndex(entries, id)
	if i < 0 {
		return entries, false
	}
	return append(entries[:i], entries[i+1:]...), true
}

// Semaphore is a distributed FIFO counting semaphore over one JetStream KV key: at most
// capacity permits are held at once across every instance using the key, and instances
// waiting in Acquire get permits in the order they started waiting.
//
// Permits and places in the queue are leases (WithLeaseTTL, default 15s). Each instance
// renews its own every third of the lease in the background, so the permits of an
// instance that crashes or is partitioned away are freed once their lease runs out.
// Permit.Lost reports when that happens to a permit this instance holds.
//
// Leases are compared with each instance's own clock, so clock skew between instances
// shortens or lengthens leases by about the skew.
type Semaphore struct {
	*baseKvStore
	key      string
	capacity int
	leaseTTL time.Duration

	ctx         context.Context
	cancel      context.CancelFunc
	closed      atomic.Bool
	renewalDone chan struct{}

	js jetstream.JetStream
	kv jetstream.KeyValue

	mu      sync.Mutex // protects permits, waiting and each Permit's lease fields
	permits map[string]*Permit
	waiting map[string]struct{}

	tracer trace.Tracer
	logger common.Logger
}

func (s *Semaphore) setLeaseTTL(ttl time.Duration) { s.leaseTTL = ttl }

// NewSemaphore creates a semaphore with capacity permits on key in the bucket
// "semaphore_<scope>" (see WithScope, WithBucketPrefix, WithBucketName), creating the bucket
// if needed. Every instance using the same key must use the same capacity; while the
// semaphore is in use, a different one gets ErrCapacityMismatch. The bucket has no TTL, as
// leases expire instead; an existing bucket with a TTL shorter than the lease is rejected.
// Contended updates are retried WithMaxRetryAttempts times, WithRetryWait apart.
func NewSemaphore(ctx context.Context, js jetstream.JetStream, key string, capacity int, tracer trace.Tracer, logger common.Logger, opts ...StoreOption[*Semaphore]) (*Semaphore, error) {
	if capacity < 1 {
		return nil, fmt.Errorf("%w, got %d", ErrInvalidCapacity, capacity)
	}
	if key == "" {
		return nil, errors.New("semaphore key must not be empty")
	}
	s := &Semaphore{
		baseKvStore: &baseKvStore{
			scope:            defaultSemaphoreScope,
			retryWait:        defaultSemaphoreRetryWait,
			maxRetryAttempts: maxRetrySemaphoreAttempts,
		},
		key:         key,
		capacity:    capacity,
		leaseTTL:    defaultSemaphoreLeaseTTL,
		renewalDone: make(chan struct{}),
		js:          js,
		permits:     map[string]*Permit{},
		waiting:     map[string]struct{}{},
		tracer:      tracer,
		logger:      logger,
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	ok := false
	defer func() {
		if !ok {
			s.cancel()
		}
	}()

	for _, opt := range opts {
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	if s.retryWait < 0 {
		return nil, fmt.Errorf("retry wait must not be negative, got %s", s.retryWait)
	}
	if s.leaseTTL < minSemaphoreLeaseTTL {
		return nil, fmt.Errorf("semaphore lease TTL must be at least %s, got %s", minSemaphoreLeaseTTL, s.leaseTTL)
	}
	if s.cleanupTTL != 0 {
		return nil, errors.New("semaphore state must not expire with a bucket TTL: leases expire instead; use WithLeaseTTL")
	}
	if s.bucketName == "" {
		s.bucketName = s.defaultBucketName(defaultSemaphoreBucketPrefix)
	}

	kv, err := js.CreateKeyValue(s.ctx, jetstream.KeyValueConfig{
		Bucket:      s.bucketName,
		Description: fmt.Sprintf("Distributed FIFO semaphore state for %s", s.scope),
	})
	if err != nil {
		if !isJSAlreadyExistsError(err) {
			return nil, fmt.Errorf("failed to create/get KV store '%s': %w", s.bucketName, err)
		}
		if kv, err = js.KeyValue(s.ctx, s.bucketName); err != nil {
			return nil, fmt.Errorf("failed to bind to existing KV store '%s': %w", s.bucketName, err)
		}
		status, err := kv.Status(s.ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to read semaphore bucket '%s': %w", s.bucketName, err)
		}
		if ttl := status.TTL(); ttl > 0 && ttl < s.leaseTTL {
			return nil, fmt.Errorf("semaphore bucket '%s' has a TTL of %s, shorter than the lease TTL %s", s.bucketName, ttl, s.leaseTTL)
		}
	}
	s.kv = kv

	go s.renewLoop()
	ok = true
	return s, nil
}

// Acquire waits for a permit and returns it. Waiters are served in the order they started
// waiting. If ctx ends or the semaphore is closed first, the place in the queue is given
// up and the cause of ctx, or ErrSemaphoreClosed, is returned.
func (s *Semaphore) Acquire(ctx context.Context) (permit *Permit, err error) {
	if s.closed.Load() {
		return nil, ErrSemaphoreClosed
	}
	ctx, span := s.startSpan(ctx, "acquire")
	defer func() { s.endSpan(span, permit, err) }()

	id := xid.New().String()
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.ctx, cancel)()

	defer func() {
		if permit == nil {
			s.abandon(ctx, id)
		}
	}()

	l := s.logger.Ctx(ctx).Sugar()
	var (
		watcher  jetstream.KeyWatcher
		updates  <-chan jetstream.KeyValueEntry
		cur      semaphoreView
		haveView bool
		sawEntry bool
		enqueued bool
	)
	stopWatcher := func() {
		if watcher == nil {
			return
		}
		if err := watcher.Stop(); err != nil && wctx.Err() == nil {
			l.Warnf("Unexpected error stopping watcher for semaphore '%s' (waiter %s): %v", s.key, id, err)
		}
		watcher, updates = nil, nil
	}
	defer stopWatcher()

	wake := time.NewTimer(time.Hour)
	wake.Stop()
	defer wake.Stop()

	for {
		if watcher == nil {
			// The watch delivers the key's current value first, so no change between a check
			// and the start of the watch can be missed.
			watcher, err = s.kv.Watch(wctx, s.key)
			if err != nil {
				if derr := s.doneErr(ctx); derr != nil {
					return nil, derr
				}
				return nil, fmt.Errorf("failed to watch semaphore '%s': %w", s.key, err)
			}
			updates = watcher.Updates()
			haveView, sawEntry = false, false
		}

		if haveView {
			p, wakeAt, err := s.step(wctx, id, cur, &enqueued)
			if err != nil {
				if derr := s.doneErr(ctx); derr != nil {
					return nil, derr
				}
				return nil, err
			}
			if p != nil {
				return p, nil
			}
			wake.Stop()
			if wakeAt > 0 {
				wake.Reset(time.Until(time.Unix(0, wakeAt)) + time.Millisecond)
			}
			haveView = false
		}

		select {
		case <-wctx.Done():
			return nil, s.doneErr(ctx)
		case <-wake.C:
			// A lease ahead of this waiter has run out: look at the last state again.
			haveView = true
		case entry, open := <-updates:
			switch {
			case !open:
				if derr := s.doneErr(ctx); derr != nil {
					return nil, derr
				}
				l.Warnf("Watcher for semaphore '%s' closed unexpectedly (waiter %s); watching again", s.key, id)
				stopWatcher()
				if err := sleepCtx(wctx, s.retryWait); err != nil {
					return nil, s.doneErr(ctx)
				}
			case entry == nil:
				// End of the initial values: none means the key does not exist yet.
				if !sawEntry {
					cur, haveView = semaphoreView{}, true
				}
			default:
				sawEntry = true
				view, err := s.viewOf(entry)
				if err != nil {
					return nil, err
				}
				cur, haveView = view, true
			}
		}
	}
}

// step looks at one state of the key for the waiter id: it takes a permit if one is free
// for it, joins the queue if it is not in it, and otherwise waits. It returns the permit if
// taken, else the earliest lease end that could move the waiter up (0 if none). A write
// lost to another instance is not an error: the watch delivers the newer state.
func (s *Semaphore) step(ctx context.Context, id string, cur semaphoreView, enqueued *bool) (*Permit, int64, error) {
	now := time.Now().UnixNano()
	st := cur.state.clone()
	st.prune(now)
	if err := s.checkCapacity(&st); err != nil {
		return nil, 0, err
	}

	if i := entryIndex(st.Holders, id); i >= 0 {
		// A write whose reply was lost did go through.
		return s.register(id, st.Holders[i].Expires), 0, nil
	}

	pos := entryIndex(st.Queue, id)
	if pos < 0 {
		if *enqueued {
			s.logger.Ctx(ctx).Sugar().Warnf("Waiter %s lost its place in the queue of semaphore '%s' (lease ran out); queueing again", id, s.key)
			*enqueued = false
		}
		pos = len(st.Queue)
	}

	expires := now + int64(s.leaseTTL)
	switch {
	case pos < st.Capacity-len(st.Holders):
		if pos < len(st.Queue) {
			st.Queue, _ = removeEntry(st.Queue, id)
		}
		st.Holders = append(st.Holders, semaphoreEntry{ID: id, Expires: expires})
		if err := s.write(ctx, cur, st); err != nil {
			return nil, 0, ignoreConflict(err)
		}
		return s.register(id, expires), 0, nil

	case pos == len(st.Queue):
		s.mu.Lock()
		s.waiting[id] = struct{}{}
		s.mu.Unlock()
		st.Queue = append(st.Queue, semaphoreEntry{ID: id, Expires: expires})
		if err := s.write(ctx, cur, st); err != nil {
			return nil, 0, ignoreConflict(err)
		}
		*enqueued = true
	}

	// Wait. A holder's lease ending frees a permit, and a waiter's ahead moves this one up.
	var wakeAt int64
	consider := func(entries []semaphoreEntry) {
		for _, e := range entries {
			if e.ID != id && (wakeAt == 0 || e.Expires < wakeAt) {
				wakeAt = e.Expires
			}
		}
	}
	consider(st.Holders)
	consider(st.Queue[:min(pos, len(st.Queue))])
	return nil, wakeAt, nil
}

// TryAcquire takes a permit if one is free now, without waiting, and otherwise returns
// ErrNoPermitAvailable. It does not jump the queue: a free permit that instances waiting
// in Acquire are entitled to is not available.
func (s *Semaphore) TryAcquire(ctx context.Context) (permit *Permit, err error) {
	if s.closed.Load() {
		return nil, ErrSemaphoreClosed
	}
	ctx, span := s.startSpan(ctx, "try_acquire")
	defer func() { s.endSpan(span, permit, err) }()

	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.ctx, cancel)()

	id := xid.New().String()
	var expires int64
	written, err := s.update(wctx, func(st *semaphoreState, now int64) (bool, error) {
		if err := s.checkCapacity(st); err != nil {
			return false, err
		}
		if len(st.Queue) >= st.Capacity-len(st.Holders) {
			return false, nil
		}
		expires = now + int64(s.leaseTTL)
		st.Holders = append(st.Holders, semaphoreEntry{ID: id, Expires: expires})
		return true, nil
	})
	if err != nil {
		if derr := s.doneErr(ctx); derr != nil {
			return nil, derr
		}
		return nil, err
	}
	if !written {
		return nil, ErrNoPermitAvailable
	}
	return s.register(id, expires), nil
}

// SemaphoreStatus is a snapshot of a semaphore, leaving out leases that have run out.
type SemaphoreStatus struct {
	Capacity int
	// Held is the number of permits held.
	Held int
	// Waiting is the number of instances queued in Acquire.
	Waiting int
}

// Status reads the semaphore's current state.
func (s *Semaphore) Status(ctx context.Context) (SemaphoreStatus, error) {
	cur, err := s.get(ctx)
	if err != nil {
		return SemaphoreStatus{}, err
	}
	st := cur.state
	st.prune(time.Now().UnixNano())
	if st.Capacity == 0 {
		st.Capacity = s.capacity
	}
	return SemaphoreStatus{Capacity: st.Capacity, Held: len(st.Holders), Waiting: len(st.Queue)}, nil
}

// Close stops renewing this instance's leases and makes later calls, and Acquire calls
// waiting now, return ErrSemaphoreClosed. Permits still held are not released: release them
// first, or they stay taken until their leases run out (Permit.Lost reports when).
func (s *Semaphore) Close() {
	if s.closed.Swap(true) {
		return
	}
	s.cancel()
	<-s.renewalDone
}

func (s *Semaphore) Key() string    { return s.key }
func (s *Semaphore) Scope() string  { return s.scope }
func (s *Semaphore) Bucket() string { return s.bucketName }

// Permit is one permit of a Semaphore, held until Release or until its lease runs out.
type Permit struct {
	s    *Semaphore
	id   string
	lost chan struct{}

	// releaseMu serialises Release; released is set once a release has gone through.
	releaseMu sync.Mutex
	released  bool
	// leaseUntil, timer and releasing are guarded by s.mu. releasing is set while Release
	// writes, so a renewal that finds the holder gone does not report the permit lost.
	leaseUntil time.Time
	timer      *time.Timer
	releasing  bool
	lostOnce   sync.Once
}

// ID identifies the permit in the semaphore's state.
func (p *Permit) ID() string { return p.id }

// Lost is closed when the permit's lease runs out without being renewed (renewals failing,
// or the semaphore closed), after which another instance may be given it. It is not closed
// by Release.
func (p *Permit) Lost() <-chan struct{} { return p.lost }

// Release gives the permit back. Releasing it again does nothing. It returns ErrPermitLost
// if the lease had already run out. If it fails with another error, the permit is still
// held (and still renewed, so Lost still reports its loss): call Release again.
func (p *Permit) Release(ctx context.Context) (err error) {
	p.releaseMu.Lock()
	defer p.releaseMu.Unlock()
	if p.released {
		return nil
	}
	s := p.s
	ctx, span := s.tracer.Start(ctx, fmt.Sprintf("semaphore.%s.release", s.scope),
		trace.WithAttributes(attribute.String("key", s.key), attribute.String("permit", p.id)))
	defer func() {
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	s.mu.Lock()
	held := s.permits[p.id] == p
	p.releasing = true
	s.mu.Unlock()

	removed, err := s.update(ctx, func(st *semaphoreState, _ int64) (bool, error) {
		var ok bool
		st.Holders, ok = removeEntry(st.Holders, p.id)
		return ok, nil
	})

	s.mu.Lock()
	p.releasing = false
	if err == nil && s.permits[p.id] == p {
		delete(s.permits, p.id)
		p.timer.Stop()
	}
	s.mu.Unlock()
	if err != nil {
		return fmt.Errorf("failed to release permit %s of semaphore '%s': %w", p.id, s.key, err)
	}
	p.released = true
	if !held || !removed {
		return ErrPermitLost
	}
	return nil
}

// register starts tracking a permit this instance now holds, with its lease ending at
// expires (Unix nanoseconds).
func (s *Semaphore) register(id string, expires int64) *Permit {
	p := &Permit{s: s, id: id, lost: make(chan struct{}), leaseUntil: time.Unix(0, expires)}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.waiting, id)
	p.timer = time.AfterFunc(time.Until(p.leaseUntil), p.expire)
	s.permits[id] = p
	return p
}

// expire runs when the permit's lease timer fires; a renewal may have moved the lease on.
func (p *Permit) expire() {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if time.Now().Before(p.leaseUntil) {
		return
	}
	p.s.loseLocked(p)
}

// loseLocked stops tracking a permit whose lease is gone. Assumes s.mu is locked.
func (s *Semaphore) loseLocked(p *Permit) {
	if s.permits[p.id] != p {
		return
	}
	delete(s.permits, p.id)
	p.timer.Stop()
	p.lostOnce.Do(func() { close(p.lost) })
	s.logger.Ctx(context.Background()).Sugar().Warnf("Permit %s of semaphore '%s' lost: its lease ran out", p.id, s.key)
}

// abandon gives up the place of a waiter that stopped waiting, best effort: if this fails,
// the entry's lease runs out instead.
func (s *Semaphore) abandon(ctx context.Context, id string) {
	s.mu.Lock()
	delete(s.waiting, id)
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), semaphoreCleanupTimeout)
	defer cancel()
	_, err := s.update(ctx, func(st *semaphoreState, _ int64) (bool, error) {
		var inQueue, held bool
		st.Queue, inQueue = removeEntry(st.Queue, id)
		st.Holders, held = removeEntry(st.Holders, id)
		return inQueue || held, nil
	})
	if err != nil {
		s.logger.Ctx(ctx).Sugar().Warnf("Failed to leave the queue of semaphore '%s' (waiter %s); its lease will run out instead: %v", s.key, id, err)
	}
}

// renewLoop renews this instance's leases every third of the lease TTL until Close.
func (s *Semaphore) renewLoop() {
	defer close(s.renewalDone)
	ticker := time.NewTicker(s.leaseTTL / 3)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.renew(s.ctx)
		}
	}
}

// renew extends the lease of every entry this instance holds or waits with, in one write.
// A permit missing from the state has been taken over after its lease ran out: it is lost.
func (s *Semaphore) renew(ctx context.Context) {
	s.mu.Lock()
	owned := make(map[string]bool, len(s.permits)+len(s.waiting))
	// held are the permits at the start; one registered later (a waiter promoted while this
	// renewal ran) may not be in the state this renewal read, and is not lost.
	held := make(map[string]bool, len(s.permits))
	for id := range s.permits {
		owned[id] = true
		held[id] = true
	}
	for id := range s.waiting {
		owned[id] = true
	}
	s.mu.Unlock()
	if len(owned) == 0 {
		return
	}

	var expires int64
	var renewedHolders map[string]bool
	_, err := s.update(ctx, func(st *semaphoreState, now int64) (bool, error) {
		expires = now + int64(s.leaseTTL)
		renewedHolders = map[string]bool{}
		changed := false
		for i := range st.Holders {
			if owned[st.Holders[i].ID] {
				st.Holders[i].Expires = expires
				renewedHolders[st.Holders[i].ID] = true
				changed = true
			}
		}
		for i := range st.Queue {
			if owned[st.Queue[i].ID] {
				st.Queue[i].Expires = expires
				changed = true
			}
		}
		return changed, nil
	})
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Ctx(ctx).Sugar().Warnf("Failed to renew leases of semaphore '%s'; retrying on the next tick: %v", s.key, err)
		}
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for id, p := range s.permits {
		switch {
		case renewedHolders[id]:
			p.leaseUntil = time.Unix(0, expires)
			p.timer.Reset(time.Until(p.leaseUntil))
		case held[id] && !p.releasing:
			s.loseLocked(p)
		}
	}
}

// update applies fn to the current state, with expired leases dropped, and writes the
// result if fn reports a change, retrying on conflicts. It reports whether it wrote.
func (s *Semaphore) update(ctx context.Context, fn func(st *semaphoreState, now int64) (bool, error)) (bool, error) {
	var lastErr error
	for attempt := 1; attempt <= s.maxRetryAttempts; attempt++ {
		cur, err := s.get(ctx)
		if err != nil {
			return false, err
		}
		now := time.Now().UnixNano()
		st := cur.state
		st.prune(now)
		changed, err := fn(&st, now)
		if err != nil || !changed {
			return false, err
		}
		if err = s.write(ctx, cur, st); err == nil {
			return true, nil
		}
		if !isConflict(err) {
			return false, err
		}
		lastErr = err
		if attempt < s.maxRetryAttempts {
			if err := sleepCtx(ctx, s.retryWait); err != nil {
				return false, err
			}
		}
	}
	return false, fmt.Errorf("semaphore '%s' update failed after %d attempts: %w", s.key, s.maxRetryAttempts, lastErr)
}

// checkCapacity makes sure the state is for this semaphore's capacity. An unused state takes
// this one's.
func (s *Semaphore) checkCapacity(st *semaphoreState) error {
	if st.Capacity == s.capacity {
		return nil
	}
	if len(st.Holders) == 0 && len(st.Queue) == 0 {
		st.Capacity = s.capacity
		return nil
	}
	return fmt.Errorf("%w: semaphore '%s' has capacity %d, this instance %d", ErrCapacityMismatch, s.key, st.Capacity, s.capacity)
}

func (s *Semaphore) get(ctx context.Context) (semaphoreView, error) {
	entry, err := s.kv.Get(ctx, s.key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
			return semaphoreView{}, nil
		}
		return semaphoreView{}, fmt.Errorf("failed to read semaphore '%s': %w", s.key, err)
	}
	return s.viewOf(entry)
}

func (s *Semaphore) viewOf(entry jetstream.KeyValueEntry) (semaphoreView, error) {
	if entry.Operation() != jetstream.KeyValuePut {
		return semaphoreView{}, nil
	}
	var st semaphoreState
	if err := json.Unmarshal(entry.Value(), &st); err != nil {
		return semaphoreView{}, fmt.Errorf("semaphore '%s' holds an invalid value: %w", s.key, err)
	}
	return semaphoreView{state: st, revision: entry.Revision(), exists: true}, nil
}

// write stores st if the key is still at cur's revision.
func (s *Semaphore) write(ctx context.Context, cur semaphoreView, st semaphoreState) error {
	value, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("failed to encode semaphore '%s': %w", s.key, err)
	}
	if cur.exists {
		_, err = s.kv.Update(ctx, s.key, value, cur.revision)
	} else {
		// Create also replaces a deleted key, and fails if another instance created it first.
		_, err = s.kv.Create(ctx, s.key, value)
	}
	return err
}

func (s *Semaphore) doneErr(ctx context.Context) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if s.ctx.Err() != nil {
		return ErrSemaphoreClosed
	}
	return nil
}

func (s *Semaphore) startSpan(ctx context.Context, op string) (context.Context, trace.Span) {
	return s.tracer.Start(ctx, fmt.Sprintf("semaphore.%s.%s", s.scope, op),
		trace.WithAttributes(attribute.String("key", s.key), attribute.Int("capacity", s.capacity)))
}

func (s *Semaphore) endSpan(span trace.Span, permit *Permit, err error) {
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	} else if permit != nil {
		span.SetAttributes(attribute.String("permit", permit.id))
	}
	span.End()
}

func isConflict(err error) bool {
	return errors.Is(err, jetstream.ErrKeyExists) || isJSWrongLastSequence(err)
}

func ignoreConflict(err error) error {
	if isConflict(err) {
		return nil
	}
	return err
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
