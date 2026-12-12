package coordination

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

const semaphoreTestKey = "sem"

// newTestSemaphores creates n instances sharing one fresh bucket and key, as n services would.
func newTestSemaphores(t *testing.T, tc *TestContext, n, capacity int, opts ...StoreOption[*Semaphore]) []*Semaphore {
	t.Helper()
	scope := uniqueScope("test_semaphore")
	opts = append([]StoreOption[*Semaphore]{WithScope[*Semaphore](scope)}, opts...)
	sems := make([]*Semaphore, n)
	for i := range sems {
		s, err := NewSemaphore(tc.ctx, tc.js, semaphoreTestKey, capacity, tc.tracer, tc.logger, opts...)
		require.NoError(t, err)
		t.Cleanup(s.Close)
		sems[i] = s
	}
	t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), sems[0].Bucket()) })
	return sems
}

func requireStatus(t *testing.T, s *Semaphore, held, waiting int) {
	t.Helper()
	st, err := s.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, held, st.Held, "held: %+v", st)
	require.Equal(t, waiting, st.Waiting, "waiting: %+v", st)
}

func waitForStatus(t *testing.T, s *Semaphore, held, waiting int) {
	t.Helper()
	require.Eventually(t, func() bool {
		st, err := s.Status(context.Background())
		return err == nil && st.Held == held && st.Waiting == waiting
	}, 5*time.Second, 5*time.Millisecond, "want held %d, waiting %d", held, waiting)
}

// writeSemaphoreState replaces the semaphore's state, as another instance would.
func writeSemaphoreState(t *testing.T, s *Semaphore, st semaphoreState) {
	t.Helper()
	value, err := json.Marshal(st)
	require.NoError(t, err)
	_, err = s.kv.Put(context.Background(), s.key, value)
	require.NoError(t, err)
}

func TestSemaphoreCapacity(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	s := newTestSemaphores(t, tc, 1, 2)[0]
	requireStatus(t, s, 0, 0)

	p1, err := s.TryAcquire(tc.ctx)
	require.NoError(t, err)
	p2, err := s.Acquire(tc.ctx)
	require.NoError(t, err)
	require.NotEqual(t, p1.ID(), p2.ID())
	_, err = s.TryAcquire(tc.ctx)
	require.ErrorIs(t, err, ErrNoPermitAvailable)
	requireStatus(t, s, 2, 0)

	require.NoError(t, p1.Release(tc.ctx))
	require.NoError(t, p1.Release(tc.ctx), "releasing again does nothing")
	requireStatus(t, s, 1, 0)
	p3, err := s.TryAcquire(tc.ctx)
	require.NoError(t, err)

	require.NoError(t, p2.Release(tc.ctx))
	require.NoError(t, p3.Release(tc.ctx))
	requireStatus(t, s, 0, 0)
	select {
	case <-p1.Lost():
		t.Fatal("Release must not report the permit lost")
	default:
	}
}

// Waiters get permits in the order they started waiting, whichever instance they use.
func TestSemaphoreFIFO(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	sems := newTestSemaphores(t, tc, 2, 1)
	holder, err := sems[0].TryAcquire(tc.ctx)
	require.NoError(t, err)

	const waiters = 5
	var mu sync.Mutex
	var order []int
	var wg sync.WaitGroup
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(s *Semaphore) {
			defer wg.Done()
			p, err := s.Acquire(tc.ctx)
			if err != nil {
				t.Errorf("waiter %d: %v", i, err)
				return
			}
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			if err := p.Release(tc.ctx); err != nil {
				t.Errorf("waiter %d release: %v", i, err)
			}
		}(sems[i%2])
		waitForStatus(t, sems[0], 1, i+1) // queued before the next one starts
	}

	require.NoError(t, holder.Release(tc.ctx))
	wg.Wait()
	require.Equal(t, []int{0, 1, 2, 3, 4}, order)
	requireStatus(t, sems[0], 0, 0)
}

// A free permit that a waiter is entitled to is not TryAcquire's to take; and a waiter that
// died blocks the queue only until its lease runs out, when the next waiter wakes.
func TestSemaphoreDeadWaiter(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	s := newTestSemaphores(t, tc, 1, 1)[0]
	ghostEnd := time.Now().Add(time.Second)
	writeSemaphoreState(t, s, semaphoreState{Capacity: 1, Queue: []semaphoreEntry{{ID: "ghost", Expires: ghostEnd.UnixNano()}}})

	_, err = s.TryAcquire(tc.ctx)
	require.ErrorIs(t, err, ErrNoPermitAvailable)
	requireStatus(t, s, 0, 1)

	ctx, cancel := context.WithTimeout(tc.ctx, 5*time.Second)
	defer cancel()
	p, err := s.Acquire(ctx)
	require.NoError(t, err)
	late := time.Since(ghostEnd)
	require.GreaterOrEqual(t, late, time.Duration(0), "took the permit before the dead waiter's lease ended")
	require.Less(t, late, 500*time.Millisecond, "woke late after the dead waiter's lease ended")
	require.NoError(t, p.Release(tc.ctx))
	requireStatus(t, s, 0, 0)
}

// An instance that stops renewing (here: closed without releasing) loses its permit when
// the lease runs out, and a waiter elsewhere gets it.
func TestSemaphoreHolderLeaseRunsOut(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	sems := newTestSemaphores(t, tc, 2, 1, WithLeaseTTL[*Semaphore](600*time.Millisecond))
	p, err := sems[0].TryAcquire(tc.ctx)
	require.NoError(t, err)
	sems[0].Close()

	ctx, cancel := context.WithTimeout(tc.ctx, 5*time.Second)
	defer cancel()
	next, err := sems[1].Acquire(ctx)
	require.NoError(t, err)

	select {
	case <-p.Lost():
	case <-time.After(time.Second):
		t.Fatal("permit not reported lost after its lease ran out")
	}
	require.ErrorIs(t, p.Release(tc.ctx), ErrPermitLost)
	require.NoError(t, next.Release(tc.ctx))
}

// Renewal keeps a permit held far beyond one lease.
func TestSemaphoreRenewalKeepsPermit(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	sems := newTestSemaphores(t, tc, 2, 1, WithLeaseTTL[*Semaphore](600*time.Millisecond))
	p, err := sems[0].TryAcquire(tc.ctx)
	require.NoError(t, err)

	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		_, err := sems[1].TryAcquire(tc.ctx)
		require.ErrorIs(t, err, ErrNoPermitAvailable)
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case <-p.Lost():
		t.Fatal("renewed permit reported lost")
	default:
	}
	require.NoError(t, p.Release(tc.ctx))
}

// A permit removed from the state (taken over by another instance) is found lost by the
// next renewal.
func TestSemaphoreRenewalDetectsTakeover(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	s := newTestSemaphores(t, tc, 1, 1, WithLeaseTTL[*Semaphore](900*time.Millisecond))[0]
	p, err := s.TryAcquire(tc.ctx)
	require.NoError(t, err)
	writeSemaphoreState(t, s, semaphoreState{Capacity: 1,
		Holders: []semaphoreEntry{{ID: "other", Expires: time.Now().Add(time.Minute).UnixNano()}}})

	select {
	case <-p.Lost():
	case <-time.After(time.Second):
		t.Fatal("renewal did not notice the permit was taken over")
	}
	require.ErrorIs(t, p.Release(tc.ctx), ErrPermitLost)
}

// Many instances and goroutines never hold more than capacity permits at once, and every
// waiter is eventually served (no lost wake-ups).
func TestSemaphoreConcurrent(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	const capacity = 2
	sems := newTestSemaphores(t, tc, 3, capacity, WithMaxRetryAttempts[*Semaphore](100), WithRetryWait[*Semaphore](time.Millisecond))
	ctx, cancel := context.WithTimeout(tc.ctx, 30*time.Second)
	defer cancel()

	var active, maxActive, served atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(s *Semaphore) {
			defer wg.Done()
			for i := 0; i < 4; i++ {
				p, err := s.Acquire(ctx)
				if err != nil {
					t.Errorf("Acquire: %v", err)
					return
				}
				n := active.Add(1)
				for m := maxActive.Load(); n > m && !maxActive.CompareAndSwap(m, n); m = maxActive.Load() {
				}
				time.Sleep(2 * time.Millisecond)
				active.Add(-1)
				served.Add(1)
				if err := p.Release(ctx); err != nil {
					t.Errorf("Release: %v", err)
					return
				}
			}
		}(sems[g%len(sems)])
	}
	wg.Wait()
	require.EqualValues(t, 48, served.Load())
	require.LessOrEqual(t, maxActive.Load(), int32(capacity))
	requireStatus(t, sems[0], 0, 0)
}

// gatedWatchKV holds Watch back until the gate opens, so the state can change between an
// Acquire deciding to wait and its watch starting.
type gatedWatchKV struct {
	jetstream.KeyValue
	gate    chan struct{}
	waiting chan struct{}
}

func (kv *gatedWatchKV) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	select {
	case kv.waiting <- struct{}{}:
	default:
	}
	<-kv.gate
	return kv.KeyValue.Watch(ctx, keys, opts...)
}

// A release that happens before a waiter's watch starts must still wake it.
func TestSemaphoreReleaseBeforeWatch(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	sems := newTestSemaphores(t, tc, 2, 1)
	holder, err := sems[0].TryAcquire(tc.ctx)
	require.NoError(t, err)

	gated := &gatedWatchKV{KeyValue: sems[1].kv, gate: make(chan struct{}), waiting: make(chan struct{}, 1)}
	sems[1].kv = gated
	ctx, cancel := context.WithTimeout(tc.ctx, 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		p, err := sems[1].Acquire(ctx)
		if err == nil {
			err = p.Release(tc.ctx)
		}
		done <- err
	}()

	<-gated.waiting
	require.NoError(t, holder.Release(tc.ctx))
	close(gated.gate)
	require.NoError(t, <-done)
}

func TestSemaphoreAcquireEnds(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("ContextDeadlineLeavesQueue", func(t *testing.T) {
		s := newTestSemaphores(t, tc, 1, 1)[0]
		holder, err := s.TryAcquire(tc.ctx)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(tc.ctx, 300*time.Millisecond)
		defer cancel()
		_, err = s.Acquire(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		requireStatus(t, s, 1, 0)
		require.NoError(t, holder.Release(tc.ctx))
	})

	t.Run("CloseInterruptsAcquire", func(t *testing.T) {
		sems := newTestSemaphores(t, tc, 2, 1)
		holder, err := sems[0].TryAcquire(tc.ctx)
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() {
			_, err := sems[1].Acquire(tc.ctx)
			done <- err
		}()
		waitForStatus(t, sems[0], 1, 1)
		sems[1].Close()
		select {
		case err := <-done:
			require.ErrorIs(t, err, ErrSemaphoreClosed)
		case <-time.After(2 * time.Second):
			t.Fatal("Acquire kept waiting after Close")
		}
		requireStatus(t, sems[0], 1, 0)

		_, err = sems[1].TryAcquire(tc.ctx)
		require.ErrorIs(t, err, ErrSemaphoreClosed)
		_, err = sems[1].Acquire(tc.ctx)
		require.ErrorIs(t, err, ErrSemaphoreClosed)
		require.NoError(t, holder.Release(tc.ctx))
	})
}

func TestSemaphoreCapacityMismatch(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	one := newTestSemaphores(t, tc, 1, 1)[0]
	two, err := NewSemaphore(tc.ctx, tc.js, semaphoreTestKey, 2, tc.tracer, tc.logger, WithScope[*Semaphore](one.Scope()))
	require.NoError(t, err)
	defer two.Close()

	p, err := one.TryAcquire(tc.ctx)
	require.NoError(t, err)
	_, err = two.TryAcquire(tc.ctx)
	require.ErrorIs(t, err, ErrCapacityMismatch)
	_, err = two.Acquire(tc.ctx)
	require.ErrorIs(t, err, ErrCapacityMismatch)

	// Once nobody uses it, the semaphore takes the new capacity.
	require.NoError(t, p.Release(tc.ctx))
	p, err = two.TryAcquire(tc.ctx)
	require.NoError(t, err)
	st, err := two.Status(tc.ctx)
	require.NoError(t, err)
	require.Equal(t, 2, st.Capacity)
	require.NoError(t, p.Release(tc.ctx))
}

func TestSemaphoreConfigAndErrors(t *testing.T) {
	setEnvironment(t, "test.Semaphore")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("Defaults", func(t *testing.T) {
		s := newTestSemaphores(t, tc, 1, 3)[0]
		require.Equal(t, defaultSemaphoreBucketPrefix+"_"+s.Scope(), s.Bucket())
		require.Equal(t, semaphoreTestKey, s.Key())
		require.Equal(t, defaultSemaphoreLeaseTTL, s.leaseTTL)
		st, err := s.Status(tc.ctx)
		require.NoError(t, err)
		require.Equal(t, SemaphoreStatus{Capacity: 3}, st)
	})

	t.Run("InvalidArguments", func(t *testing.T) {
		scope := WithScope[*Semaphore](uniqueScope("test_semaphore_bad"))
		_, err := NewSemaphore(tc.ctx, tc.js, "k", 0, tc.tracer, tc.logger, scope)
		require.ErrorIs(t, err, ErrInvalidCapacity)
		_, err = NewSemaphore(tc.ctx, tc.js, "", 1, tc.tracer, tc.logger, scope)
		require.Error(t, err)
		for name, opt := range map[string]StoreOption[*Semaphore]{
			"ShortLease":   WithLeaseTTL[*Semaphore](100 * time.Millisecond),
			"BucketTTL":    WithCleanupTTL[*Semaphore](time.Minute),
			"NegativeWait": WithRetryWait[*Semaphore](-time.Second),
			"NoAttempts":   WithMaxRetryAttempts[*Semaphore](0),
		} {
			_, err := NewSemaphore(tc.ctx, tc.js, "k", 1, tc.tracer, tc.logger, scope, opt)
			require.Error(t, err, name)
		}
	})

	t.Run("ExistingBucketTTLShorterThanLease", func(t *testing.T) {
		scope := uniqueScope("test_semaphore_ttl")
		bucket := defaultSemaphoreBucketPrefix + "_" + scope
		_, err := tc.js.CreateKeyValue(tc.ctx, jetstream.KeyValueConfig{Bucket: bucket, TTL: 5 * time.Second})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), bucket) })

		_, err = NewSemaphore(tc.ctx, tc.js, "k", 1, tc.tracer, tc.logger, WithScope[*Semaphore](scope))
		require.ErrorContains(t, err, "shorter than the lease TTL")
		s, err := NewSemaphore(tc.ctx, tc.js, "k", 1, tc.tracer, tc.logger, WithScope[*Semaphore](scope),
			WithLeaseTTL[*Semaphore](5*time.Second))
		require.NoError(t, err)
		s.Close()
	})

	t.Run("InvalidStoredValue", func(t *testing.T) {
		s := newTestSemaphores(t, tc, 1, 1)[0]
		_, err := s.kv.Put(tc.ctx, s.key, []byte("not json"))
		require.NoError(t, err)
		_, err = s.TryAcquire(tc.ctx)
		require.ErrorContains(t, err, "invalid value")
		_, err = s.Acquire(tc.ctx)
		require.ErrorContains(t, err, "invalid value")
	})

	t.Run("Contention", func(t *testing.T) {
		s := newTestSemaphores(t, tc, 1, 1, WithMaxRetryAttempts[*Semaphore](3), WithRetryWait[*Semaphore](time.Millisecond))[0]
		s.kv = alwaysConflictKV{KeyValue: s.kv}
		_, err := s.TryAcquire(tc.ctx)
		require.ErrorIs(t, err, jetstream.ErrKeyExists)
		require.ErrorContains(t, err, "after 3 attempts")
	})
}
