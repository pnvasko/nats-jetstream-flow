package coordination

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// fakeClock is a settable clock for the limiter, so rate arithmetic can be checked exactly.
type fakeClock struct{ nanos atomic.Int64 }

func newFakeClock() *fakeClock {
	c := &fakeClock{}
	c.nanos.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time                { return time.Unix(0, c.nanos.Load()) }
func (c *fakeClock) Advance(d time.Duration)       { c.nanos.Add(int64(d)) }
func (c *fakeClock) install(l *Limiter) *fakeClock { l.now = c.Now; return c }

func newTestLimiter(t *testing.T, tc *TestContext, opts ...StoreOption[*Limiter]) *Limiter {
	t.Helper()
	opts = append([]StoreOption[*Limiter]{WithScope[*Limiter](uniqueScope("test_limiter"))}, opts...)
	l, err := NewLimiter(tc.ctx, tc.js, tc.tracer, tc.logger, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.DeleteBucket(context.Background()) })
	return l
}

func requireAllowed(t *testing.T, r *LimitResult, err error, remaining int) {
	t.Helper()
	require.NoError(t, err)
	require.True(t, r.Allowed, "want allowed: %+v", r)
	require.Equal(t, remaining, r.Remaining, "remaining: %+v", r)
	require.Zero(t, r.RetryAfter)
}

func requireDenied(t *testing.T, r *LimitResult, err error, retryAfter time.Duration) {
	t.Helper()
	require.NoError(t, err)
	require.False(t, r.Allowed, "want denied: %+v", r)
	require.Equal(t, retryAfter, r.RetryAfter, "retry after: %+v", r)
}

func TestLimitValidate(t *testing.T) {
	require.NoError(t, PerSecond(10).Validate())
	require.NoError(t, NewLimit(1, 24*time.Hour, 3).Validate())

	for name, l := range map[string]Limit{
		"Zero":            {},
		"NoRate":          {Period: time.Second, Burst: 1},
		"NoPeriod":        {Rate: 1, Burst: 1},
		"NoBurst":         {Rate: 1, Period: time.Second},
		"SubNanosecond":   NewLimit(2_000_000_000, time.Second, 1),
		"WindowOverflows": NewLimit(1, 1_000_000*time.Hour, 1_000_000),
	} {
		require.ErrorIs(t, l.Validate(), ErrInvalidLimit, name)
	}
}

func TestLimiterAllow(t *testing.T) {
	setEnvironment(t, "test.Limiter")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("BurstThenSteadyRate", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		clock := newFakeClock().install(l)
		limit := PerSecond(10) // one event every 100ms, burst of 10

		for i := 9; i >= 0; i-- {
			r, err := l.Allow(tc.ctx, "k", limit)
			requireAllowed(t, r, err, i)
		}
		r, err := l.Allow(tc.ctx, "k", limit)
		requireDenied(t, r, err, 100*time.Millisecond)
		require.Zero(t, r.Remaining)
		require.Equal(t, time.Second, r.ResetAfter)

		clock.Advance(99 * time.Millisecond)
		r, err = l.Allow(tc.ctx, "k", limit)
		requireDenied(t, r, err, time.Millisecond)

		clock.Advance(time.Millisecond)
		r, err = l.Allow(tc.ctx, "k", limit)
		requireAllowed(t, r, err, 0)

		clock.Advance(time.Second) // fully recovered
		r, err = l.Allow(tc.ctx, "k", limit)
		requireAllowed(t, r, err, 9)
	})

	t.Run("AllowN", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		newFakeClock().install(l)
		limit := PerSecond(10)

		r, err := l.AllowN(tc.ctx, "k", limit, 5)
		requireAllowed(t, r, err, 5)
		r, err = l.AllowN(tc.ctx, "k", limit, 4)
		requireAllowed(t, r, err, 1)
		r, err = l.AllowN(tc.ctx, "k", limit, 2)
		requireDenied(t, r, err, 100*time.Millisecond)
		require.Equal(t, 1, r.Remaining, "a smaller request still fits")

		for _, n := range []int{0, -1, 11} {
			_, err = l.AllowN(tc.ctx, "k", limit, n)
			require.ErrorIs(t, err, ErrInvalidN, "n=%d", n)
		}
		_, err = l.Allow(tc.ctx, "k", Limit{})
		require.ErrorIs(t, err, ErrInvalidLimit)
	})

	t.Run("KeysAreIndependent", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		newFakeClock().install(l)
		r, err := l.AllowN(tc.ctx, "a", PerSecond(3), 3)
		requireAllowed(t, r, err, 0)
		r, err = l.Allow(tc.ctx, "b", PerSecond(3))
		requireAllowed(t, r, err, 2)
	})

	t.Run("DeniedWritesNothing", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		newFakeClock().install(l)
		_, err := l.AllowN(tc.ctx, "k", PerSecond(2), 2)
		require.NoError(t, err)
		before, err := l.kv.Get(tc.ctx, "k")
		require.NoError(t, err)

		r, err := l.Allow(tc.ctx, "k", PerSecond(2))
		requireDenied(t, r, err, 500*time.Millisecond)
		after, err := l.kv.Get(tc.ctx, "k")
		require.NoError(t, err)
		require.Equal(t, before.Revision(), after.Revision())
	})

	t.Run("Reset", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		newFakeClock().install(l)
		_, err := l.AllowN(tc.ctx, "k", PerMinute(5), 5)
		require.NoError(t, err)
		r, err := l.Allow(tc.ctx, "k", PerMinute(5))
		require.NoError(t, err)
		require.False(t, r.Allowed)

		require.NoError(t, l.Reset(tc.ctx, "k"))
		require.NoError(t, l.Reset(tc.ctx, "never-used"))
		r, err = l.Allow(tc.ctx, "k", PerMinute(5))
		requireAllowed(t, r, err, 4)
	})

	t.Run("InvalidStoredValue", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		_, err := l.kv.Put(tc.ctx, "k", []byte("not-a-number"))
		require.NoError(t, err)
		_, err = l.Allow(tc.ctx, "k", PerSecond(1))
		require.ErrorContains(t, err, "invalid value")
	})
}

// Instances sharing a bucket must enforce one limit between them: with the clock frozen,
// exactly Burst requests are allowed in total however they race.
func TestLimiterConcurrentInstances(t *testing.T) {
	setEnvironment(t, "test.Limiter")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	scope := uniqueScope("test_limiter_race")
	clock := newFakeClock()
	var limiters []*Limiter
	for i := 0; i < 3; i++ {
		l := newTestLimiter(t, tc, WithScope[*Limiter](scope),
			WithMaxRetryAttempts[*Limiter](1000), WithRetryWait[*Limiter](time.Millisecond))
		clock.install(l)
		limiters = append(limiters, l)
	}

	const burst = 10
	limit := NewLimit(burst, time.Minute, burst)
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(l *Limiter) {
			defer wg.Done()
			r, err := l.Allow(tc.ctx, "shared", limit)
			if err != nil {
				t.Errorf("Allow: %v", err)
				return
			}
			if r.Allowed {
				allowed.Add(1)
			}
		}(limiters[i%len(limiters)])
	}
	wg.Wait()
	require.EqualValues(t, burst, allowed.Load())
}

// alwaysConflictKV loses every compare-and-set.
type alwaysConflictKV struct{ jetstream.KeyValue }

func (alwaysConflictKV) Create(context.Context, string, []byte, ...jetstream.KVCreateOpt) (uint64, error) {
	return 0, jetstream.ErrKeyExists
}

func (alwaysConflictKV) Update(context.Context, string, []byte, uint64) (uint64, error) {
	return 0, &jetstream.APIError{Code: 400, ErrorCode: jetstream.JSErrCodeStreamWrongLastSequence}
}

func TestLimiterLifecycleAndErrors(t *testing.T) {
	setEnvironment(t, "test.Limiter")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("Defaults", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		require.Equal(t, defaultLimiterBucketPrefix+"_"+l.Scope(), l.Bucket())
		require.Equal(t, defaultCleanupTTL, l.cleanupTTL)
	})

	t.Run("InvalidOptions", func(t *testing.T) {
		for name, opt := range map[string]StoreOption[*Limiter]{
			"ShortTTL":     WithCleanupTTL[*Limiter](50 * time.Millisecond),
			"NoAttempts":   WithMaxRetryAttempts[*Limiter](0),
			"NegativeWait": WithRetryWait[*Limiter](-time.Second),
			"NilKV":        WithLimiterKeyValue(nil),
		} {
			_, err := NewLimiter(tc.ctx, tc.js, tc.tracer, tc.logger, WithScope[*Limiter](uniqueScope("test_limiter_bad")), opt)
			require.Error(t, err, name)
		}
	})

	t.Run("WindowLongerThanTTL", func(t *testing.T) {
		l := newTestLimiter(t, tc, WithCleanupTTL[*Limiter](time.Minute))
		_, err := l.Allow(tc.ctx, "k", PerMinute(10)) // window = 1m: fits
		require.NoError(t, err)
		_, err = l.Allow(tc.ctx, "k", PerHour(10)) // window = 1h: would reset early
		require.ErrorIs(t, err, ErrInvalidLimit)
	})

	t.Run("BindsExistingBucketAndItsTTL", func(t *testing.T) {
		scope := uniqueScope("test_limiter_existing")
		bucket := defaultLimiterBucketPrefix + "_" + scope
		_, err := tc.js.CreateKeyValue(tc.ctx, jetstream.KeyValueConfig{Bucket: bucket, TTL: 10 * time.Minute})
		require.NoError(t, err)
		l := newTestLimiter(t, tc, WithScope[*Limiter](scope))
		require.Equal(t, bucket, l.Bucket())
		require.Equal(t, 10*time.Minute, l.cleanupTTL, "the existing bucket's TTL applies")
	})

	t.Run("SharedKeyValue", func(t *testing.T) {
		bucket := uniqueScope("test_limiter_shared")
		kv, err := tc.js.CreateKeyValue(tc.ctx, jetstream.KeyValueConfig{Bucket: bucket, TTL: time.Hour})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), bucket) })

		l, err := NewLimiter(tc.ctx, tc.js, tc.tracer, tc.logger, WithLimiterKeyValue(kv))
		require.NoError(t, err)
		require.Equal(t, bucket, l.Bucket())
		require.Equal(t, time.Hour, l.cleanupTTL)
		r, err := l.Allow(tc.ctx, "k", PerSecond(1))
		requireAllowed(t, r, err, 0)

		require.Error(t, l.DeleteBucket(tc.ctx), "a shared bucket is not the limiter's to delete")
		_, err = tc.js.KeyValue(tc.ctx, bucket)
		require.NoError(t, err, "the shared bucket must still exist")
	})

	t.Run("Contention", func(t *testing.T) {
		l := newTestLimiter(t, tc, WithMaxRetryAttempts[*Limiter](3), WithRetryWait[*Limiter](time.Millisecond))
		l.kv = alwaysConflictKV{KeyValue: l.kv}
		_, err := l.Allow(tc.ctx, "k", PerSecond(1))
		require.ErrorIs(t, err, ErrTooMuchContention)
		require.ErrorIs(t, err, jetstream.ErrKeyExists)
	})

	t.Run("ContextCancelled", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		ctx, cancel := context.WithCancel(tc.ctx)
		cancel()
		_, err := l.Allow(ctx, "k", PerSecond(1))
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("Closed", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		l.Close()
		_, err := l.Allow(tc.ctx, "k", PerSecond(1))
		require.ErrorIs(t, err, ErrLimiterClosed)
		require.ErrorIs(t, l.Reset(tc.ctx, "k"), ErrLimiterClosed)
	})

	t.Run("CloseEndsRetryWait", func(t *testing.T) {
		l := newTestLimiter(t, tc, WithMaxRetryAttempts[*Limiter](2), WithRetryWait[*Limiter](10*time.Second))
		l.kv = alwaysConflictKV{KeyValue: l.kv}
		done := make(chan error, 1)
		go func() {
			_, err := l.Allow(tc.ctx, "k", PerSecond(1))
			done <- err
		}()
		time.Sleep(100 * time.Millisecond)
		l.Close()
		select {
		case err := <-done:
			require.ErrorIs(t, err, ErrLimiterClosed)
		case <-time.After(2 * time.Second):
			t.Fatal("Allow kept waiting after Close")
		}
	})
}
