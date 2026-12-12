package coordination

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var (
	// ErrInvalidLimit is returned for a Limit that cannot be enforced; see Limit.Validate.
	ErrInvalidLimit = errors.New("invalid limit")
	// ErrInvalidN is returned when AllowN is asked for fewer than 1 or more than Burst events.
	ErrInvalidN = errors.New("invalid number of events")
	// ErrTooMuchContention is returned when every attempt to record an allowed request lost
	// a race with another writer of the same key.
	ErrTooMuchContention = errors.New("limiter state update failed due to contention")
	// ErrLimiterClosed is returned by calls made after Close.
	ErrLimiterClosed = errors.New("limiter is closed")
)

// Limit is a rate: Rate events per Period, with bursts of up to Burst events at once.
type Limit struct {
	Rate   int
	Period time.Duration
	Burst  int
}

// PerSecond, PerMinute, PerHour and PerDay allow rate events per period, with a burst of
// the same size.
func PerSecond(rate int) Limit { return Limit{Rate: rate, Period: time.Second, Burst: rate} }
func PerMinute(rate int) Limit { return Limit{Rate: rate, Period: time.Minute, Burst: rate} }
func PerHour(rate int) Limit   { return Limit{Rate: rate, Period: time.Hour, Burst: rate} }
func PerDay(rate int) Limit    { return Limit{Rate: rate, Period: 24 * time.Hour, Burst: rate} }

// NewLimit allows rate events per period with bursts of up to burst events.
func NewLimit(rate int, period time.Duration, burst int) Limit {
	return Limit{Rate: rate, Period: period, Burst: burst}
}

func (l Limit) String() string {
	return fmt.Sprintf("%d per %s (burst %d)", l.Rate, l.Period, l.Burst)
}

// Validate reports whether the limit can be enforced: Rate, Period and Burst must be
// positive, the interval between events (Period/Rate) at least one nanosecond, and the
// burst window (Burst times that interval) must fit in a time.Duration.
func (l Limit) Validate() error {
	if l.Rate <= 0 || l.Period <= 0 || l.Burst <= 0 {
		return fmt.Errorf("%w: rate, period and burst must be positive, got %s", ErrInvalidLimit, l)
	}
	interval := l.interval()
	if interval <= 0 {
		return fmt.Errorf("%w: %s allows more than one event per nanosecond", ErrInvalidLimit, l)
	}
	if int64(l.Burst) > math.MaxInt64/int64(interval) {
		return fmt.Errorf("%w: burst window of %s overflows", ErrInvalidLimit, l)
	}
	return nil
}

// interval is the time one event costs.
func (l Limit) interval() time.Duration { return l.Period / time.Duration(l.Rate) }

// window is how far ahead of now the limit lets its state run: a full burst.
func (l Limit) window() time.Duration { return l.interval() * time.Duration(l.Burst) }

// LimitResult is the outcome of a limiter check.
type LimitResult struct {
	Limit Limit
	// Allowed reports whether the requested events were allowed and recorded.
	Allowed bool
	// Remaining is how many more events would be allowed right now.
	Remaining int
	// RetryAfter is how long to wait before the same request would be allowed; 0 if allowed.
	RetryAfter time.Duration
	// ResetAfter is how long until the key is back to a full burst if nothing else happens.
	ResetAfter time.Duration
}

// Limiter is a distributed rate limiter over a JetStream KV bucket, using the generic cell
// rate algorithm (GCRA). Each limited key holds one value, its theoretical arrival time
// (TAT); a request is allowed if it fits within a burst window of that, and the new TAT
// is written with a compare-and-set, so instances sharing the bucket enforce one limit.
// Denied requests write nothing.
//
// Every instance uses its own clock, so clock skew between instances loosens or tightens
// the limit by about the skew.
type Limiter struct {
	*baseKvStore
	ctx    context.Context
	cancel context.CancelFunc
	closed atomic.Bool

	js jetstream.JetStream
	kv jetstream.KeyValue
	// sharedKV is a bucket supplied with WithLimiterKeyValue instead of one this limiter owns.
	sharedKV jetstream.KeyValue

	now func() time.Time

	tracer trace.Tracer
	logger common.Logger
}

// WithLimiterKeyValue makes the limiter keep its state in an existing bucket instead of
// creating its own; the bucket's configuration then applies, so the bucket name, prefix and
// cleanup TTL options are ignored.
func WithLimiterKeyValue(kv jetstream.KeyValue) StoreOption[*Limiter] {
	return func(l *Limiter) error {
		if kv == nil {
			return errors.New("limiter key-value bucket must not be nil")
		}
		l.sharedKV = kv
		return nil
	}
}

// NewLimiter creates a limiter whose state lives in the bucket "limiter_<scope>" (see
// WithScope, WithBucketPrefix, WithBucketName), creating the bucket if needed. Keys expire
// after the cleanup TTL without requests (WithCleanupTTL, default 24h); a limit whose burst
// window is longer than that is rejected by AllowN, as expiry would reset it early.
// Contended updates are retried WithMaxRetryAttempts times, WithRetryWait apart.
func NewLimiter(ctx context.Context, js jetstream.JetStream, tracer trace.Tracer, logger common.Logger, opts ...StoreOption[*Limiter]) (*Limiter, error) {
	l := &Limiter{
		baseKvStore: &baseKvStore{
			scope:            defaultLimiterBucketScope,
			retryWait:        defaultLimiterRetryWait,
			maxRetryAttempts: maxRetryLimiterAttempts,
			cleanupTTL:       defaultCleanupTTL,
		},
		js:     js,
		now:    time.Now,
		tracer: tracer,
		logger: logger,
	}
	l.ctx, l.cancel = context.WithCancel(ctx)
	ok := false
	defer func() {
		if !ok {
			l.cancel()
		}
	}()

	for _, opt := range opts {
		if err := opt(l); err != nil {
			return nil, err
		}
	}
	if l.retryWait < 0 {
		return nil, fmt.Errorf("retry wait must not be negative, got %s", l.retryWait)
	}

	if l.sharedKV != nil {
		status, err := l.sharedKV.Status(l.ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to read limiter bucket '%s': %w", l.sharedKV.Bucket(), err)
		}
		l.kv = l.sharedKV
		l.bucketName = l.sharedKV.Bucket()
		l.cleanupTTL = status.TTL()
		ok = true
		return l, nil
	}

	if l.bucketName == "" {
		l.bucketName = l.defaultBucketName(defaultLimiterBucketPrefix)
	}
	if l.cleanupTTL > 0 && l.cleanupTTL <= 100*time.Millisecond {
		return nil, errors.New("cleanup TTL must be larger than 100ms")
	}

	cfg := jetstream.KeyValueConfig{
		Bucket:      l.bucketName,
		Description: fmt.Sprintf("Distributed rate limiter state for %s", l.scope),
	}
	if l.cleanupTTL > 0 {
		cfg.TTL = l.cleanupTTL
	}
	kv, err := js.CreateKeyValue(l.ctx, cfg)
	if err != nil {
		if !isJSAlreadyExistsError(err) {
			return nil, fmt.Errorf("failed to create/get KV store '%s': %w", l.bucketName, err)
		}
		if kv, err = js.KeyValue(l.ctx, l.bucketName); err != nil {
			return nil, fmt.Errorf("failed to bind to existing KV store '%s': %w", l.bucketName, err)
		}
		// An existing bucket keeps its own TTL; that is the one keys expire with.
		status, err := kv.Status(l.ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to read limiter bucket '%s': %w", l.bucketName, err)
		}
		l.cleanupTTL = status.TTL()
	}
	l.kv = kv
	ok = true
	return l, nil
}

// Allow is AllowN with n = 1.
func (l *Limiter) Allow(ctx context.Context, key string, limit Limit) (*LimitResult, error) {
	return l.AllowN(ctx, key, limit, 1)
}

// AllowN reports whether n events for key fit the limit now, and if so records them. Being
// denied is not an error: the result says so, with RetryAfter set. n must be between 1 and
// limit.Burst.
func (l *Limiter) AllowN(ctx context.Context, key string, limit Limit, n int) (result *LimitResult, err error) {
	if l.closed.Load() {
		return nil, ErrLimiterClosed
	}
	if err := limit.Validate(); err != nil {
		return nil, err
	}
	if n < 1 || n > limit.Burst {
		return nil, fmt.Errorf("%w: n must be between 1 and the burst of %d, got %d", ErrInvalidN, limit.Burst, n)
	}
	window := limit.window()
	if l.cleanupTTL > 0 && window > l.cleanupTTL {
		return nil, fmt.Errorf("%w: burst window %s of %s is longer than the bucket TTL %s, which would reset it early",
			ErrInvalidLimit, window, limit, l.cleanupTTL)
	}

	ctx, span := l.tracer.Start(ctx, fmt.Sprintf("limiter.%s.allow", l.scope),
		trace.WithAttributes(attribute.String("key", key), attribute.Int("n", n), attribute.String("limit", limit.String())))
	defer func() {
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		} else {
			span.SetAttributes(attribute.Bool("allowed", result.Allowed))
		}
		span.End()
	}()

	ctx, stop := l.callContext(ctx)
	defer stop()

	interval := limit.interval()
	increment := interval * time.Duration(n)

	var lastErr error
	for attempt := 1; attempt <= l.maxRetryAttempts; attempt++ {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}

		tat, revision, err := l.getTAT(ctx, key)
		if err != nil {
			return nil, stopped(ctx, err)
		}
		now := l.now().UnixNano()
		if int64(window) > math.MaxInt64-now {
			return nil, fmt.Errorf("%w: burst window %s of %s ends past the largest Unix-nanosecond time",
				ErrInvalidLimit, window, limit)
		}
		if tat < now {
			tat = now
		}
		// The events fit if the state, pushed on by increment, stays within window of now.
		// Compared as distances from now, so a stored time near the int64 limit cannot overflow.
		ahead := tat - now
		if slack := int64(window - increment); ahead > slack {
			return &LimitResult{
				Limit:      limit,
				Allowed:    false,
				Remaining:  remaining(window, ahead, interval),
				RetryAfter: time.Duration(ahead - slack),
				ResetAfter: time.Duration(ahead),
			}, nil
		}
		newTAT := tat + int64(increment) // at most now + window, checked above

		value := []byte(strconv.FormatInt(newTAT, 10))
		if revision == 0 {
			// Create, not Put: first writers racing for a new key must conflict, or all of them
			// would be allowed.
			_, err = l.kv.Create(ctx, key, value)
		} else {
			_, err = l.kv.Update(ctx, key, value, revision)
		}
		if err == nil && l.closed.Load() {
			err = ErrLimiterClosed // the write may have landed, but Close has returned: do not report Allowed
		}
		if err == nil {
			return &LimitResult{
				Limit:      limit,
				Allowed:    true,
				Remaining:  remaining(window, newTAT-now, interval),
				ResetAfter: time.Duration(newTAT - now),
			}, nil
		}
		if errors.Is(err, ErrLimiterClosed) {
			return nil, err
		}
		if !errors.Is(err, jetstream.ErrKeyExists) && !isJSWrongLastSequence(err) {
			return nil, stopped(ctx, fmt.Errorf("limiter update of key '%s' failed: %w", key, err))
		}
		lastErr = err
		if attempt < l.maxRetryAttempts {
			if err := l.sleep(ctx); err != nil {
				return nil, err
			}
		}
	}
	return nil, fmt.Errorf("%w: key '%s' after %d attempts: %w", ErrTooMuchContention, key, l.maxRetryAttempts, lastErr)
}

// remaining is how many events of length interval still fit in window when the state is
// ahead of now by used.
func remaining(window time.Duration, used int64, interval time.Duration) int {
	if used < 0 {
		used = 0
	}
	free := int64(window) - used
	if free <= 0 {
		return 0
	}
	return int(free / int64(interval))
}

// Reset forgets the recorded events of key, so it starts again with a full burst.
func (l *Limiter) Reset(ctx context.Context, key string) error {
	if l.closed.Load() {
		return ErrLimiterClosed
	}
	ctx, stop := l.callContext(ctx)
	defer stop()
	if err := l.kv.Purge(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return stopped(ctx, fmt.Errorf("failed to reset limiter key '%s': %w", key, err))
	}
	return nil
}

// Close stops the limiter: later calls return ErrLimiterClosed, and calls in progress stop
// waiting on the bucket and return it too. A call whose write lands just as Close runs may
// have recorded its events, but it does not report them as allowed. The state in the bucket
// is kept.
func (l *Limiter) Close() {
	l.closed.Store(true)
	l.cancel()
}

// DeleteBucket closes the limiter and deletes its bucket, with the state of every key.
// With WithLimiterKeyValue the bucket is not this limiter's, so it is left alone.
func (l *Limiter) DeleteBucket(ctx context.Context) error {
	l.Close()
	if l.sharedKV != nil {
		return errors.New("limiter uses a shared bucket; delete it where it was created")
	}
	if err := l.js.DeleteKeyValue(ctx, l.bucketName); err != nil {
		return fmt.Errorf("failed to delete limiter bucket '%s': %w", l.bucketName, err)
	}
	return nil
}

func (l *Limiter) Scope() string  { return l.scope }
func (l *Limiter) Bucket() string { return l.bucketName }

// callContext returns ctx, ended with cause ErrLimiterClosed when the limiter closes, so Close
// interrupts calls blocked on the bucket.
func (l *Limiter) callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	stopAfter := context.AfterFunc(l.ctx, func() { cancel(ErrLimiterClosed) })
	return ctx, func() {
		stopAfter()
		cancel(nil)
	}
}

// stopped returns why ctx ended if it has, so a bucket call cut short by Close or by the
// caller reports that, not the transport error it caused; otherwise err.
func stopped(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func (l *Limiter) sleep(ctx context.Context) error {
	timer := time.NewTimer(l.retryWait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// getTAT returns the key's theoretical arrival time in Unix nanoseconds and its revision;
// 0 and 0 for a key with no state.
func (l *Limiter) getTAT(ctx context.Context, key string) (int64, uint64, error) {
	entry, err := l.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("failed to read limiter key '%s': %w", key, err)
	}
	tat, err := strconv.ParseInt(string(entry.Value()), 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("limiter key '%s' holds an invalid value: %w", key, err)
	}
	return tat, entry.Revision(), nil
}
