package coordination

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"github.com/rs/xid"
	"github.com/uptrace/opentelemetry-go-extra/otelzap"
	"go.uber.org/zap"
)

var (
	ErrLockHeld               = errors.New("lock already held by this instance")
	ErrLockLost               = errors.New("lock ownership lost or expired")
	ErrPotentialDeadlock      = errors.New("potential deadlock detected: lock held too long")
	ErrKvBucketNoTTL          = errors.New("KV bucket must have a positive TTL to ensure eventual lock release")
	ErrLockAlreadyHeldByOther = errors.New("lock already held by another instance")
	ErrMaxRetriesExceeded     = errors.New("max retry attempts exceeded")
)

type Mutex struct {
	renewalCtx    context.Context    // Context for the renewal goroutine
	cancelRenewal context.CancelFunc // Function to cancel the renewal goroutine
	renewalWG     sync.WaitGroup

	kv              jetstream.KeyValue
	kvTTL           time.Duration
	key             string
	id              []byte
	idString        string
	renewalInterval time.Duration
	maxRetries      int           // Maximum number of retry attempts (0 = unlimited)
	maxLockDuration time.Duration // Maximum duration a lock can be held
	lockAcquiredAt  time.Time     // When the lock was acquired
	deadlockCheck   *time.Timer   // Timer for deadlock detection, or for the end of a fixed lease

	mu           sync.Mutex // Protects acquired, lockRevision, leaseUntil, cancelRenewal, deadlockCheck, lockAcquiredAt
	acquired     bool
	lockRevision uint64
	// leaseUntil is the latest time this instance may assume the key is still its own: the
	// start of the last successful write plus the TTL that write carries. Past it, the key
	// may have expired on the server and been taken by another instance.
	leaseUntil time.Time

	logger common.Logger
}

// NewMutex creates a new distributed mutex.
//
//	kv: The NATS JetStream KeyValue store to use for the lock.
//	key: The unique identifier for this lock in the KV store.
//	renewalInterval: How often the lock should attempt to renew its lease. Must be > 0.
//	maxRetries: How many times Lock may lose the race for a lock it saw released to another instance,
//	            and how many attempts Unlock makes on revision conflicts (0 for unlimited). Waiting while
//	            the lock is held does not count; bound it with the context passed to Lock.
//	maxLockDuration: The maximum time an instance can hold the lock. If exceeded, a deadlock warning is logged.
//	                 A value of 0 means no maximum duration check.
//	logger: A logger instance for mutex operations.
func NewMutex(kv jetstream.KeyValue, key string, renewalInterval time.Duration, maxRetries int, maxLockDuration time.Duration, logger common.Logger) (*Mutex, error) {
	ctx := context.Background()

	if renewalInterval <= 0 {
		renewalInterval = 10 * time.Second // Default renewal interval
	}

	if maxRetries < 0 {
		maxRetries = 0 // Unlimited retries
	}
	if maxLockDuration < 0 {
		maxLockDuration = 0 // No max duration
	}

	st, err := kv.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get KV bucket status for key '%s': %w", key, err)
	}
	ttl := st.TTL()
	if ttl <= 0 {
		logger.Ctx(ctx).Sugar().Warnf(
			"KV bucket for key '%s' has no TTL; crashed holders may never release this lock", key,
		)
		return nil, ErrKvBucketNoTTL
	}

	id := xid.New()
	return &Mutex{
		kv:              kv,
		kvTTL:           ttl,
		key:             key,
		id:              id.Bytes(),
		idString:        id.String(),
		renewalInterval: renewalInterval,
		maxRetries:      maxRetries,
		maxLockDuration: maxLockDuration,
		logger:          logger,
	}, nil
}

// TryLock attempts to acquire the lock immediately without waiting.
//
// With ttl > 0 the key is created with that per-key TTL (the bucket needs LimitMarkerTTL,
// NATS 2.11+) and the lock is a fixed lease: it is not renewed, and this instance stops
// considering it held once ttl has elapsed, by which time the server expires the key.
// With ttl <= 0 the lease follows the bucket TTL and is renewed in the background.
//
// Returns ErrLockHeld if this instance already holds the lock.
// Returns ErrLockAlreadyHeldByOther if another instance holds the lock.
// Returns other errors for NATS-related issues.
func (m *Mutex) TryLock(ctx context.Context, ttl time.Duration) error {
	m.mu.Lock()
	if m.acquired {
		m.mu.Unlock()
		return ErrLockHeld
	}
	m.mu.Unlock()

	var opts []jetstream.KVCreateOpt
	if ttl > 0 {
		opts = append(opts, jetstream.KeyTTL(ttl))
	}

	// The server starts the key's TTL when it stores it, which is after start, so a lease
	// measured from start always ends locally before the key expires.
	start := time.Now()
	rev, err := m.kv.Create(ctx, m.key, m.id, opts...)
	if err != nil {
		// Contention
		if errors.Is(err, jetstream.ErrKeyExists) {
			return ErrLockAlreadyHeldByOther
		}
		return fmt.Errorf("nats kv create failed during TryLock: %w", err)
	}
	l := m.logger.Ctx(ctx).Sugar()
	l.Debugf("TryLock acquired for key '%s' with revision %d (instance %s). TTL: %s", m.key, rev, m.idString, ttl)

	m.mu.Lock()
	defer m.mu.Unlock() // Use defer for immediate unlock

	m.acquired = true
	m.lockRevision = rev
	m.lockAcquiredAt = start

	if ttl > 0 {
		m.startFixedLease(start.Add(ttl))
		return nil
	}
	m.leaseUntil = start.Add(m.kvTTL)
	m.setupRenewalAndDeadlockCheck()
	return nil
}

// startFixedLease arms a timer that ends ownership at until; nothing is renewed.
// Assumes m.mu is locked by the caller.
func (m *Mutex) startFixedLease(until time.Time) {
	m.stopRenewalAndDeadlockCheck()
	m.leaseUntil = until
	m.deadlockCheck = time.AfterFunc(time.Until(until), func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.expireLeaseLocked()
	})
}

// expireLeaseLocked drops ownership if the lease has run out, and reports whether the lock
// is still held. Assumes m.mu is locked by the caller.
func (m *Mutex) expireLeaseLocked() bool {
	if !m.acquired {
		return false
	}
	if time.Now().Before(m.leaseUntil) {
		return true
	}
	m.logger.Ctx(context.Background()).Sugar().Warnf(
		"Lease for key '%s' (instance %s) ran out at %s; no longer considering the lock held",
		m.key, m.idString, m.leaseUntil.Format(time.RFC3339Nano))
	m.stopRenewalAndDeadlockCheck()
	m.acquired = false
	m.lockRevision = 0
	return false
}

// Lock acquires the lock, waiting while another instance holds it. It watches the key to
// try again as soon as the holder releases it, and also tries again at intervals growing
// to about 2s (with jitter), as a key that expires with the bucket TTL is removed without
// notifying watchers.
//
// Waiting while the lock is held is bounded only by ctx. maxRetries limits how many times
// Lock may lose the race for a released lock to another instance. Only a release Lock saw
// on the watch (a delete or purge, or the key found absent) counts: a lock that expired
// silently and was taken by another instance before Lock's next poll looks like a lock still
// held, so losing it is not counted.
//
// Returns ErrLockHeld if this instance already holds the lock.
// Returns ErrMaxRetriesExceeded once maxRetries races for a lock seen released have been lost.
// Returns the cause of ctx (such as context.Canceled or context.DeadlineExceeded) if ctx ends.
func (m *Mutex) Lock(ctx context.Context) error {
	m.logger.Ctx(ctx).Debug("starting lock acquisition attempt")
	m.mu.Lock()
	if m.acquired {
		m.mu.Unlock()
		return ErrLockHeld
	}
	m.mu.Unlock()

	l := m.logger.Ctx(ctx).Sugar()

	backoff := time.Millisecond * 50
	maxBackoff := time.Second * 2

	attempts := 0
	lostRaces := 0
	// afterRelease is set when this attempt follows a release seen on the watch, so losing it
	// means another instance took the lock first.
	afterRelease := false

	for {
		if cause := context.Cause(ctx); cause != nil {
			l.Debugf("Lock acquisition cancelled or timed out for key '%s' (instance %s): %v", m.key, m.idString, cause)
			return cause
		}
		attempts++

		start := time.Now()
		rev, err := m.kv.Create(ctx, m.key, m.id)
		if err == nil {
			l.Debugf("Lock acquired for key '%s' with revision %d after %d attempts (instance %s)", m.key, rev, attempts, m.idString)
			m.mu.Lock()
			defer m.mu.Unlock()
			m.acquired = true
			m.lockRevision = rev
			m.lockAcquiredAt = start
			m.leaseUntil = start.Add(m.kvTTL)
			m.setupRenewalAndDeadlockCheck()
			return nil
		}

		if ctxErr := context.Cause(ctx); ctxErr != nil {
			l.Warnf("Lock context cancelled or timed out for key '%s' during create attempt: %v", m.key, ctxErr)
			return ctxErr
		}

		if !errors.Is(err, jetstream.ErrKeyExists) {
			l.Errorf("Failed to attempt lock creation for key '%s' (instance %s): %v", m.key, m.idString, err)
			return fmt.Errorf("nats kv create failed: %w", err)
		}

		if afterRelease {
			lostRaces++
			if m.maxRetries > 0 && lostRaces >= m.maxRetries {
				l.Warnf("Lock acquisition for key '%s' lost the released lock %d times (instance %s)", m.key, lostRaces, m.idString)
				return ErrMaxRetriesExceeded
			}
		}

		backoff = minDuration(backoff*2, maxBackoff)
		// The package-level generator is safe for concurrent Lock calls on one instance.
		jitter := time.Duration(float64(backoff) * (rand.Float64()*0.4 - 0.2))
		pollAfter := backoff + jitter
		if pollAfter <= 0 {
			pollAfter = time.Millisecond * 10 // Ensure a minimum delay
		}

		afterRelease, err = m.waitForRelease(ctx, l, pollAfter)
		if err != nil {
			return err
		}
		if !afterRelease {
			l.Debugf("Lock key '%s' still held after %v, trying again (attempt %d, instance %s)",
				m.key, pollAfter, attempts, m.idString)
		}
	}
}

// waitForRelease watches the lock key after a failed Create until the key is deleted or
// purged, or found absent (released: try again at once), or until pollAfter has passed
// (try again in case the key expired silently). The holder's renewals do not end the
// wait. It stops its watcher before returning, so contended Lock calls do not pile up
// deferred stops or live watchers across attempts.
func (m *Mutex) waitForRelease(ctx context.Context, l otelzap.SugaredLoggerWithCtx, pollAfter time.Duration) (released bool, err error) {
	l.Debugf("Lock key '%s' exists, starting watch (instance %s)", m.key, m.idString)
	watcher, watchErr := m.kv.Watch(ctx, m.key)
	if watchErr != nil {
		l.Errorf("Failed to create watcher for key '%s' (instance %s): %v", m.key, m.idString, watchErr)
		// Check context error before returning the watch error
		if ctxErr := context.Cause(ctx); ctxErr != nil {
			return false, ctxErr
		}
		return false, fmt.Errorf("nats kv watch failed: %w", watchErr)
	}
	defer func() {
		stopErr := watcher.Stop()
		// A watch started with ctx is torn down with it, so stop errors after ctx ends are
		// expected.
		if stopErr != nil && ctx.Err() == nil &&
			!errors.Is(stopErr, nats.ErrTimeout) &&
			!errors.Is(stopErr, context.Canceled) &&
			!errors.Is(stopErr, context.DeadlineExceeded) {
			l.Warnf("Unexpected error stopping watcher for key '%s' (instance %s): %v", m.key, m.idString, stopErr)
		}
	}()

	timer := time.NewTimer(pollAfter)
	defer timer.Stop()

	updates := watcher.Updates()
	seenValue := false
	for {
		select {
		case <-ctx.Done():
			cause := context.Cause(ctx)
			l.Debugf("Lock attempt cancelled or timed out while watching key '%s' (instance %s): %v", m.key, m.idString, cause)
			return false, cause
		case <-timer.C:
			return false, nil
		case update, ok := <-updates:
			switch {
			case !ok:
				// The watch ended early; fall back to the poll timer.
				l.Warnf("Watcher channel closed unexpectedly for key '%s' (instance %s)", m.key, m.idString)
				updates = nil
			case update == nil:
				// End of the initial values: with none, the key is already gone.
				if !seenValue {
					l.Debugf("Watched key '%s' is absent, attempting lock again (instance %s)", m.key, m.idString)
					return true, nil
				}
			case update.Operation() == jetstream.KeyValueDelete || update.Operation() == jetstream.KeyValuePurge:
				l.Debugf("Watched key '%s' deleted or purged (Op: %s), attempting lock again (instance %s)", m.key, update.Operation(), m.idString)
				return true, nil
			default:
				// The current holder's value, or a renewal of it: keep waiting.
				seenValue = true
			}
		}
	}
}

// Unlock releases the acquired lock.
// It stops lease renewal, then deletes the key if it still holds this instance's ID,
// retrying on revision conflicts up to maxRetries times (0 = until ctx is done).
// After Unlock returns, this instance no longer considers the lock held, whatever the result.
// Returns nil if the key was deleted or was already gone.
// Returns ErrLockLost if another instance owns the key.
// Returns an error wrapping ErrMaxRetriesExceeded, a context error, or the NATS error
// if the key could not be deleted; it then expires through the bucket TTL.
func (m *Mutex) Unlock(ctx context.Context) error {
	m.mu.Lock()
	if !m.acquired {
		m.mu.Unlock()
		return nil // Not acquired, nothing to unlock
	}
	// Clean up internal state before attempting NATS delete
	if m.deadlockCheck != nil {
		m.deadlockCheck.Stop()
		m.deadlockCheck = nil
	}

	if m.cancelRenewal != nil {
		m.cancelRenewal()
		m.cancelRenewal = nil // Mark as cancelled
	}

	// Store current state for NATS call, then unlock mutex
	currentRevision := m.lockRevision
	m.mu.Unlock()

	l := m.logger.Ctx(ctx)
	l.Sugar().Debugf("Attempting to unlock key '%s' (instance %s, rev %d)", m.key, m.idString, currentRevision)

	done := make(chan struct{})
	go func() { m.renewalWG.Wait(); close(done) }()

	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
		// best-effort; don't block forever
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Renewal has been stopped above, so from here on this instance no longer maintains the
	// lease. Whatever the outcome of the delete, local state must say "not held": if the
	// delete fails, the key expires through the bucket TTL.
	defer func() {
		m.acquired = false
		m.lockRevision = 0
	}()

	// maxRetries == 0 means unlimited, as for Lock; the loop is then bounded by ctx.
	backoff := 10 * time.Millisecond
	var lastErr error
	for attempt := 1; m.maxRetries == 0 || attempt <= m.maxRetries; attempt++ {
		if ctxErr := context.Cause(ctx); ctxErr != nil {
			return fmt.Errorf("unlock of key '%s' interrupted after %d attempts: %w", m.key, attempt-1, ctxErr)
		}

		entry, getErr := m.kv.Get(ctx, m.key)
		if getErr != nil {
			if errors.Is(getErr, jetstream.ErrKeyNotFound) {
				l.Sugar().Debugf("Unlock for key '%s' found it already gone (instance %s)", m.key, m.idString)
				return nil
			}
			l.Error("failed get mutex key before delete", zap.Error(getErr))
			return fmt.Errorf("unlock of key '%s': get failed: %w", m.key, getErr)
		}

		if !bytes.Equal(entry.Value(), m.id) {
			l.Warn("unlock: lock is owned by another instance", zap.String("key", m.key), zap.String("id", m.idString))
			return ErrLockLost
		}

		err := m.kv.Delete(ctx, m.key, jetstream.LastRevision(entry.Revision()))
		if err == nil {
			l.Sugar().Debugf("successfully unlocked key '%s' (instance %s)", m.key, m.idString)
			return nil
		}
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			l.Sugar().Debugf("Unlock for key '%s' found it already deleted or expired (instance %s)", m.key, m.idString)
			return nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) && !isJSWrongLastSequence(err) {
			l.Error("failed delete mutex key", zap.Error(err))
			return fmt.Errorf("unlock of key '%s': delete failed: %w", m.key, err)
		}

		// Revision moved between Get and Delete (e.g. a renewal that was already in flight):
		// re-read and try again.
		lastErr = err
		l.Warn("unlock failed, wrong last revision; retrying",
			zap.Error(err),
			zap.String("key", m.key),
			zap.String("id", m.idString),
			zap.Uint64("revision.current", currentRevision),
			zap.Uint64("revision.entry", entry.Revision()),
			zap.Int("attempt", attempt),
		)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = minDuration(backoff*2, 500*time.Millisecond)
	}

	return fmt.Errorf("unlock of key '%s' failed after %d attempts: %w", m.key, m.maxRetries, errors.Join(ErrMaxRetriesExceeded, lastErr))
}

func (m *Mutex) CancelRenewal() error {
	m.mu.Lock()
	if m.cancelRenewal != nil {
		m.cancelRenewal()
		m.cancelRenewal = nil
	}
	m.mu.Unlock()
	return nil
}

// startRenewal is a goroutine that periodically attempts to renew the lock lease.
// It stops if its context is cancelled or if the lock is no longer marked as acquired by this instance.
func (m *Mutex) startRenewal(ctx context.Context) {
	l := m.logger.Ctx(ctx).Sugar()
	l.Debugf("startRenewal goroutine for key '%s' (instance %s) started", m.key, m.idString)

	// Determine the effective renewal tick duration. It should be significantly less than KV TTL.
	renewalTickDuration := m.renewalInterval / 3
	if renewalTickDuration <= 0 {
		renewalTickDuration = time.Second // Minimum tick duration
	}

	// Ensure renewal attempts are frequent enough relative to KV TTL
	if m.kvTTL > 0 {
		if d := m.kvTTL / 3; d > 0 && d < renewalTickDuration {
			renewalTickDuration = d
		}
	}
	ticker := time.NewTicker(renewalTickDuration)
	defer ticker.Stop()

	l.Debugf("Lock renewal routine (key '%s', instance %s) active (effective interval: %v, KV TTL: %v)", m.key, m.idString, renewalTickDuration, m.kvTTL)

	for {
		select {
		case <-ctx.Done():
			l.Debugf("Renewal routine for key '%s' (instance %s) stopping due to context cancellation: %v", m.key, m.idString, context.Cause(ctx))
			m.mu.Lock()
			// The `handlePotentialDeadlock` or `Unlock` would have already set acquired=false.
			// This is a final cleanup for this goroutine.
			m.cancelRenewal = nil // Ensure we don't try to cancel an already cancelled context again
			m.mu.Unlock()
			return
		case <-ticker.C:
			m.mu.Lock()
			if !m.expireLeaseLocked() {
				m.mu.Unlock()
				l.Warnf("Renewal routine for key '%s' (instance %s) stopping: lock no longer held.", m.key, m.idString)
				return
			}
			currentRevision := m.lockRevision
			ownerID := m.id
			leaseUntil := m.leaseUntil
			m.mu.Unlock() // Unlock before NATS call

			l.Debugf("Renewing lock for key '%s' with revision %d (instance %s)", m.key, currentRevision, m.idString)
			// A renewal that only completes after the lease ran out cannot be trusted, so the
			// call is bounded by the lease.
			attemptStart := time.Now()
			updateCtx, cancelUpdate := context.WithDeadline(ctx, leaseUntil)
			newRev, err := m.kv.Update(updateCtx, m.key, ownerID, currentRevision)
			cancelUpdate()
			m.mu.Lock() // Re-lock to update state

			if !m.acquired {
				m.mu.Unlock()
				l.Warnf("Renewal routine for key '%s' (instance %s) stopping: lock no longer marked as acquired after NATS update attempt.", m.key, m.idString)
				return
			}

			if err == nil {
				m.lockRevision = newRev
				// The update replaced the key, which now expires through the bucket TTL.
				m.leaseUntil = attemptStart.Add(m.kvTTL)
				if newRev != currentRevision {
					l.Debugf("Lock successfully renewed for key '%s', new revision %d (instance %s)", m.key, newRev, m.idString)
				} else {
					l.Debugf("Lock renewal for key '%s' returned same revision %d (instance %s)", m.key, newRev, m.idString)
				}
				m.mu.Unlock()
				continue
			} else {
				if renewalErrCtx := context.Cause(ctx); renewalErrCtx != nil {
					l.Warnf("Renewal context for key '%s' cancelled during update attempt (instance %s): %v. Stopping renewal.", m.key, m.idString, renewalErrCtx)
					m.acquired = false
					if m.cancelRenewal != nil {
						m.cancelRenewal()
						m.cancelRenewal = nil
					}
					m.mu.Unlock()
					return
				}
				// A revision conflict means another writer (or a delete) moved the key on, so
				// the lock is lost. nats.go reports it as ErrKeyExists today; check the server's
				// wrong-last-sequence code too, as Unlock does, so this never depends on that mapping.
				if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyExists) || isJSWrongLastSequence(err) {
					errMsg := "key not found"
					if !errors.Is(err, jetstream.ErrKeyNotFound) {
						errMsg = "revision mismatch"
					}
					l.Warnf("Renewal failed for key '%s': Lock lost (%s on update from %d, instance %s). Stopping renewal.", m.key, errMsg, currentRevision, m.idString)
					m.acquired = false
					if m.cancelRenewal != nil {
						m.cancelRenewal()
						m.cancelRenewal = nil
					}
					m.mu.Unlock()
					return
				} else if !m.expireLeaseLocked() {
					l.Warnf("Renewal for key '%s' failed (revision %d, instance %s): %v. The lease has run out; stopping renewal.", m.key, currentRevision, m.idString, err)
					m.mu.Unlock()
					return
				} else {
					l.Warnf("Renewal for key '%s' failed with NATS error (revision %d, instance %s): %v. Will retry on next tick.", m.key, currentRevision, m.idString, err)
				}
			}
			m.mu.Unlock()
		}
	}
}

// IsAcquired returns true if this Mutex instance currently holds the lock: it acquired it
// and its lease has not run out.
func (m *Mutex) IsAcquired() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.expireLeaseLocked()
}

// GetLockOwnerID returns the unique ID of this mutex instance.
func (m *Mutex) GetLockOwnerID() []byte {
	return m.id
}

// setupRenewalAndDeadlockCheck is a helper to encapsulate the common logic for starting
// the renewal goroutine and the deadlock detection timer.
// Assumes m.mu is locked by the caller.
func (m *Mutex) setupRenewalAndDeadlockCheck() {
	m.stopRenewalAndDeadlockCheck()

	if m.maxLockDuration > 0 {
		m.deadlockCheck = time.AfterFunc(m.maxLockDuration, func() {
			m.handlePotentialDeadlock(context.Background()) // Use background context for async timer callback
		})
	}

	// Use context.Background() for the renewal routine's root context.
	// Its lifetime is tied to the mutex itself, not a single API call.
	m.renewalCtx, m.cancelRenewal = context.WithCancel(context.Background())
	m.renewalWG.Add(1)
	go func() {
		defer m.renewalWG.Done()
		m.startRenewal(m.renewalCtx)
	}()
}

// stopRenewalAndDeadlockCheck stops the renewal goroutine and the deadlock/lease timer, if any.
// Assumes m.mu is locked by the caller.
func (m *Mutex) stopRenewalAndDeadlockCheck() {
	if m.deadlockCheck != nil {
		m.deadlockCheck.Stop()
		m.deadlockCheck = nil
	}
	if m.cancelRenewal != nil {
		m.cancelRenewal()
		m.cancelRenewal = nil
	}
}

// handlePotentialDeadlock is called if the maxLockDuration is exceeded.
// It logs a warning and cancels the renewal context, effectively causing the lock to expire
// once the KV TTL is reached (if not renewed in time).
// This is a safer default than immediately forcing an unlock, which could lead to race conditions.
func (m *Mutex) handlePotentialDeadlock(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.acquired {
		return
	}

	lockHeldDuration := time.Since(m.lockAcquiredAt)
	l := m.logger.Ctx(ctx).Sugar()

	l.Warnf("Potential deadlock detected: Lock '%s' (instance %s) held for %v (exceeds max duration of %v). Cancelling renewal to allow lock to expire.",
		m.key, m.idString, lockHeldDuration, m.maxLockDuration)

	if m.cancelRenewal != nil {
		m.cancelRenewal()
		m.cancelRenewal = nil // Indicate it's been cancelled
	}
	m.acquired = false // Mark as lost from this instance's perspective
	m.lockRevision = 0
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
