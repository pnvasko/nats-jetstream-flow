package coordination

import (
	"errors"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"math/rand"
	"sync"
	"time"
)

func getJitter() time.Duration {
	for i := 0; i < defaultMaxRetryAttempts; i++ {
		jitterNanos := 100 + time.Duration(rand.Int63n(int64(defaultMaxProcessingJitter)))
		if jitterNanos > 0 {
			return time.Duration(jitterNanos)
		}
	}
	return 100 + defaultMaxProcessingJitter
}

func isJSConsumerNotFound(err error) bool {
	var apiErr *jetstream.APIError

	ok := errors.As(err, &apiErr)
	if !ok {
		return false
	}
	return apiErr.ErrorCode == jetstream.JSErrCodeConsumerNotFound // || apiErr.ErrorCode == 10058
}

// isBenignWatcherStopError reports whether a KeyWatcher.Stop error only means the watcher
// was already gone: its consumer was removed, its subscription was already closed, or the
// connection was closed.
func isBenignWatcherStopError(err error) bool {
	return isJSConsumerNotFound(err) ||
		errors.Is(err, nats.ErrBadSubscription) ||
		errors.Is(err, nats.ErrConnectionClosed)
}

func isJSAlreadyExistsError(err error) bool {
	var apiErr *jetstream.APIError

	ok := errors.As(err, &apiErr)
	if !ok {
		return false
	}
	return apiErr.ErrorCode == jetstream.JSErrCodeStreamNameInUse // || apiErr.ErrorCode == 10058
}

func isJSWrongLastSequence(err error) bool {
	var apiErr *jetstream.APIError

	ok := errors.As(err, &apiErr)
	if !ok {
		return false
	}
	return apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence
}

// keyedMutex hands out one mutex per key, so work on one key is serialised without
// blocking other keys. Entries are removed once nobody holds or waits for them.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedLock
}

type keyedLock struct {
	sync.Mutex
	refs int
}

// Lock locks key and returns the function that unlocks it.
func (k *keyedMutex) Lock(key string) (unlock func()) {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = make(map[string]*keyedLock)
	}
	l := k.locks[key]
	if l == nil {
		l = &keyedLock{}
		k.locks[key] = l
	}
	l.refs++
	k.mu.Unlock()

	l.Lock()
	return func() {
		l.Unlock()
		k.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(k.locks, key)
		}
		k.mu.Unlock()
	}
}
