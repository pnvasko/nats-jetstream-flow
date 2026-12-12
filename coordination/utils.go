package coordination

import (
	"errors"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"math/rand"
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
