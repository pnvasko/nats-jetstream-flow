package coordination

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// On a bucket without a TTL nothing bounds the burst window but Validate, which only checks
// that it fits a time.Duration. Adding it to a Unix-nanosecond time must not wrap.
func TestLimiterTimeArithmeticDoesNotOverflow(t *testing.T) {
	setEnvironment(t, "test.Limiter")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("WindowPastLargestTime", func(t *testing.T) {
		l := newTestLimiter(t, tc, WithCleanupTTL[*Limiter](0))
		newFakeClock().install(l)
		limit := NewLimit(1, time.Duration(math.MaxInt64), 1)
		require.NoError(t, limit.Validate())
		_, err := l.Allow(tc.ctx, "k", limit)
		require.ErrorIs(t, err, ErrInvalidLimit)
	})

	// Guards the comparison: the state is checked as a distance from now, never by adding to it.
	t.Run("StoredTimeNearLargest", func(t *testing.T) {
		l := newTestLimiter(t, tc, WithCleanupTTL[*Limiter](0))
		newFakeClock().install(l)
		_, err := l.kv.Create(tc.ctx, "k", []byte(strconv.FormatInt(math.MaxInt64-int64(time.Millisecond), 10)))
		require.NoError(t, err)
		r, err := l.Allow(tc.ctx, "k", PerSecond(1))
		require.NoError(t, err)
		require.False(t, r.Allowed, "a state far in the future denies: %+v", r)
	})
}
