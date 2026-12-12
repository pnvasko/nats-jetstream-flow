package coordination

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// ASTRA-18: a retry count below 1 would leave the update loops with no attempt (and
// WaitGroup.Add with a nil error to format), so the constructors must reject it.
func TestWithMaxRetryAttemptsRejectsNonPositive(t *testing.T) {
	setEnvironment(t, "test.MaxRetryAttempts")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	for _, n := range []int{0, -1} {
		_, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger,
			WithScope[*WaitGroup](uniqueScope("retry_wg")),
			WithMaxRetryAttempts[*WaitGroup](n))
		require.Error(t, err, "WaitGroup must reject %d retry attempts", n)

		_, err = NewObjectStore[*testMetrics, *testMetricsInput](tc.ctx, tc.js, newTestMetricsFactory, tc.tracer, tc.logger,
			WithScope[*ObjectStore[*testMetrics, *testMetricsInput]](uniqueScope("retry_os")),
			WithMaxRetryAttempts[*ObjectStore[*testMetrics, *testMetricsInput]](n))
		require.Error(t, err, "ObjectStore must reject %d retry attempts", n)
	}

	scope := uniqueScope("retry_wg_one")
	wg, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger,
		WithScope[*WaitGroup](scope), WithMaxRetryAttempts[*WaitGroup](1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), wg.bucketName) })
	require.NoError(t, wg.Add(tc.ctx, "one", 1), "a single attempt must be enough without conflicts")
}
