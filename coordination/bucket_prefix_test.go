package coordination

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// ASTRA-17: WithBucketPrefix must name the bucket "<prefix>_<scope>".
func TestWithBucketPrefixNamesBucket(t *testing.T) {
	setEnvironment(t, "test.BucketPrefix")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("ObjectStore", func(t *testing.T) {
		scope := uniqueScope("prefix_os")
		m, err := NewObjectStore[*testMetrics, *testMetricsInput](tc.ctx, tc.js, newTestMetricsFactory, tc.tracer, tc.logger,
			WithScope[*ObjectStore[*testMetrics, *testMetricsInput]](scope),
			WithBucketPrefix[*ObjectStore[*testMetrics, *testMetricsInput]]("custom"))
		require.NoError(t, err)
		defer func() { _ = m.DeleteBucket(context.Background()) }()

		_, err = tc.js.KeyValue(tc.ctx, "custom_"+scope)
		require.NoError(t, err, "bucket must use the configured prefix")
	})

	t.Run("WaitGroup", func(t *testing.T) {
		scope := uniqueScope("prefix_wg")
		_, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger,
			WithScope[*WaitGroup](scope),
			WithBucketPrefix[*WaitGroup]("custom"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = tc.js.DeleteKeyValue(context.Background(), "custom_"+scope) })

		_, err = tc.js.KeyValue(tc.ctx, "custom_"+scope)
		require.NoError(t, err, "bucket must use the configured prefix")
	})
}
