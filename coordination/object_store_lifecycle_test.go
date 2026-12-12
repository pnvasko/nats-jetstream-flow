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

// missingBucketKV makes every Watch fail as if the bucket did not exist yet, so Watch keeps
// sleeping between retries.
type missingBucketKV struct {
	jetstream.KeyValue
	watches atomic.Int32
}

func (kv *missingBucketKV) Watch(context.Context, string, ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	kv.watches.Add(1)
	return nil, jetstream.ErrBucketNotFound
}

// Observation (arbiter): the retry sleep ignored the store's own context, so a Watch that
// was waiting to retry only noticed Close after a full retryWait.
func TestObjectStoreRetrySleepEndsOnClose(t *testing.T) {
	setEnvironment(t, "test.ObjectStoreRetrySleep")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	m, err := NewObjectStore[*testMetrics, *testMetricsInput](tc.ctx, tc.js, newTestMetricsFactory, tc.tracer, tc.logger,
		WithScope[*ObjectStore[*testMetrics, *testMetricsInput]](uniqueScope("test_retry_sleep")),
		WithRetryWait[*ObjectStore[*testMetrics, *testMetricsInput]](10*time.Second))
	require.NoError(t, err)
	defer func() { _ = m.DeleteBucket(context.Background()) }()
	kv := &missingBucketKV{KeyValue: m.kv}
	m.kv = kv

	done := make(chan error, 1)
	go func() {
		done <- m.Watch(context.Background(), &LabelParams{Label: "watched"}, func(string, *testMetrics) {})
	}()
	require.Eventually(t, func() bool { return kv.watches.Load() >= 1 }, 5*time.Second, 5*time.Millisecond)

	m.Close()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Watch kept sleeping after the store was closed")
	}
}

// gatedUpdateKV holds every Update until gate is closed, and reports when one is waiting.
type gatedUpdateKV struct {
	jetstream.KeyValue
	gate    chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (kv *gatedUpdateKV) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	kv.once.Do(func() { close(kv.entered) })
	<-kv.gate
	return kv.KeyValue.Update(ctx, key, value, revision)
}

// Observation (arbiter): Delete took the store-wide lock instead of the per-label lock, so it
// could land in the middle of an Update's read-modify-write on the same label, after which
// the Update retried and brought the deleted object back.
func TestObjectStoreDeleteWaitsForUpdateOnLabel(t *testing.T) {
	setEnvironment(t, "test.ObjectStoreDeleteLock")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	m, err := NewObjectStore[*testMetrics, *testMetricsInput](tc.ctx, tc.js, newTestMetricsFactory, tc.tracer, tc.logger,
		WithScope[*ObjectStore[*testMetrics, *testMetricsInput]](uniqueScope("test_delete_lock")),
		WithRetryWait[*ObjectStore[*testMetrics, *testMetricsInput]](10*time.Millisecond))
	require.NoError(t, err)
	defer func() { _ = m.DeleteBucket(context.Background()) }()

	label := &LabelParams{Label: "shared"}
	require.NoError(t, m.Update(tc.ctx, label, &testMetricsInput{counter: 1}))
	realKV := m.kv
	kv := &gatedUpdateKV{KeyValue: realKV, gate: make(chan struct{}), entered: make(chan struct{})}
	m.kv = kv

	updateDone := make(chan error, 1)
	go func() { updateDone <- m.Update(tc.ctx, label, &testMetricsInput{counter: 1}) }()
	<-kv.entered // the Update has read the object and is about to write it

	deleteDone := make(chan error, 1)
	go func() { deleteDone <- m.Delete(tc.ctx, label) }()
	select {
	case err := <-deleteDone:
		t.Fatalf("Delete finished (err=%v) while an Update on the same label was mid-write", err)
	case <-time.After(300 * time.Millisecond):
	}

	close(kv.gate)
	require.NoError(t, <-updateDone)
	require.NoError(t, <-deleteDone)

	_, err = realKV.Get(tc.ctx, "shared")
	require.ErrorIs(t, err, jetstream.ErrKeyNotFound, "the object must stay deleted after the Update that ran first")
}
