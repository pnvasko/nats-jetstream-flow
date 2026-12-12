package coordination

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/pnvasko/nats-jetstream-flow/common"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/opentelemetry-go-extra/otelzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// stopErrWatcher stops the real watcher, then reports stopErr.
type stopErrWatcher struct {
	jetstream.KeyWatcher
	stopErr error
}

func (w *stopErrWatcher) Stop() error {
	_ = w.KeyWatcher.Stop()
	return w.stopErr
}

// deadWatcher has an already-closed updates channel and counts Stop calls.
type deadWatcher struct {
	updates chan jetstream.KeyValueEntry
	stops   atomic.Int32
}

func (w *deadWatcher) Context() context.Context                { return context.Background() }
func (w *deadWatcher) Updates() <-chan jetstream.KeyValueEntry { return w.updates }
func (w *deadWatcher) Stop() error                             { w.stops.Add(1); return nil }

// watchKV hands out the scripted watchers first, then real ones wrapped with stopErr.
type watchKV struct {
	jetstream.KeyValue
	mu       sync.Mutex
	scripted []jetstream.KeyWatcher
	stopErr  error
	watches  atomic.Int32
}

// watches counts watchers handed out, only once they exist: cancelling while one is still
// being created would leave nothing to stop.
func (kv *watchKV) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	kv.mu.Lock()
	if len(kv.scripted) > 0 {
		w := kv.scripted[0]
		kv.scripted = kv.scripted[1:]
		kv.mu.Unlock()
		kv.watches.Add(1)
		return w, nil
	}
	kv.mu.Unlock()
	inner, err := kv.KeyValue.Watch(ctx, keys, opts...)
	if err != nil {
		return nil, err
	}
	defer kv.watches.Add(1)
	return &stopErrWatcher{KeyWatcher: inner, stopErr: kv.stopErr}, nil
}

func newWatchTestStore(t *testing.T, tc *TestContext) (*ObjectStore[*testMetrics, *testMetricsInput], *observer.ObservedLogs) {
	t.Helper()
	m, err := NewObjectStore[*testMetrics, *testMetricsInput](tc.ctx, tc.js, newTestMetricsFactory, tc.tracer, tc.logger,
		WithScope[*ObjectStore[*testMetrics, *testMetricsInput]](uniqueScope("test_watch_stop")),
		WithRetryWait[*ObjectStore[*testMetrics, *testMetricsInput]](10*time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.DeleteBucket(context.Background()) })
	core, logs := observer.New(zap.ErrorLevel)
	m.logger = &common.LibLogger{Logger: otelzap.New(zap.New(core))}
	return m, logs
}

// runWatch runs Watch until the watcher has been opened `watches` times, then cancels it.
func runWatch(t *testing.T, m *ObjectStore[*testMetrics, *testMetricsInput], kv *watchKV, watches int32) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Watch(ctx, &LabelParams{Label: "watched"}, func(string, *testMetrics) {}) }()
	require.Eventually(t, func() bool { return kv.watches.Load() >= watches }, 5*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Watch did not return after cancel")
	}
}

// Observation (arbiter): Watch logged a watcher Stop error only when it was the benign
// consumer-not-found case and dropped every real failure.
func TestObjectStoreWatchLogsStopErrors(t *testing.T) {
	setEnvironment(t, "test.ObjectStoreWatchStop")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	cases := []struct {
		name    string
		stopErr error
		logged  bool
	}{
		{"Unexpected", errors.New("stop failed"), true},
		{"ConsumerNotFound", &jetstream.APIError{ErrorCode: jetstream.JSErrCodeConsumerNotFound}, false},
		{"AlreadyUnsubscribed", nats.ErrBadSubscription, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, logs := newWatchTestStore(t, tc)
			kv := &watchKV{KeyValue: m.kv, stopErr: c.stopErr}
			m.kv = kv
			runWatch(t, m, kv, 1)

			stopLogs := logs.FilterMessageSnippet("failed to stop watcher").Len()
			if c.logged {
				require.Equal(t, 1, stopLogs, "an unexpected Stop error must be logged")
			} else {
				require.Zero(t, stopLogs, "a benign Stop error must not be logged")
			}
		})
	}
}

// Observation (arbiter): when a watcher's updates channel closed, Watch replaced it without
// stopping it.
func TestObjectStoreWatchStopsDeadWatcher(t *testing.T) {
	setEnvironment(t, "test.ObjectStoreWatchDead")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	m, _ := newWatchTestStore(t, tc)
	dead := &deadWatcher{updates: make(chan jetstream.KeyValueEntry)}
	close(dead.updates)
	kv := &watchKV{KeyValue: m.kv, scripted: []jetstream.KeyWatcher{dead}}
	m.kv = kv
	runWatch(t, m, kv, 2) // the dead watcher, then its replacement

	require.EqualValues(t, 1, dead.stops.Load(), "the closed watcher must be stopped before it is replaced")
}
