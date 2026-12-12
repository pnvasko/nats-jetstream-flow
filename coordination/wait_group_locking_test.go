package coordination

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// gatedGroupKV holds Updates of one key until gate is closed.
type gatedGroupKV struct {
	jetstream.KeyValue
	key     string
	gate    chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (kv *gatedGroupKV) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if key == kv.key {
		kv.once.Do(func() { close(kv.entered) })
		<-kv.gate
	}
	return kv.KeyValue.Update(ctx, key, value, revision)
}

// conflictingKV fails every Update with a revision conflict, so Add keeps retrying.
type conflictingKV struct{ jetstream.KeyValue }

func (kv *conflictingKV) Update(context.Context, string, []byte, uint64) (uint64, error) {
	return 0, &jetstream.APIError{Code: 400, ErrorCode: jetstream.JSErrCodeStreamWrongLastSequence}
}

// deletedKeyKV reports every Get as a deleted key.
type deletedKeyKV struct{ jetstream.KeyValue }

func (kv *deletedKeyKV) Get(context.Context, string) (jetstream.KeyValueEntry, error) {
	return nil, jetstream.ErrKeyDeleted
}

// Observation (arbiter): Add held one lock for the whole instance across its network calls
// and retry sleeps, so an Add on one group stalled Adds on every other group.
func TestWaitGroupAddDoesNotBlockOtherGroups(t *testing.T) {
	setEnvironment(t, "test.WaitGroupLocking")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	wg, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger, WithScope[*WaitGroup](uniqueScope("test_wg_locking")))
	require.NoError(t, err)
	defer func() { _ = wg.Delete(context.Background()) }()
	defer wg.Shutdown()

	require.NoError(t, wg.Add(tc.ctx, "slow", 1)) // so the next Add on it is an Update
	kv := &gatedGroupKV{KeyValue: wg.kv, key: "slow", gate: make(chan struct{}), entered: make(chan struct{})}
	wg.kv = kv

	slowDone := make(chan error, 1)
	go func() { slowDone <- wg.Add(tc.ctx, "slow", 1) }()
	<-kv.entered

	otherDone := make(chan error, 1)
	go func() {
		_ = wg.Scope()
		otherDone <- wg.Add(tc.ctx, "other", 1)
	}()
	select {
	case err := <-otherDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		close(kv.gate) // let the held Add finish so cleanup does not hang
		<-slowDone
		<-otherDone
		t.Fatal("Add on one group was blocked by an Add on another group")
	}

	close(kv.gate)
	require.NoError(t, <-slowDone)
	got, _, err := wg.getState(tc.ctx, "slow")
	require.NoError(t, err)
	require.Equal(t, 2, got)
}

// Observation (arbiter): Add's retry sleep ignored the instance's context.
func TestWaitGroupAddRetryEndsOnShutdown(t *testing.T) {
	setEnvironment(t, "test.WaitGroupLocking")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	wg, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger,
		WithScope[*WaitGroup](uniqueScope("test_wg_retry")),
		WithRetryWait[*WaitGroup](5*time.Second),
		WithMaxRetryAttempts[*WaitGroup](2)) // bounds the wait if Shutdown is ignored
	require.NoError(t, err)
	defer func() { _ = wg.Delete(context.Background()) }()
	require.NoError(t, wg.Add(tc.ctx, "group", 1))
	wg.kv = &conflictingKV{KeyValue: wg.kv}

	done := make(chan error, 1)
	go func() { done <- wg.Add(context.Background(), "group", 1) }()
	time.Sleep(100 * time.Millisecond) // into the retry sleep
	wg.Shutdown()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Add kept sleeping after Shutdown")
	}
}

// Observation (arbiter): a deleted group must count as zero, as Wait treats it, not fail.
func TestWaitGroupDeletedGroupIsZero(t *testing.T) {
	setEnvironment(t, "test.WaitGroupLocking")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	wg, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger, WithScope[*WaitGroup](uniqueScope("test_wg_deleted")))
	require.NoError(t, err)
	defer func() { _ = wg.Delete(context.Background()) }()
	defer wg.Shutdown()

	t.Run("RealDelete", func(t *testing.T) {
		require.NoError(t, wg.Add(tc.ctx, "deleted", 2))
		require.NoError(t, wg.kv.Delete(tc.ctx, "deleted"))
		require.NoError(t, wg.Wait(tc.ctx, "deleted"))
		require.NoError(t, wg.Add(tc.ctx, "deleted", 1), "Add after a delete must start again from zero")
		got, _, err := wg.getState(tc.ctx, "deleted")
		require.NoError(t, err)
		require.Equal(t, 1, got)
	})

	t.Run("ErrKeyDeleted", func(t *testing.T) {
		got, rev, err := (&WaitGroup{baseKvStore: wg.baseKvStore, kv: &deletedKeyKV{KeyValue: wg.kv}}).getState(tc.ctx, "deleted")
		require.NoError(t, err)
		require.Zero(t, got)
		require.Zero(t, rev)
	})
}
