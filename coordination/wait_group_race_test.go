package coordination

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// beforeWatchKV runs hook right before delegating Watch, to place a write exactly in the
// window between Wait's initial Get and its watcher registration.
type beforeWatchKV struct {
	jetstream.KeyValue
	hook func()
}

func (kv *beforeWatchKV) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if kv.hook != nil {
		kv.hook()
		kv.hook = nil
	}
	return kv.KeyValue.Watch(ctx, keys, opts...)
}

func TestWaitGroupWaitSeesDoneBeforeWatch(t *testing.T) {
	setEnvironment(t, "test.WaitGroupRace")

	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	dwg, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger, WithScope[*WaitGroup](uniqueScope(testScope)))
	require.NoError(t, err)
	defer func() { _ = dwg.Delete(context.Background()) }()

	const group = "race_group"
	require.NoError(t, dwg.Add(tc.ctx, group, 1))

	realKV := dwg.kv
	dwg.kv = &beforeWatchKV{KeyValue: realKV, hook: func() {
		// The final Done lands after Wait has read count=1 but before it watches.
		dwg.kv = realKV
		require.NoError(t, dwg.Done(tc.ctx, group))
	}}

	ctx, cancel := context.WithTimeout(tc.ctx, 3*time.Second)
	defer cancel()
	require.NoError(t, dwg.Wait(ctx, group), "Wait must observe a Done that lands between its Get and its Watch")
}

func TestWaitGroupWaitAfterClose(t *testing.T) {
	setEnvironment(t, "test.WaitGroupClose")

	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	dwg, err := NewWaitGroup(tc.ctx, tc.js, tc.tracer, tc.logger, WithScope[*WaitGroup](uniqueScope(testScope)))
	require.NoError(t, err)
	defer func() { _ = dwg.Delete(context.Background()) }()

	const group = "closed_group"
	require.NoError(t, dwg.Add(tc.ctx, group, 2))

	errCh := make(chan error, 1)
	ctx, cancel := context.WithTimeout(tc.ctx, 3*time.Second)
	defer cancel()
	go func() { errCh <- dwg.Wait(ctx, group) }()

	time.Sleep(200 * time.Millisecond)
	require.NoError(t, dwg.Close(tc.ctx, group))
	require.NoError(t, <-errCh, "Wait must return when the group is closed (purged)")
}
