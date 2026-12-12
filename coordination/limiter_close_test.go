package coordination

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// blockingGetKV blocks every Get until its ctx ends, and reports that the call has started.
type blockingGetKV struct {
	jetstream.KeyValue
	entered chan struct{}
}

func (kv blockingGetKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	kv.entered <- struct{}{}
	<-ctx.Done()
	return nil, ctx.Err()
}

// closeOnCreateKV closes the limiter as its write goes through, so the write lands but
// Close has returned before AllowN reports.
type closeOnCreateKV struct {
	jetstream.KeyValue
	l *Limiter
}

func (kv closeOnCreateKV) Create(ctx context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	kv.l.Close()
	return kv.KeyValue.Create(context.WithoutCancel(ctx), key, value, opts...)
}

func TestLimiterCloseInterruptsCallsInProgress(t *testing.T) {
	setEnvironment(t, "test.Limiter")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	t.Run("BlockedOnBucket", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		kv := blockingGetKV{KeyValue: l.kv, entered: make(chan struct{}, 1)}
		l.kv = kv
		done := make(chan error, 1)
		go func() {
			_, err := l.Allow(tc.ctx, "k", PerSecond(1))
			done <- err
		}()
		<-kv.entered
		l.Close()
		select {
		case err := <-done:
			require.ErrorIs(t, err, ErrLimiterClosed)
		case <-time.After(5 * time.Second):
			t.Fatal("Allow kept waiting on the bucket after Close")
		}
	})

	t.Run("WriteLandsDuringClose", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		l.kv = closeOnCreateKV{KeyValue: l.kv, l: l}
		r, err := l.Allow(tc.ctx, "k", PerSecond(1))
		require.ErrorIs(t, err, ErrLimiterClosed)
		require.Nil(t, r, "a call that returns after Close must not report Allowed")
	})

	t.Run("CallerCancelStillReportsCallerCause", func(t *testing.T) {
		l := newTestLimiter(t, tc)
		kv := blockingGetKV{KeyValue: l.kv, entered: make(chan struct{}, 1)}
		l.kv = kv
		ctx, cancel := context.WithCancel(tc.ctx)
		done := make(chan error, 1)
		go func() {
			_, err := l.Allow(ctx, "k", PerSecond(1))
			done <- err
		}()
		<-kv.entered
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}
