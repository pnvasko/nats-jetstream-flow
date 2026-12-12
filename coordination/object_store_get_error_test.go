package coordination

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// failingGetKV makes Get fail with err and records whether anything was written.
type failingGetKV struct {
	jetstream.KeyValue
	err   error
	wrote bool
}

func (kv *failingGetKV) Get(context.Context, string) (jetstream.KeyValueEntry, error) {
	return nil, kv.err
}

func (kv *failingGetKV) Create(ctx context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	kv.wrote = true
	return kv.KeyValue.Create(ctx, key, value, opts...)
}

func (kv *failingGetKV) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	kv.wrote = true
	return kv.KeyValue.Update(ctx, key, value, revision)
}

// ASTRA-2: an unexpected KV Get error must fail the update, not be treated as an empty object.
func TestObjectStoreUpdateGetError(t *testing.T) {
	setEnvironment(t, "test.ObjectStoreGetError")
	tc, err := getJSHelpers(t)
	require.NoError(t, err)
	defer tc.cancel()
	defer tc.nc.Close()

	m, err := NewObjectStore[*testMetrics, *testMetricsInput](tc.ctx, tc.js, newTestMetricsFactory, tc.tracer, tc.logger,
		WithScope[*ObjectStore[*testMetrics, *testMetricsInput]](uniqueScope("test_get_error")))
	require.NoError(t, err)
	defer func() { _ = m.DeleteBucket(context.Background()) }()

	existing := &LabelParams{Label: "existing"}
	require.NoError(t, m.Update(tc.ctx, existing, &testMetricsInput{counter: 5}))

	transient := errors.New("nats: timeout")
	for _, label := range []*LabelParams{existing, {Label: "absent"}} {
		realKV := m.kv
		failing := &failingGetKV{KeyValue: realKV, err: transient}
		m.kv = failing

		err := m.Update(tc.ctx, label, &testMetricsInput{counter: 1})
		m.kv = realKV

		require.ErrorIs(t, err, transient, "label %q: Update must report the Get error", label.Label)
		require.False(t, failing.wrote, "label %q: Update must not write after a failed read", label.Label)
	}

	got, err := m.Read(tc.ctx, existing)
	require.NoError(t, err)
	require.EqualValues(t, 5, got.counter, "the stored value must be unchanged")
}
