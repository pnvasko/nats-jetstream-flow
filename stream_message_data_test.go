package nats_jetstream_flow

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/pnvasko/nats-jetstream-flow/flow"
	proto "github.com/pnvasko/nats-jetstream-flow/proto/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// valueData satisfies flow.MessageData with value receivers, so UnmarshalVT only sees a copy.
type valueData struct{ b []byte }

func (v valueData) MarshalVT() ([]byte, error) { return v.b, nil }
func (v valueData) UnmarshalVT(b []byte) error { v.b = b; return nil }

// mapData is a non-pointer reference type satisfying flow.MessageData.
type mapData map[string]string

func (m mapData) MarshalVT() ([]byte, error) { return nil, nil }
func (m mapData) UnmarshalVT([]byte) error   { return nil }

// stubJSMsg is just enough of a jetstream.Msg for LoadNatsMessage.
type stubJSMsg struct {
	jetstream.Msg
	data []byte
}

func (m *stubJSMsg) Data() []byte         { return m.data }
func (m *stubJSMsg) Headers() nats.Header { return nats.Header{DefaultUUIDKey: []string{"stub-1"}} }
func (m *stubJSMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Timestamp: time.Now(), NumDelivered: 1}, nil
}

// ASTRA-19: LoadNatsMessage must return an error, not panic, for message data types it
// cannot allocate, and still work for concrete pointer types.
func TestLoadNatsMessageDataTypes(t *testing.T) {
	payload, err := (&proto.Search{Id: 42}).MarshalVT()
	require.NoError(t, err)
	jsMsg := &stubJSMsg{data: payload}

	load := map[string]func() (flow.Message, error){
		"ValueStruct": func() (flow.Message, error) { return LoadNatsMessage[valueData](jsMsg) },
		"Interface":   func() (flow.Message, error) { return LoadNatsMessage[flow.MessageData](jsMsg) },
		"Map":         func() (flow.Message, error) { return LoadNatsMessage[mapData](jsMsg) },
	}
	for name, fn := range load {
		t.Run(name, func(t *testing.T) {
			require.NotPanics(t, func() {
				_, err := fn()
				require.Error(t, err)
			})
		})
	}

	t.Run("Pointer", func(t *testing.T) {
		msg, err := LoadNatsMessage[*proto.Search](jsMsg)
		require.NoError(t, err)
		require.Equal(t, int32(42), msg.(*Message).Data().(*proto.Search).Id)
	})
}

// ASTRA-19: a StreamSource for an unusable message data type must fail to build.
func TestNewStreamSourceRejectsNonPointerData(t *testing.T) {
	baseCtx, logger, nc, js, err := getJS(t)
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	config, err := NewJetStreamSourceConfig(js, "test_stream_data_type", []string{"test.data_type"},
		[]StreamConfigOption{WithCleanupTtl(5 * time.Minute)},
		[]ConsumerConfigOption{WithDurableName("test_consumer_data_type")})
	require.NoError(t, err)
	tracer := trace.NewNoopTracerProvider().Tracer("test.stream_source.data_type")

	_, err = NewStreamSource[valueData](baseCtx, "data_type_source", js, config, tracer, logger)
	require.Error(t, err)
}
