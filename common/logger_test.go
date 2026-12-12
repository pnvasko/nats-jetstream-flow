package common

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uptrace/opentelemetry-go-extra/otelzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Observation (arbiter): NewLoggerWithParams ignored its debug argument and always built a
// debug logger.
func TestNewLoggerWithParamsHonoursDebug(t *testing.T) {
	for _, debug := range []bool{false, true} {
		logger, err := NewLoggerWithParams("nats://localhost:4222", "svc", "test", "0.1", "key", debug)
		require.NoError(t, err)
		require.Equal(t, debug, logger.ZapLogger().Core().Enabled(zapcore.DebugLevel), "debug=%v", debug)
		require.True(t, logger.ZapLogger().Core().Enabled(zapcore.InfoLevel), "debug=%v", debug)
	}
}

// Observation (arbiter): NewLibLogger replaced the process-wide zap, otelzap and taskq
// loggers as a side effect. It must leave them alone; ReplaceGlobals does it on request.
func TestNewLibLoggerLeavesGlobalsAlone(t *testing.T) {
	prevZap, prevOtelZap := zap.L(), otelzap.L()

	logger, err := NewLoggerWithParams("nats://localhost:4222", "svc", "test", "0.1", "key", false)
	require.NoError(t, err)
	require.Same(t, prevZap, zap.L(), "NewLibLogger must not replace the global zap logger")
	require.Same(t, prevOtelZap, otelzap.L(), "NewLibLogger must not replace the global otelzap logger")

	restore := logger.ReplaceGlobals()
	require.Same(t, logger.ZapLogger(), zap.L())
	require.Same(t, logger.OtelZapLogger(), otelzap.L())

	restore()
	require.Same(t, prevZap, zap.L())
	require.Same(t, prevOtelZap, otelzap.L())
}
