package common

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Observation (arbiter): NewLoggerWithParams ignored its debug argument and always built a
// debug logger.
func TestNewLoggerWithParamsHonoursDebug(t *testing.T) {
	// NewLibLogger replaces the process-wide zap logger; put the previous one back.
	prev := zap.L()
	t.Cleanup(func() { zap.ReplaceGlobals(prev) })

	for _, debug := range []bool{false, true} {
		logger, err := NewLoggerWithParams("nats://localhost:4222", "svc", "test", "0.1", "key", debug)
		require.NoError(t, err)
		require.Equal(t, debug, logger.ZapLogger().Core().Enabled(zapcore.DebugLevel), "debug=%v", debug)
		require.True(t, logger.ZapLogger().Core().Enabled(zapcore.InfoLevel), "debug=%v", debug)
	}
}
