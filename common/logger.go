package common

import (
	"context"
	"github.com/uptrace/opentelemetry-go-extra/otelzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"os"
)

type Logger interface {
	Ctx(context.Context) otelzap.LoggerWithCtx
}

type LibLogger struct {
	*otelzap.Logger
}

func (log *LibLogger) Ctx(ctx context.Context) otelzap.LoggerWithCtx {
	return log.Logger.Ctx(ctx)
}

func (log *LibLogger) OtelZapLogger() *otelzap.Logger {
	return log.Logger
}

func (log *LibLogger) ZapLogger() *zap.Logger {
	return log.Logger.Logger
}

func NewLoggerWithParams(dsn, serviceName, environment, version, key string, debug bool) (*LibLogger, error) {
	cfg := DevOtlpConfig{
		debug:       debug,
		dsn:         dsn,
		serviceName: serviceName,
		environment: environment,
		version:     version,
		key:         key,
	}
	return NewLibLogger(&cfg)
}

func NewLibLogger(cfg OtlpConfig) (*LibLogger, error) {
	zapConf := zap.NewProductionEncoderConfig()
	zapConf.EncodeTime = zapcore.ISO8601TimeEncoder

	var encoder zapcore.Encoder
	var defaultLogLevel zapcore.Level
	if cfg.Debug() {
		zapConf.EncodeLevel = zapcore.CapitalColorLevelEncoder
		encoder = zapcore.NewConsoleEncoder(zapConf)
		defaultLogLevel = zapcore.DebugLevel
	} else {
		encoder = zapcore.NewJSONEncoder(zapConf)
		defaultLogLevel = zapcore.InfoLevel
	}

	cores := []zapcore.Core{
		zapcore.NewCore(encoder, zapcore.AddSync(os.Stdout), defaultLogLevel),
	}
	core := zapcore.NewTee(cores...)

	zapLogger := zap.New(core, zap.AddCaller(), zap.AddStacktrace(zap.ErrorLevel))

	var options []otelzap.Option
	options = append(options, otelzap.WithMinLevel(defaultLogLevel))

	logger := &LibLogger{
		Logger: otelzap.New(zapLogger, options...),
	}
	return logger, nil
}

// ReplaceGlobals installs this logger as the process-wide zap and otelzap logger and
// returns a function that restores the previous ones. NewLibLogger does not do this itself:
// a library constructor should not change logging for the rest of the process. Call it
// once, from main, if the application wants zap.L() and otelzap.L() to log through this
// logger. Libraries that take a logr.Logger (taskq, for example) can be given
// zapr.NewLogger(log.ZapLogger()).
func (log *LibLogger) ReplaceGlobals() (restore func()) {
	restoreZap := zap.ReplaceGlobals(log.ZapLogger())
	restoreOtelZap := otelzap.ReplaceGlobals(log.OtelZapLogger())
	return func() {
		restoreOtelZap()
		restoreZap()
	}
}
