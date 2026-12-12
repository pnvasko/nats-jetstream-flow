package common

import (
	"github.com/uptrace/uptrace-go/uptrace"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.4.0"
)

func InitOpentelemetry(cfg OtlpConfig) error {
	var options []uptrace.Option
	options = append(options, uptrace.WithDSN(cfg.Dsn()))
	options = append(options, uptrace.WithTracingEnabled(true))
	options = append(options, uptrace.WithLoggingEnabled(true))
	options = append(options, uptrace.WithServiceName(cfg.ServiceName()),
		uptrace.WithDeploymentEnvironment(cfg.Environment()),
		uptrace.WithServiceVersion(cfg.Version()),
	)
	uptrace.ConfigureOpentelemetry(options...)
	var attributes []attribute.KeyValue
	attributes = append(attributes, semconv.FaaSTriggerKey.String(cfg.Key()))
	// W3C Trace Context and Baggage: the format the library already writes into NATS
	// headers, and Uptrace's default. Set it here as well, because ConfigureOpentelemetry
	// leaves the propagator unset when Uptrace is disabled or the DSN is invalid.
	otel.SetTextMapPropagator(newTextMapPropagator())
	return nil
}

func newTextMapPropagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
}
