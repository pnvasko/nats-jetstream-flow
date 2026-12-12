package nats_jetstream_flow

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"
)

func CreateOrUpdateStream(ctx context.Context, js jetstream.JetStream, config StreamConfiguration) (jetstream.Stream, error) {
	streamConfig := jetstream.StreamConfig{
		Name:        config.StreamName(),
		Subjects:    config.Subjects(),
		MaxAge:      config.CleanupTTL(),
		Discard:     config.DiscardPolicy(),
		Retention:   config.RetentionPolicy(),
		Storage:     config.StreamStorageType(),
		Replicas:    config.StreamReplicas(),
		Duplicates:  config.StreamDuplicatesWindow(),
		AllowMsgTTL: config.AllowMsgTTL(),
	}

	if n := config.MaxMsgsPerSubject(); n > 0 {
		streamConfig.MaxMsgsPerSubject = n
		// The server only accepts DiscardNewPerSubject together with DiscardNew.
		if config.DiscardPolicy() == jetstream.DiscardNew {
			streamConfig.DiscardNewPerSubject = config.DiscardPolicyMsgsPerSubject()
		}
	}

	return js.CreateOrUpdateStream(ctx, streamConfig)
}

func CreateOrUpdateConsumer(ctx context.Context, js jetstream.JetStream, config ConsumerConfiguration) (jetstream.Consumer, error) {
	consumerConfig := jetstream.ConsumerConfig{
		Name:           config.ConsumerName(),
		DeliverPolicy:  config.DeliverPolicy(),
		AckPolicy:      config.AckPolicy(),
		AckWait:        config.AckWait(),
		MaxDeliver:     config.MaxDeliver(),
		FilterSubjects: config.FilterSubjects(),
	}

	if config.DurableName() != "" {
		consumerConfig.Durable = config.DurableName()
	} else {
		consumerConfig.InactiveThreshold = config.InactiveThreshold()
	}

	if len(config.BackOff()) > 0 {
		consumerConfig.BackOff = config.BackOff()
	}

	return js.CreateOrUpdateConsumer(ctx, config.StreamName(), consumerConfig)
}
