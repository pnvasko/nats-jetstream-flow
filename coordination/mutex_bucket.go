package coordination

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// minLimitMarkerTTL is the shortest time the server keeps limit markers.
const minLimitMarkerTTL = time.Second

// CreateMutexBucket creates the KV bucket for Mutex locks, or opens it if it already
// exists. ttl is the bucket TTL: how long a lock outlives a holder that stopped renewing it.
//
// On NATS 2.11+ the bucket also gets limit markers (LimitMarkerTTL), so the server marks a
// key when it expires. TryLock with a TTL needs them, and a waiting Lock sees an expired
// lock at once instead of on its next poll. On older servers the bucket is created without
// them; Lock and TryLock(ctx, 0) still work.
//
// An existing bucket keeps its own configuration, but must have a TTL (ErrKvBucketNoTTL).
func CreateMutexBucket(ctx context.Context, js jetstream.JetStream, bucket string, ttl time.Duration) (jetstream.KeyValue, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("%w: got %s", ErrKvBucketNoTTL, ttl)
	}
	cfg := jetstream.KeyValueConfig{
		Bucket:         bucket,
		Description:    "Distributed mutex locks",
		TTL:            ttl,
		LimitMarkerTTL: max(ttl, minLimitMarkerTTL),
	}
	kv, err := js.CreateKeyValue(ctx, cfg)
	if errors.Is(err, jetstream.ErrLimitMarkerTTLNotSupported) {
		cfg.LimitMarkerTTL = 0
		kv, err = js.CreateKeyValue(ctx, cfg)
	}
	if err == nil {
		return kv, nil
	}
	if !isJSAlreadyExistsError(err) {
		return nil, fmt.Errorf("failed to create mutex bucket '%s': %w", bucket, err)
	}

	if kv, err = js.KeyValue(ctx, bucket); err != nil {
		return nil, fmt.Errorf("failed to bind to existing mutex bucket '%s': %w", bucket, err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read mutex bucket '%s': %w", bucket, err)
	}
	if status.TTL() <= 0 {
		return nil, fmt.Errorf("%w: existing bucket '%s' has none", ErrKvBucketNoTTL, bucket)
	}
	return kv, nil
}
