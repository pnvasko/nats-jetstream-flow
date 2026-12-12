package coordination

import "time"

const (
	defaultLimiterBucketPrefix  = "limiter"
	defaultLimiterBucketScope   = "default"
	defaultLimiterGroupIdPrefix = "group"

	defaultLimiterRetryWait = 50 * time.Millisecond
	maxRetryLimiterAttempts = 10

	// Default TTL for inactive keys (time since last write).
	// Must exceed typical quiet gaps for active keys.
	defaultCleanupTTL = 24 * time.Hour

	defaultWaitGroupBucketPrefix = "wait_group"
	defaultWaitGroupScope        = "default"

	defaultSemaphoreBucketPrefix = "semaphore"
	defaultSemaphoreScope        = "default"
	defaultSemaphoreRetryWait    = 50 * time.Millisecond
	maxRetrySemaphoreAttempts    = 10
	// A semaphore lease is renewed every third of its TTL.
	defaultSemaphoreLeaseTTL = 15 * time.Second
	minSemaphoreLeaseTTL     = 300 * time.Millisecond
	// semaphoreCleanupTimeout bounds giving up a place in the queue after Acquire ends.
	semaphoreCleanupTimeout = 5 * time.Second
)
