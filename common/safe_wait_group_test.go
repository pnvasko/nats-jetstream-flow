package common

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func requireWaitReturns(t *testing.T, wg *SafeWaitGroup) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return")
	}
}

// Observation (arbiter): an extra Done drove the shadow count negative, so the next
// Add(1)+Done skipped the real Done and Wait deadlocked.
func TestSafeWaitGroupExtraDoneIsIgnored(t *testing.T) {
	var wg SafeWaitGroup
	wg.Add(1)
	wg.Done()
	wg.Done() // extra: must be a no-op

	wg.Add(1)
	wg.Done()
	requireWaitReturns(t, &wg)
}

func TestSafeWaitGroupNegativeAddClampsToZero(t *testing.T) {
	var wg SafeWaitGroup
	wg.Add(2)
	require.NotPanics(t, func() { wg.Add(-5) })
	requireWaitReturns(t, &wg)
}

// Observation (arbiter): Add bumped the shadow count before the embedded counter, so a
// concurrent Done could pass the shadow check and panic the embedded WaitGroup.
func TestSafeWaitGroupConcurrentAddDone(t *testing.T) {
	var wg SafeWaitGroup
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := 0; j < 2000; j++ {
				wg.Add(1)
				wg.Done()
				wg.Done() // extra
			}
		}()
	}
	workers.Wait()
	requireWaitReturns(t, &wg)
}
