package common

import (
	"sync"
)

// SafeWaitGroup is a sync.WaitGroup whose counter never goes negative: a Done (or a negative
// Add) beyond the outstanding count is ignored instead of panicking. Wait is the embedded
// sync.WaitGroup's; use Add and Done from SafeWaitGroup, not from the embedded field.
type SafeWaitGroup struct {
	sync.WaitGroup
	mu    sync.Mutex // keeps count and the embedded counter in step
	count int
}

// Add adds delta to the counter. A negative delta larger than the outstanding count only
// brings the counter to zero.
func (wg *SafeWaitGroup) Add(delta int) {
	wg.mu.Lock()
	defer wg.mu.Unlock()
	if wg.count+delta < 0 {
		delta = -wg.count
	}
	if delta == 0 {
		return
	}
	wg.count += delta
	wg.WaitGroup.Add(delta)
}

// Done decrements the counter by one; it is a no-op when the counter is already zero.
func (wg *SafeWaitGroup) Done() {
	wg.Add(-1)
}
