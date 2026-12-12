package flow

import "sync"

// Merge forwards the elements of every outlet to one flow, and closes its input once all
// outlets are closed or the merged flow has stopped reading.
func Merge(outlets ...Flow) Flow {
	merged := NewPassThrough()
	var wg sync.WaitGroup
	wg.Add(len(outlets))

	for _, out := range outlets {
		go func(outlet Outlet) {
			defer wg.Done()
			forward(outlet, merged, nil)
		}(out)
	}

	// close the in channel on the last outlet close.
	go func() {
		wg.Wait()
		close(merged.In())
	}()

	return merged
}
