package flow

import "time"

const (
	DefaultPoolSize            = 10
	DefaultPoolSizePerPool     = 100
	defaultSinkAwaitCompletion = 5 * time.Second
)

// poolSizeOrDefault returns n if it is positive, else def.
func poolSizeOrDefault(n, def int) int {
	if n > 0 {
		return n
	}
	return def
}
