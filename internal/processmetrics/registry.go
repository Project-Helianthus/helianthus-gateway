package processmetrics

import "expvar"

// Registered shares an already published metric of the same type during package initialization.
func Registered[T expvar.Var](name string, register func(string) T) T {
	if existing, ok := expvar.Get(name).(T); ok {
		return existing
	}
	return register(name)
}
