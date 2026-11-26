package failpoint

// Execute executes the failpoint for key in the registry of src, if registered and configured. For a
// key with a scope, a failpoint registered for the unscoped key applies when none is registered
// for the scope.
// It returns the configured value and whether the failpoint fired. A failpoint configured with On
// returns the zero value of T and true.
//
// A nil Source or a Source without a registry, such as one in a build that disables failpoints, has
// no failpoints.
func Execute[T any](src Source, key Key[T]) (T, bool) {
	var zero T
	if src == nil {
		return zero, false
	}
	registry := src.Failpoints()
	if registry == nil || !registry.MayFire() {
		return zero, false
	}
	if fp, ok := registry.lookup(key.id()); ok {
		typed, ok := fp.(*Failpoint[T])
		if !ok {
			// A failpoint of another type, registered under the name of the key, can't have been
			// configured for this call site.
			return zero, false
		}
		value, set, _ := typed.execute(nil)
		return value, set
	}
	return executeFallback(registry, key)
}

// executeFallback returns the error that the active fallback of registry injects for key, which
// has no failpoint registered, if T is error.
func executeFallback[T any](registry *Registry, key Key[T]) (value T, set bool) {
	errorKey, isError := any(key).(Key[error])
	if !isError {
		return value, false
	}
	fallback := registry.ActiveFallback()
	if fallback == nil {
		return value, false
	}
	err := fallback.Error(errorKey)
	if err == nil {
		return value, false
	}
	// T is error, as checked above.
	value, set = any(err).(T)
	return value, set
}

// Result is the outcome of ExecuteInOrder.
type Result[T any] struct {
	// Value is the value that the failpoint set. It is the zero value unless Set.
	Value T
	// Set reports whether the failpoint set Value.
	Set bool
	// Fired reports whether a failpoint fired with any action, including one that paused, blocked
	// and was released, or called back. A failpoint without an action or skipped by its Trigger
	// did not fire.
	Fired bool
}

// ExecuteOptions configures ExecuteInOrder.
type ExecuteOptions struct {
	// Arg is passed to the callback of a failpoint configured with CallWithArg, for example the
	// request that the call site is about to handle.
	Arg any
	// FallbackKey is passed to the active Fallback if no failpoint is registered for any of keys.
	// An empty name skips the fallback.
	FallbackKey Key[error]
}

// ExecuteInOrder executes the error failpoints registered for keys, in order, passing opts.Arg to
// CallWithArg callbacks, and returns the result of the first failpoint that fired with any action.
// Consecutive keys with the same name form a scope-precedence group: the first registered scope in
// the group wins (even if disabled), falling back to the unscoped key. If no failpoint is
// registered for any of keys and opts.FallbackKey has a non-empty name, the active fallback
// decides for opts.FallbackKey. The failpoints and fallback are chosen from one snapshot of the
// registry and run outside the registry lock.
func ExecuteInOrder(src Source, opts ExecuteOptions, keys ...Key[error]) Result[error] {
	if src == nil {
		return Result[error]{}
	}
	registry := src.Failpoints()
	if registry == nil || !registry.MayFire() {
		return Result[error]{}
	}
	registered, fallback := registry.snapshot(keys)
	for _, e := range registered {
		fp, ok := e.(*Failpoint[error])
		if !ok {
			// A failpoint of another type, registered under the name of the key, can't have been
			// configured for this call site.
			continue
		}
		if value, set, fired := fp.execute(opts.Arg); fired {
			return Result[error]{Value: value, Set: set, Fired: true}
		}
	}
	if len(registered) > 0 || fallback == nil || opts.FallbackKey.name == "" {
		return Result[error]{}
	}
	if err := fallback.Error(opts.FallbackKey); err != nil {
		return Result[error]{Value: err, Set: true, Fired: true}
	}
	return Result[error]{}
}

// CheckError executes an error failpoint for key in the registry of src and returns its error.
// It returns nil if the failpoint is not registered, paused or blocked and then released, or
// returned or called back with a nil error, so the caller continues as normal.
func CheckError(src Source, key Key[error]) error {
	err, _ := Execute[error](src, key)
	return err
}

// ExecuteSwitch executes the failpoint for key in the registry of src, as Execute does, and
// reports whether it fired with a value. Switch-style call sites use it with failpoints configured
// with On; a failpoint that pauses, or blocks and is released, returns false.
func ExecuteSwitch[T any](src Source, key Key[T]) bool {
	_, ok := Execute(src, key)
	return ok
}
