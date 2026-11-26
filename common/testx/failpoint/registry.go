package failpoint

import (
	"context"
	"crypto/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// entry is a failpoint that a Registry holds. *Failpoint[T] implements it for every T. The
// registry keys an entry by the key of the failpoint, so an entry is always registered under the
// key whose type it has.
type entry interface {
	Disable()
	// Info returns the state of the failpoint.
	Info() Info
	// Wait waits until an execution reaches the failpoint's block, see Failpoint.Wait.
	Wait(ctx context.Context) error
	id() keyID
	// unwrap returns the underlying *Failpoint[T] so a struct that embeds *Failpoint[T] still
	// registers as the concrete *Failpoint[T] that Execute expects.
	unwrap() entry
}

func unwrapEntry(fp entry) entry {
	if fp != nil {
		fp = fp.unwrap()
	}
	if fp == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	if fp.id().name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	return fp
}

// Registry manages failpoint instances.
// It provides thread-safe operations to register and query failpoints.
type Registry struct {
	// id identifies the registry, see ID.
	id string

	// configMu serializes Atomically calls. It is separate from mu, so configuring a failpoint
	// that is busy, such as one that pauses, doesn't block the lookups of executions.
	configMu   sync.Mutex
	mu         sync.Mutex
	failpoints map[keyID]entry
	// count is the number of failpoints. It is updated under mu, and read without it by Get and
	// lookup, so a lookup in an empty registry doesn't take the lock.
	count atomic.Int64

	// fallback is the installed fallback and fallbackActive whether it is on. Both are guarded by
	// mu. mayFire caches MayFire and is updated under mu.
	fallback       Fallback
	fallbackActive bool
	mayFire        atomic.Bool
}

// Source provides the registry that Execute uses. Each component that provides its own Source,
// such as each process under test, can have its own registry.
type Source interface {
	Failpoints() *Registry
}

// Failpoints returns r, so a registry is a Source for code that has no source of its own. It is
// nil for a nil registry.
func (r *Registry) Failpoints() *Registry {
	return r
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{
		id:         rand.Text(),
		failpoints: make(map[keyID]entry),
	}
}

// ID returns a random identifier of the registry, so that processes that serve the same registry
// can tell.
func (r *Registry) ID() string {
	return r.id
}

// Get retrieves a failpoint by key. Returns nil if not found.
func (r *Registry) Get(key AnyKey) entry {
	if key == nil || r.count.Load() == 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failpoints[key.id()]
}

// Len returns the number of registered failpoints. It doesn't take the registry's lock, so call
// sites that do work before they execute a failpoint, such as building its key, can skip it
// cheaply while no failpoint is registered.
func (r *Registry) Len() int {
	return int(r.count.Load())
}

// MayFire reports whether any failpoint is registered or an active fallback is installed (see
// Fallback). Like Len, it doesn't take the registry's lock, so call sites that do work before
// they execute a failpoint can skip it cheaply while it is false.
func (r *Registry) MayFire() bool {
	return r.mayFire.Load()
}

// setCountLocked updates count and mayFire after a change of the failpoints. The caller must hold
// r.mu.
func (r *Registry) setCountLocked() {
	r.count.Store(int64(len(r.failpoints)))
	r.updateMayFireLocked()
}

// updateMayFireLocked publishes mayFire after a change of the failpoints or of the fallback. The
// caller must hold r.mu.
func (r *Registry) updateMayFireLocked() {
	r.mayFire.Store(len(r.failpoints) > 0 || (r.fallback != nil && r.fallbackActive))
}

// Fallback returns the installed fallback, active or not, or nil.
func (r *Registry) Fallback() Fallback {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fallback
}

// SetFallbackIfAbsent installs f as the fallback of the registry if it has none, and returns the
// installed fallback, f or the one that was already installed. A fallback starts inactive, see
// SetFallbackActive. A fallback must be comparable, such as a pointer. SetFallbackIfAbsent doesn't
// take the lock of Atomically, so it can be called inside Atomically.
func (r *Registry) SetFallbackIfAbsent(f Fallback) Fallback {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fallback == nil {
		r.fallback = f
		r.fallbackActive = false
		r.updateMayFireLocked()
	}
	return r.fallback
}

// SetFallbackActive turns the fallback f on or off, and reports whether it did. It does
// nothing if f is not the installed fallback. An inactive fallback is not consulted and doesn't
// make the registry MayFire.
func (r *Registry) SetFallbackActive(f Fallback, active bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fallback == nil || r.fallback != f {
		return false
	}
	r.fallbackActive = active
	r.updateMayFireLocked()
	return true
}

// ActiveFallback returns the installed fallback while it is active, else nil. Code that
// decides like the fallback, such as a branch at a call site, checks it, so it agrees with the
// executions that consult the fallback.
func (r *Registry) ActiveFallback() Fallback {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fallbackActive {
		return r.fallback
	}
	return nil
}

// lookup returns the failpoint registered for key or, for a scoped key, for the unscoped key,
// from one snapshot of the registry.
func (r *Registry) lookup(key keyID) (entry, bool) {
	if r.count.Load() == 0 {
		return nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lookupLocked(key)
}

// lookupLocked is lookup for a caller that holds r.mu.
func (r *Registry) lookupLocked(key keyID) (entry, bool) {
	if fp := r.failpoints[key]; fp != nil {
		return fp, true
	}
	if key.scope != "" {
		if fp := r.failpoints[keyID{name: key.name}]; fp != nil {
			return fp, true
		}
	}
	return nil, false
}

// snapshot returns the registered failpoints matching keys and the active fallback from one
// snapshot of the registry. Consecutive keys with the same name form a scope-precedence group: the
// first key in the group whose exact (name, scope) is registered wins (even if disabled), falling
// back to the unscoped key if none of the group's scopes is registered.
func (r *Registry) snapshot(keys []Key[error]) (matched []entry, fallback Fallback) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 0; i < len(keys); {
		name := keys[i].name
		j := i + 1
		for j < len(keys) && keys[j].name == name {
			j++
		}
		if fp, ok := r.lookupGroupLocked(keys[i:j]); ok {
			matched = append(matched, fp)
		}
		i = j
	}
	if r.fallbackActive {
		fallback = r.fallback
	}
	return matched, fallback
}

func (r *Registry) lookupGroupLocked(group []Key[error]) (entry, bool) {
	for _, k := range group {
		if fp := r.failpoints[k.id()]; fp != nil {
			return fp, true
		}
	}
	if fp := r.failpoints[keyID{name: group[0].name}]; fp != nil {
		return fp, true
	}
	return nil, false
}

// Set registers fp for its key, replacing the failpoint registered for the key, if any. It panics
// if fp is nil or its key has an empty name. Callers replacing a failpoint that may hold blocked
// executions should use Swap and call Disable on the displaced entry so those executions are not
// stranded.
func (r *Registry) Set(fp entry) {
	r.Swap(fp)
}

// Swap registers fp for its key and returns the displaced failpoint, or nil if none was
// registered. It panics if fp is nil or its key has an empty name. If the displaced failpoint may
// hold blocked or paused executions, the caller must call Disable on it to release them.
func (r *Registry) Swap(fp entry) entry {
	fp = unwrapEntry(fp)
	r.mu.Lock()
	defer r.mu.Unlock()
	prev := r.failpoints[fp.id()]
	r.failpoints[fp.id()] = fp
	r.setCountLocked()
	return prev
}

// GetOrSet returns the failpoint registered for the key of fp, registering fp first if there is
// none. Callers that share a registry use it to create a failpoint without racing each other. It
// panics if fp is nil or its key has an empty name.
func (r *Registry) GetOrSet(fp entry) entry {
	fp = unwrapEntry(fp)
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.failpoints[fp.id()]; ok {
		return existing
	}
	r.failpoints[fp.id()] = fp
	r.setCountLocked()
	return fp
}

// CompareAndDelete removes fp from the registry if it is registered for its key, and reports
// whether it did. It only detaches fp: it doesn't disable it, so call fp.Disable to release the
// executions it holds.
func (r *Registry) CompareAndDelete(fp entry) bool {
	if fp != nil {
		fp = fp.unwrap()
	}
	if fp == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.failpoints[fp.id()]; !ok || existing != fp {
		return false
	}
	delete(r.failpoints, fp.id())
	r.setCountLocked()
	return true
}

// update runs fn with the failpoints of the registry, while no other change to the registry
// runs, so fn can check and change several entries atomically. fn must not call the registry.
func (r *Registry) update(fn func(failpoints map[keyID]entry)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fn(r.failpoints)
	r.setCountLocked()
}

// Atomically runs fn while no other Atomically call of the registry runs. Code that configures
// or removes failpoints with several calls, such as a lookup followed by a change, runs them
// in Atomically, so they are atomic with respect to each other. It does not block executions.
func (r *Registry) Atomically(fn func()) {
	r.configMu.Lock()
	defer r.configMu.Unlock()
	fn()
}

// Delete removes a failpoint from the registry. It only detaches the failpoint: it doesn't disable
// it, so call Disable on the failpoint to release the executions it holds.
func (r *Registry) Delete(key AnyKey) {
	if key == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failpoints, key.id())
	r.setCountLocked()
}

// Infos returns the state of every registered failpoint, sorted by key.
func (r *Registry) Infos() []Info {
	r.mu.Lock()
	defer r.mu.Unlock()
	infos := make([]Info, 0, len(r.failpoints))
	for _, fp := range r.failpoints {
		infos = append(infos, fp.Info())
	}
	slices.SortFunc(infos, func(a, b Info) int { return strings.Compare(a.Key.String(), b.Key.String()) })
	return infos
}

// DeleteFunc removes and disables the failpoints whose state del reports true for, as one change.
// del must not call the registry.
func (r *Registry) DeleteFunc(del func(Info) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, fp := range r.failpoints {
		if del(fp.Info()) {
			delete(r.failpoints, id)
			fp.Disable()
		}
	}
	r.setCountLocked()
}
