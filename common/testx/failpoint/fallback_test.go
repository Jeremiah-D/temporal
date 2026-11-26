package failpoint_test

import (
	"errors"
	"sync"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type fallbackSuite struct {
	parallelsuite.Suite[*fallbackSuite]
}

func TestFallbackSuite(t *testing.T) {
	parallelsuite.Run(t, &fallbackSuite{})
}

var errFallback = errors.New("from fallback")

// fakeFallback injects err into every execution it is asked about, and records the keys.
type fakeFallback struct {
	err  error
	mu   sync.Mutex
	keys []failpoint.Key[error]
}

func (f *fakeFallback) Error(key failpoint.Key[error]) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keys = append(f.keys, key)
	return f.err
}

func (f *fakeFallback) asked() []failpoint.Key[error] {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]failpoint.Key[error](nil), f.keys...)
}

func newFallbackRegistry(s *fallbackSuite) (*failpoint.Registry, *fakeFallback) {
	registry := failpoint.NewRegistry()
	fallback := &fakeFallback{err: errFallback}
	registry.SetFallbackIfAbsent(fallback)
	s.True(registry.SetFallbackActive(fallback, true))
	return registry, fallback
}

func (s *fallbackSuite) TestRegistryFallback() {
	registry := failpoint.NewRegistry()
	src := registry
	fallback := &fakeFallback{err: errFallback}
	s.Nil(registry.Fallback())

	// An installed fallback starts inactive.
	s.Same(fallback, registry.SetFallbackIfAbsent(fallback))
	s.Same(fallback, registry.Fallback())
	s.False(registry.MayFire())
	s.NoError(failpoint.CheckError(src, key1))

	s.True(registry.SetFallbackActive(fallback, true))
	s.Same(fallback, registry.ActiveFallback())
	s.True(registry.MayFire())
	s.Zero(registry.Len())
	s.ErrorIs(failpoint.CheckError(src, key1), errFallback)

	s.True(registry.SetFallbackActive(fallback, false))
	s.Nil(registry.ActiveFallback())
	s.False(registry.MayFire())
	s.NoError(failpoint.CheckError(src, key1))

	// SetFallbackIfAbsent keeps an installed fallback, also inside Atomically, and only the
	// installed fallback can be turned on.
	other := &fakeFallback{}
	registry.Atomically(func() {
		s.Same(fallback, registry.SetFallbackIfAbsent(other))
	})
	s.False(registry.SetFallbackActive(other, true))
	s.False(registry.SetFallbackActive(nil, true))
	s.False(registry.MayFire())
	s.Equal([]failpoint.Key[error]{key1}, fallback.asked())
}

func (s *fallbackSuite) TestFallbackExecute() {
	s.Run("injects into error call sites with nothing registered", func(s *fallbackSuite) {
		registry, fallback := newFallbackRegistry(s)
		key := key1.ForScope("ns")

		s.ErrorIs(failpoint.CheckError(registry, key), errFallback)
		got, set := failpoint.Execute[error](registry, key)
		s.ErrorIs(got, errFallback)
		s.True(set)

		_, set = failpoint.Execute(registry, anyKey.ForScope("ns"))
		s.False(set)
		s.False(failpoint.ExecuteSwitch(registry, anyKey.ForScope("ns")))
		s.Len(fallback.asked(), 2)
	})

	s.Run("a registered failpoint takes precedence even if disabled", func(s *fallbackSuite) {
		registry, fallback := newFallbackRegistry(s)
		key := key1.ForScope("ns")
		// The unscoped key covers the scoped one.
		registry.Set(failpoint.NewFailpoint[error](key1))

		s.NoError(failpoint.CheckError(registry, key))
		s.Empty(fallback.asked())
	})

	s.Run("does nothing without a registry", func(s *fallbackSuite) {
		s.False(failpoint.MayFire((*failpoint.Registry)(nil)))
		s.Equal(failpoint.Result[error]{}, failpoint.ExecuteInOrder((*failpoint.Registry)(nil), failpoint.ExecuteOptions{FallbackKey: key1}, key1))
	})
}

func (s *fallbackSuite) TestExecuteInOrderFallback() {
	errSecond := errors.New("second")
	fired := func(err error) failpoint.Result[error] {
		return failpoint.Result[error]{Value: err, Set: true, Fired: true}
	}

	s.Run("a failpoint that did not fire lets the next key run but keeps the fallback away", func(s *fallbackSuite) {
		registry, fallback := newFallbackRegistry(s)
		disabled := failpoint.NewFailpoint(key2)
		registry.Set(disabled)
		next := failpoint.NewFailpoint(key3)
		next.Return(errSecond)
		registry.Set(next)

		s.Equal(fired(errSecond), failpoint.ExecuteInOrder(registry, failpoint.ExecuteOptions{FallbackKey: key1}, key2, key3))

		next.Disable()
		s.Equal(failpoint.Result[error]{}, failpoint.ExecuteInOrder(registry, failpoint.ExecuteOptions{FallbackKey: key1}, key2, key3))
		s.Empty(fallback.asked())
	})

	s.Run("the fallback decides for its own key if nothing is registered", func(s *fallbackSuite) {
		registry, fallback := newFallbackRegistry(s)

		s.Equal(fired(errFallback), failpoint.ExecuteInOrder(registry, failpoint.ExecuteOptions{FallbackKey: key1.ForScope("ns")}, key2, key3))
		s.Equal([]failpoint.Key[error]{key1.ForScope("ns")}, fallback.asked())

		// A failpoint of another key doesn't keep it away.
		registry.Set(failpoint.NewFailpoint(key4))
		s.Equal(fired(errFallback), failpoint.ExecuteInOrder(registry, failpoint.ExecuteOptions{FallbackKey: key1}, key2))
	})

	s.Run("a fallback key without a name skips the fallback", func(s *fallbackSuite) {
		registry, fallback := newFallbackRegistry(s)

		s.Equal(failpoint.Result[error]{}, failpoint.ExecuteInOrder(registry, failpoint.ExecuteOptions{}, key1))
		s.Empty(fallback.asked())
	})

	s.Run("decides from one snapshot", func(s *fallbackSuite) {
		registry := failpoint.NewRegistry()
		late := failpoint.NewFailpoint(key2)
		late.Return(errSecond)
		fallback := &registeringFallback{registry: registry, register: late}
		registry.SetFallbackIfAbsent(fallback)
		registry.SetFallbackActive(fallback, true)

		// The failpoint that is registered while the fallback decides doesn't veto that decision,
		// and runs from the next execution on.
		s.Equal(fired(errFallback), failpoint.ExecuteInOrder(registry, failpoint.ExecuteOptions{FallbackKey: key1}, key2))
		s.Equal(fired(errSecond), failpoint.ExecuteInOrder(registry, failpoint.ExecuteOptions{FallbackKey: key1}, key2))
	})
}

// registeringFallback registers a failpoint while it decides.
type registeringFallback struct {
	registry *failpoint.Registry
	register *failpoint.Failpoint[error]
}

func (f *registeringFallback) Error(failpoint.Key[error]) error {
	f.registry.Set(f.register)
	return errFallback
}

func (s *fallbackSuite) TestExecuteSwitchRegistered() {
	registry := failpoint.NewRegistry()

	fired, registered := failpoint.ExecuteSwitchRegistered(registry, key1.ForScope("ns"))
	s.False(fired)
	s.False(registered)

	fp := failpoint.NewFailpoint[error](key1)
	registry.Set(fp)
	fired, registered = failpoint.ExecuteSwitchRegistered(registry, key1.ForScope("ns"))
	s.False(fired)
	s.True(registered)

	fp.On()
	fired, registered = failpoint.ExecuteSwitchRegistered(registry, key1.ForScope("ns"))
	s.True(fired)
	s.True(registered)
}
