package buggify_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/buggify"
)

// Keys shared by the tests in this package. NewKey rejects duplicate names, so each key is
// declared once.
var (
	key1   = failpoint.NewKey[error]("1")
	key2   = failpoint.NewKey[error]("2")
	key3   = failpoint.NewKey[error]("3")
	key100 = failpoint.NewKey[error]("100")

	// Keys of failpoints with other value types.
	anyKey    = failpoint.NewKey[any]("any")
	stringKey = failpoint.NewKey[string]("string")
)

// install returns the BUGGIFY of registry.
func install(tb testing.TB, registry *failpoint.Registry) *buggify.Buggify {
	tb.Helper()
	b, err := buggify.Install(registry)
	require.NoError(tb, err)
	return b
}

// allKeys returns an allowlist with one entry that matches every key name.
func allKeys(activation, fire float64, errorName string) []buggify.Key {
	return []buggify.Key{{Match: "*", ActivationProbability: activation, FireProbability: fire, Error: errorName}}
}
