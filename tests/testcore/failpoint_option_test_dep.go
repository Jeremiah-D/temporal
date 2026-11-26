//go:build test_dep

package testcore

import (
	"go.temporal.io/server/temporal"
	"go.temporal.io/testx/failpoint"
)

// withFailpointSource adds the option that gives the servers of a test cluster their failpoint
// registry. The option exists only in builds with the test_dep tag, see temporal.WithFailpointSource.
func withFailpointSource(opts []temporal.ServerOption, registry *failpoint.Registry) []temporal.ServerOption {
	return append(opts, temporal.WithFailpointSource(registry))
}
