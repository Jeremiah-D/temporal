//go:build !test_dep

package testcore

import (
	"go.temporal.io/server/temporal"
	"go.temporal.io/testx/failpoint"
)

// withFailpointSource returns opts: without the test_dep tag the servers of a test cluster cannot
// take a failpoint registry, so tests cannot inject failpoints.
func withFailpointSource(opts []temporal.ServerOption, _ *failpoint.Registry) []temporal.ServerOption {
	return opts
}
