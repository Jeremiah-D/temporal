package matching

import "go.temporal.io/testx/failpoint"

// SkipSyncMatchKey is a BUGGIFY site (see buggify.Fires in go.temporal.io/testx/failpoint/buggify):
// when it fires, matching doesn't offer a task that history added to a waiting poller and persists
// it to the backlog instead, as if no poller was waiting. Tests use On to force the backlog path.
var SkipSyncMatchKey = failpoint.NewKey[bool]("matching.skipSyncMatch")
