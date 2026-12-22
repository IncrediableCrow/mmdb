//go:build !mmdb_archive_transfer_fixture

package adapter

import (
	"context"

	"mmdb/src/gcs"
	"mmdb/src/postgres/writeset"
)

func (*Probe) dropPendingReply(context.Context, *gcs.Service, gcs.TransactionOutcome,
	gcs.RecoveryDecision, []writeset.ReadDependency) bool {
	return false
}

func (*Probe) dropClosureReply(gcs.ExecutionToken) bool { return false }
