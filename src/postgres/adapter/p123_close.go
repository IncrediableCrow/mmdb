//go:build !mmdb_archive_transfer_fixture

package adapter

import (
	"context"
	"mmdb/src/gcs"
)

func (*Probe) observeP123Close(context.Context, *gcs.Service, gcs.ExecutionToken) {}
func (*Probe) observeP123Reuse(context.Context, *gcs.Service, gcs.ExecutionToken) {}
