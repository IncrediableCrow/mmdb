//go:build !mmdb_archive_transfer_fixture

package integration

import (
	"context"
	"io"
)

func (p *peerNetwork) waitArchiveTransferFixture(context.Context, string) error { return nil }

func archiveReplayUnavailableFixture() bool { return false }

func (p *peerNetwork) waitStagedArchiveFixture(context.Context, string) error { return nil }

func (r *cluster) archiveProcessCut(*memberRuntime, string) {}

func (r *cluster) waitArchiveIndexFixture(context.Context, *memberRuntime) error { return nil }

func archiveDeriveUnavailableFixture() bool { return false }

func (p *peerNetwork) readSnapshotArchiveBody(r io.Reader, limit int64) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r, limit))
}

func (p *peerNetwork) archiveLeaderFixture() {}

func (r *cluster) archiveIndexMemory(*memberRuntime, string) {}

func (r *cluster) waitRecoveryCursorFixture(context.Context, *memberRuntime) error { return nil }
