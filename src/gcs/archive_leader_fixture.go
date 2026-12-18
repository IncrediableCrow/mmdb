//go:build mmdb_archive_transfer_fixture

package gcs

import "context"

// TransferArchiveFixtureLeader использует штатный Raft transfer в стенде.
func (s *Service) TransferArchiveFixtureLeader(ctx context.Context, target uint64) error {
	_, err := call(s, ctx, false, func(l *loop) (struct{}, error) {
		l.raw.TransferLeader(target)
		return struct{}{}, nil
	})
	return err
}

func allowArchiveFixtureTimeoutNow() bool { return true }
