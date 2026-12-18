//go:build !mmdb_archive_transfer_fixture

package remoteapply

func (*Worker) dropCompletionReply(string) bool { return false }
