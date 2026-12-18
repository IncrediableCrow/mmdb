//go:build !mmdb_archive_transfer_fixture

package integration

import "mmdb/protocol"

func pendingFixtureReleaseHeld() bool { return false }

func pendingFixtureReceiptHeld(protocol.MemberID, uint64) bool { return false }
