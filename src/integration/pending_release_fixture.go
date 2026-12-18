//go:build mmdb_archive_transfer_fixture

package integration

import (
	"fmt"
	"os"

	"mmdb/protocol"
)

// Пауза влияет только на предложение RELEASE. Receipt уже опубликован.
func pendingFixtureReleaseHeld() bool {
	path := os.Getenv("MMDB_TEST_P123_RELEASE_GATE")
	if path == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

// Оставляет единственный witness головы, сохраняя физическое apply.
// Используется только в fault control, вне измерительных серий.
func pendingFixtureReceiptHeld(member protocol.MemberID, sequence uint64) bool {
	path := os.Getenv("MMDB_TEST_P123_HEAD_RECEIPT_GATE")
	if path == "" {
		return false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	var head, witness, unavailable uint64
	count, _ := fmt.Sscan(string(raw), &head, &witness, &unavailable)
	if count < 2 {
		return false
	}
	if sequence == head {
		return uint64(member) != witness
	}
	return count == 3 && sequence > head && sequence-head == 1 && uint64(member) == unavailable
}
