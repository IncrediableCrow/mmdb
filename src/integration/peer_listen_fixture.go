//go:build mmdb_wan_fixture

package integration

import "os"

// Отдельный адрес прослушивания оставляет объявленный адрес за TCP relay стенда.
func peerListenAddress(address string) string {
	if listen := os.Getenv("MMDB_TEST_PEER_LISTEN"); listen != "" {
		return listen
	}
	return address
}
