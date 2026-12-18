//go:build !mmdb_wan_fixture

package integration

func peerListenAddress(address string) string { return address }
