package adapter

import (
	"io"
	"net"
	"path/filepath"
	"testing"
)

func TestAdapterPeerClosedBeforeGrant(t *testing.T) {
	addr := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "claim.sock"), Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	backend, err := net.DialUnix("unix", nil, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	conn, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if adapterPeerClosed(conn) {
		t.Fatal("открытый backend распознан как закрытый")
	}
	if _, err := backend.Write([]byte("X")); err != nil {
		t.Fatal(err)
	}
	if adapterPeerClosed(conn) {
		t.Fatal("ожидающие данные распознаны как EOF")
	}
	var raw [1]byte
	if _, err := io.ReadFull(conn, raw[:]); err != nil || raw[0] != 'X' {
		t.Fatalf("проверка EOF изменила поток: %q, %v", raw, err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	if !adapterPeerClosed(conn) {
		t.Fatal("EOF backend не обнаружен")
	}
}
