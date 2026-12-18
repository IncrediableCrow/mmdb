package integration

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProductBuildProfile(t *testing.T) {
	root := t.TempDir()
	c := Config{Postgres: filepath.Join(root, "pg"), Dynamic: true, ReadTrial: true}
	if err := os.MkdirAll(filepath.Join(c.Postgres, "bin"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(c.Postgres, "lib/postgresql"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"bin/postgres", "lib/postgresql/mmdb.so"} {
		if err := os.WriteFile(filepath.Join(c.Postgres, path), []byte(path), 0600); err != nil {
			t.Fatal(err)
		}
	}
	server, _ := digest(filepath.Join(c.Postgres, "bin/postgres"))
	ext, _ := digest(filepath.Join(c.Postgres, "lib/postgresql/mmdb.so"))
	writeStamp := func(patch, abi, extension string) {
		t.Helper()
		body := `{"server_sha256":"` + server + `","extension_sha256":"` + extension + `","configure":["--with-ssl=openssl"],"patch":{"patch_set":"` + patch + `","hook_abi":` + abi + `},"postgres":{"version":"18.4"}}`
		if err := os.WriteFile(filepath.Join(root, "postgres-build.json"), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, flag := range []string{"MMDB_P122D_EXECUTION", "MMDB_P122E_COMMIT", "MMDB_P123_PENDING", "MMDB_ATOMIC_AUTO_TRIAL", "MMDB_RELEASE_FRESHNESS_TRIAL"} {
		t.Setenv(flag, "0")
	}
	writeStamp("p91-core-1", "4", "")
	legacy, err := c.postgresStamp()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.artifact(); err != nil {
		t.Fatal(err)
	}
	writeStamp("p122a-core-1", "4", ext)
	if _, err := c.artifact(); err == nil {
		t.Fatal("смесь ABI принята")
	}
	writeStamp("p122a-core-1", "5", server)
	if _, err := c.artifact(); err == nil {
		t.Fatal("чужой SHA extension принят")
	}
	writeStamp("p122a-core-1", "5", ext)
	profile, err := c.postgresStamp()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.artifact(); err != nil {
		t.Fatal(err)
	}
	if enabled, err := c.executionProfile(profile); err != nil || enabled {
		t.Fatal("default activation", enabled, err)
	}
	t.Setenv("MMDB_P122D_EXECUTION", "1")
	if _, err := c.executionProfile(profile); err == nil {
		t.Fatal("неполный opt-in принят")
	}
	t.Setenv("MMDB_P122E_COMMIT", "1")
	t.Setenv("MMDB_ATOMIC_AUTO_TRIAL", "1")
	t.Setenv("MMDB_RELEASE_FRESHNESS_TRIAL", "1")
	if _, err := c.executionProfile(legacy); err == nil {
		t.Fatal("execution на ABI 4 принят")
	}
	if enabled, err := c.executionProfile(profile); err != nil || !enabled {
		t.Fatal("точный opt-in отклонён", enabled, err)
	}
}
