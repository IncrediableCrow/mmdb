package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/gcs/storage"
	"mmdb/src/postgres/recovery"
	"mmdb/src/postgres/remoteapply"
)

const tables = `
CREATE TABLE public.accounts(id bigint PRIMARY KEY, shard integer NOT NULL,
    amount smallint, enabled boolean, note text COLLATE "C", body bytea, token uuid);
CREATE TABLE public.accounts_aux(id bigint NOT NULL, shard integer NOT NULL,
    amount smallint, enabled boolean, note text COLLATE "C", body bytea, token uuid,
    PRIMARY KEY(id, shard));
`

func (c Config) pg(ctx context.Context, tool string, args ...string) (string, error) {
	return c.pgInput(ctx, tool, "", args...)
}

func (c Config) pgInput(ctx context.Context, tool, input string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, filepath.Join(c.Postgres, "bin", tool), args...)
	for _, s := range os.Environ() {
		if !strings.HasPrefix(s, "PG") && !strings.HasPrefix(s, "TMPDIR=") {
			cmd.Env = append(cmd.Env, s)
		}
	}
	cmd.Env = append(cmd.Env, "TMPDIR="+c.Directory)
	if input != "" {
		cmd.Stdin = strings.NewReader(input)
	}
	body, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s: %w: %s", tool, err, strings.TrimSpace(string(body)))
	}
	return strings.TrimSpace(string(body)), nil
}

func (c Config) query(ctx context.Context, m Member, db, sql string) (string, error) {
	return c.pg(ctx, "psql", "-X", "-Atq", "-v", "ON_ERROR_STOP=1", "-h", c.socketDir(m), "-p",
		strconv.Itoa(int(m.Port)), "-U", adminUser, "-d", db, "-c", sql)
}

var osAccount = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)

func (c Config) configureLocalAuth(m Member) error {
	owner, err := user.LookupId(strconv.Itoa(os.Geteuid()))
	if err != nil {
		return err
	}
	if !osAccount.MatchString(owner.Username) {
		return errors.New("неподдерживаемое имя пользователя ОС для PostgreSQL peer map")
	}
	mapData := fmt.Sprintf("mmdb_local %s %s\nmmdb_local %s %s\n", owner.Username, adminUser, owner.Username, workerUser)
	if err := os.WriteFile(c.memberPath(m, "data/pg_ident.conf"), []byte(mapData), 0600); err != nil {
		return err
	}
	hba := "local all " + adminUser + "," + workerUser + " peer map=mmdb_local\nlocal all all scram-sha-256\nhost all " + sqlUser + " 127.0.0.1/32 scram-sha-256\n"
	return os.WriteFile(c.memberPath(m, "data/pg_hba.conf"), []byte(hba), 0600)
}

// Preview использует обычные страницы: MAP_HUGETLB может успешно
// зарезервировать адрес, но дать SIGBUS при первом обращении в контейнере.
const previewHugePages = "huge_pages=off"

func (c Config) startPG(ctx context.Context, m Member, online bool) error {
	stamp, err := c.postgresStamp()
	if err != nil {
		return err
	}
	execution, err := c.executionProfile(stamp)
	if err != nil {
		return err
	}
	if err := c.configureLocalAuth(m); err != nil {
		return err
	}
	settings := "-c listen_addresses= -c port=" + strconv.Itoa(int(m.Port)) +
		" -c unix_socket_directories=" + c.socketDir(m) +
		" -c dynamic_shared_memory_type=mmap -c " + previewHugePages + " -c shared_preload_libraries=mmdb" +
		" -c search_path=pg_catalog,public -c fsync=on -c synchronous_commit=on -c wal_level=replica"
	settings += " -c mmdb.probe_database=" + c.Database + " -c mmdb.collect_probe=on -c mmdb.adapter_socket=" + filepath.Join(c.socketDir(m), "adapter")
	if c.ReadTrial {
		settings += " -c mmdb.read_trial=on"
	}
	if online && execution {
		switch os.Getenv("MMDB_INSERT_CERTIFICATION") {
		case "", "relation":
		case "point":
			if os.Getenv("MMDB_P123_PENDING") != "1" {
				settings += " -c mmdb.point_insert=on"
			}
		default:
			return errors.New("неверный MMDB_INSERT_CERTIFICATION")
		}
		settings += " -c mmdb.p122a_exact=on -c mmdb.p122d_execution=on -c mmdb.p122e_commit=on"
	}
	if online {
		settings = strings.Replace(settings, "listen_addresses= ", "listen_addresses=127.0.0.1 ", 1)
		settings += " -c ssl=on -c ssl_cert_file=" + c.Directory + "/server.crt -c ssl_key_file=" + c.Directory + "/server.key"
	}
	_, err = c.pg(ctx, "pg_ctl", "-D", c.memberPath(m, "data"), "-l", c.memberPath(m, "postgres.log"), "-w", "start", "-o", settings)
	return err
}

func (c Config) stopPG(ctx context.Context, m Member) error {
	if _, err := os.Lstat(c.memberPath(m, "data/postmaster.pid")); os.IsNotExist(err) {
		return nil
	}
	_, err := c.pg(ctx, "pg_ctl", "-D", c.memberPath(m, "data"), "-w", "stop", "-m", "fast")
	return err
}

func (c Config) preparePG(ctx context.Context, m Member, saved installation, password, generation string) (systemID string, err error) {
	data := c.memberPath(m, "data")
	if _, err := os.Lstat(data); !errors.Is(err, os.ErrNotExist) {
		return "", errors.New("PGDATA уже существует")
	}
	// Выбираем mmap уже для bootstrap, как и для последующих запусков.
	if _, err := c.pg(ctx, "initdb", "-D", data, "-U", adminUser, "-A", "trust",
		"--no-locale", "--encoding=UTF8", "-c", "dynamic_shared_memory_type=mmap", "-c", previewHugePages); err != nil {
		return "", err
	}
	// Для маркировки registry нужен активный provider. База создаётся из postgres.
	if err := c.startPG(ctx, m, false); err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, c.stopPG(context.WithoutCancel(ctx), m)) }()
	if _, err = c.query(ctx, m, "postgres", "CREATE ROLE "+workerUser+" LOGIN SUPERUSER"); err != nil {
		return "", err
	}
	if _, err = c.query(ctx, m, "postgres", "CREATE DATABASE "+c.Database+" OWNER "+workerUser); err != nil {
		return "", err
	}
	// Установка схемы идёт только в закрытом bootstrap socket через внутреннюю роль.
	sql := "CREATE EXTENSION mmdb;" + tables + remoteapply.MetadataDDL() +
		"CREATE ROLE " + sqlUser + " LOGIN PASSWORD '" + password + "';" +
		"GRANT SELECT,INSERT,UPDATE,DELETE ON public.accounts,public.accounts_aux TO " + sqlUser + ";" +
		"GRANT USAGE ON SCHEMA mmdb_apply TO " + sqlUser + ";" +
		"GRANT SELECT,INSERT ON mmdb_apply.applied TO " + sqlUser + ";" +
		"GRANT SELECT,UPDATE ON mmdb_apply.prefix TO " + sqlUser + ";"
	if generation != "" {
		sql += fmt.Sprintf("INSERT INTO mmdb_apply.prefix VALUES(true,2,'%s',%d,1,'%s',0);", c.Cluster, m.ID, generation)
	}
	if _, err = c.pgInput(ctx, "psql", sql, "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", c.socketDir(m), "-p", strconv.Itoa(int(m.Port)),
		"-U", workerUser, "-d", c.Database, "-f", "-"); err != nil {
		return "", err
	}
	// Доверенная внутренняя роль возвращается к минимальным правам P7/P8.
	grant := "ALTER ROLE " + workerUser + " NOSUPERUSER; GRANT pg_read_all_settings TO " + workerUser +
		"; GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO " + workerUser +
		"; SECURITY LABEL FOR mmdb9 ON ROLE " + sqlUser + " IS '" + saved.Principal + "'; SECURITY LABEL FOR mmdb9 ON DATABASE " + c.Database + " IS '" + c.Database + "';"
	if _, err = c.query(ctx, m, "postgres", grant); err != nil {
		return "", err
	}
	if _, err = c.query(ctx, m, "postgres", "CREATE EXTENSION mmdb"); err != nil {
		return "", err
	}
	info, err := c.query(ctx, m, "postgres", "SELECT mmdb_build_info()")
	if err != nil {
		return "", err
	}
	var profile struct {
		Trial   bool   `json:"client_trial"`
		Server  string `json:"server_sha256"`
		HookABI uint32 `json:"hook_abi"`
		Patch   string `json:"patch_set"`
	}
	stamp, err := c.postgresStamp()
	if err != nil {
		return "", err
	}
	if json.Unmarshal([]byte(info), &profile) != nil || !profile.Trial || profile.HookABI != stamp.Patch.ABI || profile.Patch != stamp.Patch.Name || profile.Server != saved.Artifact.Server {
		return "", errors.New("требуется trial расширение с exact patch set, hook ABI и SHA PostgreSQL")
	}
	return c.query(ctx, m, "postgres", "SELECT system_identifier FROM pg_control_system()")
}

func (c Config) controller(m Member, generation, hash string, leader func() *gcs.Service) (*recovery.Controller, error) {
	return c.controllerAt(m, generation, hash, 1, leader)
}

func (r *cluster) controllerAt(m *memberRuntime, epoch protocol.MembershipEpoch) (*recovery.Controller, error) {
	return recovery.Open(recovery.Config{
		PostgreSQL: r.c.applyAt(m.spec, "", r.init.Artifact.Server, epoch),
		Leader:     r.leader, StateDirectory: r.c.memberPath(m.spec, "recovery"),
		CheckpointDirectory: filepath.Join(r.c.Directory, "checkpoints"),
		ObserveBaseline:     func(phase string) { r.archiveProcessCut(m, phase) },
	})
}

func (c Config) controllerAt(m Member, generation, hash string, epoch protocol.MembershipEpoch, leader func() *gcs.Service) (*recovery.Controller, error) {
	return recovery.Open(recovery.Config{PostgreSQL: c.applyAt(m, generation, hash, epoch), Leader: leader,
		StateDirectory: c.memberPath(m, "recovery"), CheckpointDirectory: filepath.Join(c.Directory, "checkpoints")})
}

func (c Config) bootstrapStore(ctx context.Context, m Member) error {
	s, err := storage.Open(c.memberPath(m, "raft"), storage.Segmented, true)
	if err != nil {
		return err
	}
	defer s.Close()
	return s.Initialize(ctx, c.id(m))
}
