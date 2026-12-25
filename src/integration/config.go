// Package integration запускает локальный профиль P10.
package integration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"mmdb/protocol"
	"mmdb/protocol/manifest"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
)

const Profile = "p10-local"
const sqlUser = "mmdb_user"
const adminUser = "mmdb_admin"
const workerUser = "mmdb_apply_worker"

var name = regexp.MustCompile("^[a-z][a-z0-9_-]{0,47}$")
var safePath = regexp.MustCompile(`^/[a-zA-Z0-9_./-]+$`)
var databaseName = regexp.MustCompile("^[a-z][a-z0-9_]{0,47}$")

type Member struct {
	ID   protocol.MemberID `json:"id"`
	Peer string            `json:"peer,omitempty"`
	Port uint16            `json:"port"`
}

type NodeProfile struct {
	BootstrapPeers map[string]string      `json:"bootstrap_peers,omitempty"`
	EnrollmentPort uint16                 `json:"learner_port,omitempty"`
	Enrollment     *gcs.LearnerEnrollment `json:"learner_enrollment,omitempty"`
	AutoSST        bool                   `json:"auto_sst,omitempty"`
	Member         protocol.MemberID      `json:"member"`
	CA             string                 `json:"ca"`
	Certificate    string                 `json:"certificate"`
	Key            string                 `json:"key"`
	Principal      string                 `json:"principal"`
}

type Config struct {
	RecoveryDeliveryTrial bool         `json:"recovery_delivery_trial,omitempty"`
	Dynamic               bool         `json:"dynamic_membership,omitempty"`
	Node                  *NodeProfile `json:"node,omitempty"`
	ReadTrial             bool         `json:"read_trial,omitempty"`
	LongHistory           bool         `json:"long_history,omitempty"`
	Profile               string       `json:"profile"`
	Cluster               string       `json:"cluster_id"`
	Directory             string       `json:"state_dir"`
	IPC                   string       `json:"ipc_dir"`
	Postgres              string       `json:"postgres_prefix"`
	Database              string       `json:"database"`
	Members               [3]Member    `json:"members"`
	Replacements          []Member     `json:"replacement_peers,omitempty"`
	TickMS                int          `json:"tick_ms"`
	OperationMS           int          `json:"operation_ms"`
	LogLevel              string       `json:"log_level"`
}

type artifact struct {
	Server    string
	Extension string
}

type installation struct {
	Version   uint32   `json:",omitempty"`
	Previous  artifact `json:",omitzero"`
	Config    Config
	Artifact  artifact
	Principal string
}

func ReadConfig(path string) (Config, error) {
	var cfg Config
	file, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer file.Close()
	d := json.NewDecoder(io.LimitReader(file, 16384))
	d.DisallowUnknownFields()
	// Отдельный slice нужен для проверки лишних элементов JSON.
	decoded := struct {
		*Config
		Members []Member `json:"members"`
	}{Config: &cfg}
	if err := d.Decode(&decoded); err != nil {
		return cfg, err
	}
	if d.Decode(new(json.RawMessage)) != io.EOF || len(decoded.Members) != 3 {
		return cfg, errors.New("требуется один JSON и ровно три участника")
	}
	copy(cfg.Members[:], decoded.Members)
	if len(cfg.Replacements) == 0 {
		cfg.Replacements = nil
	}
	return cfg, cfg.Validate()
}

func (c Config) Validate() error {
	if c.Profile != Profile || !name.MatchString(c.Cluster) || !databaseName.MatchString(c.Database) ||
		c.Database == "postgres" || strings.HasPrefix(c.Database, "template") {
		return errors.New("неверный профиль, cluster_id или database")
	}
	for _, path := range []string{c.Directory, c.Postgres, c.IPC} {
		if !safePath.MatchString(path) || filepath.Clean(path) != path {
			return errors.New("ожидаются абсолютные пути с буквами ASCII, цифрами, /, ., _ или -")
		}
	}
	if c.IPC == c.Directory || c.IPC == c.Postgres || c.Directory == c.Postgres {
		return errors.New("IPC, state и PostgreSQL prefix должны различаться")
	}
	if c.RecoveryDeliveryTrial && !c.Dynamic {
		return errors.New("ограничение выдачи recovery доступно только в изолированном dynamic profile")
	}
	if c.Dynamic && (c.Node == nil || !c.LongHistory) {
		return errors.New("dynamic membership требует независимого runtime и long_history")
	}
	if len(c.Replacements) > 9 || !c.Dynamic && len(c.Replacements) != 0 {
		return errors.New("replacement_peers разрешены только в dynamic membership, до девяти записей")
	}
	if len(filepath.Join(c.IPC, "999", ".s.PGSQL.65535")) >= 104 {
		return errors.New("путь Unix socket слишком длинный")
	}
	peers := c.peers()
	for i, m := range peers {
		if m.ID < 1 || (m.ID > 999 && (c.Node == nil || c.Node.EnrollmentPort == 0 || m.ID != c.Node.Member)) || m.Port < 1024 || m.Port == 5432 || (i > 0 && peers[i-1].ID >= m.ID) {
			return errors.New("member IDs должны быть уникальными и возрастающими, порты выделенными")
		}
		for _, previous := range peers[:i] {
			if m.Port == previous.Port {
				return errors.New("порты участников должны различаться")
			}
		}
	}
	if c.Node != nil {
		if !c.LongHistory {
			return errors.New("P11 требует ограниченный lifecycle reserve long_history")
		}
		if len(c.localMembers()) != 1 || !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(c.Node.Principal) {
			return errors.New("неверная локальная identity P11")
		}
		if c.Node.EnrollmentPort != 0 && (c.Node.Enrollment == nil || c.configuredReplacement(c.Node.Member)) {
			return errors.New("learner_port требует отдельную dynamic identity")
		}
		if enrollment := c.Node.Enrollment; enrollment != nil {
			if !c.Dynamic || !enrollment.Valid() || enrollment.Cluster != protocol.ClusterID(c.Cluster) ||
				enrollment.Member != c.Node.Member || !c.replacementPeer(enrollment.Member) ||
				enrollment.Endpoint != c.localMembers()[0].Peer {
				return errors.New("неверная enrollment identity")
			}
			for i, survivor := range enrollment.Survivors {
				if !enrollment.WitnessBindings[i].Valid() && !slices.ContainsFunc(peers, func(peer Member) bool { return peer.ID == survivor }) {
					return errors.New("enrollment требует deployment endpoints обоих voters")
				}
			}
		}
		for _, path := range []string{c.Node.CA, c.Node.Certificate, c.Node.Key} {
			if !safePath.MatchString(path) || filepath.Clean(path) != path {
				return errors.New("TLS файлы требуют чистых абсолютных путей")
			}
		}
		for i, m := range peers {
			host, port, err := net.SplitHostPort(m.Peer)
			p, invalid := strconv.ParseUint(port, 10, 16)
			if err != nil || invalid != nil || p < 1024 || !regexp.MustCompile(`^[a-zA-Z0-9.:-]+$`).MatchString(host) {
				return errors.New("peer требует выделенный адрес host:port")
			}
			for _, previous := range peers[:i] {
				if previous.Peer == m.Peer {
					return errors.New("peer endpoints должны различаться")
				}
			}
		}
	}
	if c.TickMS < 20 || c.TickMS > 200 || c.OperationMS < 800 || c.OperationMS > 10000 {
		return errors.New("tick_ms вне [20,200] или operation_ms вне [800,10000]")
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("неверный log_level")
	}
	return nil
}

func (c Config) localMembers() []Member {
	if c.Node == nil {
		return c.Members[:]
	}
	for _, m := range c.peers() {
		if m.ID == c.Node.Member {
			return []Member{m}
		}
	}
	return nil
}

func (c Config) peers() []Member {
	peers := append(c.Members[:3:3], c.Replacements...)
	if c.Node != nil && c.Node.EnrollmentPort != 0 && c.Node.Enrollment != nil {
		peers = append(peers, Member{ID: c.Node.Member, Peer: c.Node.Enrollment.Endpoint, Port: c.Node.EnrollmentPort})
	}
	return peers
}

func (c Config) replacementPeer(id protocol.MemberID) bool {
	return c.configuredReplacement(id) || c.Node != nil && c.Node.EnrollmentPort != 0 && c.Node.Member == id
}

func (c Config) configuredReplacement(id protocol.MemberID) bool {
	return slices.ContainsFunc(c.Replacements, func(m Member) bool { return m.ID == id })
}

func (c Config) memberPath(m Member, item string) string {
	return filepath.Join(c.Directory, strconv.FormatUint(uint64(m.ID), 10), item)
}

func (c Config) socketDir(m Member) string {
	return filepath.Join(c.IPC, strconv.FormatUint(uint64(m.ID), 10))
}

func (c Config) ticker() time.Duration  { return time.Duration(c.TickMS) * time.Millisecond }
func (c Config) timeout() time.Duration { return time.Duration(c.OperationMS) * time.Millisecond }

func (c Config) id(m Member) gcs.Identity {
	return gcs.Identity{Cluster: protocol.ClusterID(c.Cluster), Member: m.ID, Epoch: 1, DevelopmentCapacity: c.LongHistory, DynamicMembership: c.Dynamic,
		Voters: [3]protocol.MemberID{c.Members[0].ID, c.Members[1].ID, c.Members[2].ID}, Version: manifest.ProtocolVersion()}
}

func (c Config) apply(m Member, generation, server string) remoteapply.Config {
	return c.applyAt(m, generation, server, 1)
}

func (c Config) applyAt(m Member, generation, server string, epoch protocol.MembershipEpoch) remoteapply.Config {
	return remoteapply.Config{Cluster: protocol.ClusterID(c.Cluster), Database: c.Database, User: workerUser,
		Origin: gcs.Origin{Member: m.ID, Epoch: epoch, Generation: generation},
		PGData: c.memberPath(m, "data"), SocketDir: c.socketDir(m), Port: m.Port,
		LockTimeout: 100 * time.Millisecond, QualifiedServerSHA256: server}
}

func digest(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	sum := sha256.New()
	if _, err := io.Copy(sum, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

type postgresBuildStamp struct {
	Server    string   `json:"server_sha256"`
	Extension string   `json:"extension_sha256,omitempty"`
	Configure []string `json:"configure"`
	Patch     struct {
		Name string `json:"patch_set"`
		ABI  uint32 `json:"hook_abi"`
	} `json:"patch"`
	Postgres struct {
		Version string `json:"version"`
	} `json:"postgres"`
}

func (c Config) postgresStamp() (postgresBuildStamp, error) {
	var stamp postgresBuildStamp
	body, err := os.ReadFile(filepath.Join(filepath.Dir(c.Postgres), "postgres-build.json"))
	if err != nil {
		return stamp, err
	}
	if err := json.Unmarshal(body, &stamp); err != nil {
		return stamp, err
	}
	supported := (stamp.Patch.Name == "p91-core-1" && stamp.Patch.ABI == 4) ||
		(stamp.Patch.Name == "p122a-core-1" && stamp.Patch.ABI == 5)
	if !supported || stamp.Postgres.Version != "18.4" || !slices.Contains(stamp.Configure, "--with-ssl=openssl") {
		return stamp, errors.New("требуется PostgreSQL 18.4 с согласованным patch set / hook ABI 4 или 5 и OpenSSL")
	}
	return stamp, nil
}

// executionProfile проверяет применимость явного opt-in до запуска GCS и PG.
func (c Config) executionProfile(stamp postgresBuildStamp) (bool, error) {
	execution := os.Getenv("MMDB_P122D_EXECUTION") == "1"
	commit := os.Getenv("MMDB_P122E_COMMIT") == "1"
	pending := os.Getenv("MMDB_P123_PENDING") == "1"
	if !execution && !commit && !pending {
		return false, nil
	}
	if !execution || !commit || stamp.Patch.ABI != 5 || !c.Dynamic || !c.ReadTrial ||
		os.Getenv("MMDB_ATOMIC_AUTO_TRIAL") != "1" || os.Getenv("MMDB_RELEASE_FRESHNESS_TRIAL") != "1" {
		return false, errors.New("execution opt-in требует ABI 5, read trial, dynamic membership, atomic AUTO и release freshness")
	}
	return true, nil
}

func (c Config) artifact() (artifact, error) {
	var result artifact
	stamp, err := c.postgresStamp()
	if err != nil {
		return result, err
	}
	result.Server, err = digest(filepath.Join(c.Postgres, "bin", "postgres"))
	if err != nil || result.Server != stamp.Server {
		return result, fmt.Errorf("несовместимый SHA PostgreSQL: %v", err)
	}
	result.Extension, err = digest(filepath.Join(c.Postgres, "lib", "postgresql", "mmdb.so"))
	if err == nil && stamp.Extension != "" && result.Extension != stamp.Extension {
		return result, errors.New("несовместимый SHA mmdb.so")
	}
	return result, err
}

func (c Config) readInstallation() (installation, error) {
	var saved installation
	st, err := os.Lstat(c.Directory)
	if err != nil {
		return saved, err
	}
	if !st.IsDir() || st.Mode().Perm() != 0700 {
		return saved, errors.New("требуется частный каталог bootstrap")
	}
	body, err := os.ReadFile(filepath.Join(c.Directory, "installation.json"))
	if err != nil {
		return saved, err
	}
	if err := json.Unmarshal(body, &saved); err != nil {
		return saved, err
	}
	if saved.Version > 1 || saved.Version == 1 && (saved.Previous == (artifact{}) || saved.Previous.Server != saved.Artifact.Server) ||
		saved.Version == 0 && saved.Previous != (artifact{}) || len(saved.Principal) != 32 {
		return saved, errors.New("несовместимая запись installation")
	}
	return saved, nil
}

func (c Config) installed() (installation, error) {
	saved, err := c.readInstallation()
	if err != nil {
		return saved, err
	}

	actual, err := c.artifact()
	if err != nil {
		return saved, err
	}
	if !reflect.DeepEqual(saved.Config, c) || saved.Artifact != actual || len(saved.Principal) != 32 {
		return saved, errors.New("конфигурация или артефакт не совпадают с bootstrap")
	}
	return saved, nil
}
