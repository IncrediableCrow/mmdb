package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mmdb/src/observability"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

type InitializationDefaults struct {
	Metrics              observability.Config `json:"metrics,omitempty"`
	ReplacementAddresses []string             `json:"replacement_addresses,omitempty"`
	BootstrapPeers       map[string]string    `json:"bootstrap_peers,omitempty"`
	StateRoot            string               `json:"state_root"`
	RuntimeRoot          string               `json:"runtime_root"`
	LegacyConfig         string               `json:"legacy_config"`
	PKIRoot              string               `json:"pki_root"`
	AdvertisedAddress    string               `json:"advertised_address"`
	PeerPort             uint16               `json:"peer_port"`
	PostgresPort         uint16               `json:"postgres_port"`
	ManagementAddress    string               `json:"management_address,omitempty"`
	ManagementPort       uint16               `json:"management_port,omitempty"`
	SSHConfig            string               `json:"ssh_config,omitempty"`
}

type initializationLaunch struct {
	Version int    `json:"version"`
	Config  string `json:"config"`
	Phase   string `json:"phase"`
}

func ReadInitializationDefaults(path string) (InitializationDefaults, error) {
	var d InitializationDefaults
	data, err := os.ReadFile(path)
	if err != nil {
		return d, err
	}
	if err = json.Unmarshal(data, &d); err != nil {
		return d, err
	}
	for _, p := range []string{d.StateRoot, d.RuntimeRoot, d.LegacyConfig, d.PKIRoot} {
		if !safePath.MatchString(p) || filepath.Clean(p) != p {
			return d, errors.New("неверный путь конфигурации сервиса")
		}
	}
	if d.ManagementPort == 0 {
		d.ManagementPort = 57432
	}
	if d.ManagementPort == d.PeerPort || (d.ManagementPort >= d.PostgresPort && d.ManagementPort <= d.PostgresPort+2) {
		return d, errors.New("management port занят")
	}
	if d.StateRoot == d.RuntimeRoot || d.PeerPort == 0 || d.PostgresPort == 0 || d.PostgresPort > 65533 ||
		(d.PeerPort >= d.PostgresPort && d.PeerPort <= d.PostgresPort+2) {
		return d, errors.New("несовместимые каталоги или порты")
	}
	if d.Metrics.Enabled {
		p := d.Metrics.Port
		if p == 0 {
			p = observability.DefaultPort
		}
		if p == d.PeerPort || p == d.ManagementPort || p >= d.PostgresPort && p <= d.PostgresPort+2 {
			return d, errors.New("metrics port занят")
		}
	}
	return d, nil
}

func readLaunch(d InitializationDefaults) (initializationLaunch, error) {
	var launch initializationLaunch
	data, err := os.ReadFile(filepath.Join(d.StateRoot, "initialization", "launch.json"))
	if err != nil {
		return launch, err
	}
	if err = json.Unmarshal(data, &launch); err != nil {
		return launch, err
	}
	if launch.Version != 1 || !safePath.MatchString(launch.Config) ||
		filepath.Clean(launch.Config) != launch.Config || filepath.Dir(launch.Config) != filepath.Join(d.StateRoot, "initialization") ||
		(launch.Phase != "prepare" && launch.Phase != "hold" && launch.Phase != "sequential" && launch.Phase != "multimaster") {
		return launch, errors.New("несовместимая запись запуска")
	}
	return launch, nil
}

// Waiting endpoint доступен лишь владельцу private runtime directory.
// Он не принимает административные операции и не создаёт cluster identity.
func waitInitialization(ctx context.Context, d InitializationDefaults, held *initializationLaunch) (initializationLaunch, error) {
	if err := privateIPC(d.RuntimeRoot); err != nil {
		return initializationLaunch{}, err
	}
	socketPath := filepath.Join(d.RuntimeRoot, "init.sock")
	// Активный IPC нельзя удалять даже при ошибке внешней файловой системы.
	if conn, err := net.DialTimeout("unix", socketPath, 200*time.Millisecond); err == nil {
		_ = conn.Close()
		return initializationLaunch{}, errors.New("initialization IPC уже обслуживается")
	} else if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ECONNREFUSED) {
		return initializationLaunch{}, err
	}
	listener, err := localSocket(socketPath)
	if err != nil {
		return initializationLaunch{}, err
	}
	defer listener.Close()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		launch, err := readLaunch(d)
		if err == nil && (held == nil || launch != *held) {
			return launch, nil
		}
		if err != nil && (held != nil || !errors.Is(err, os.ErrNotExist)) {
			return launch, err
		}
		// Только наличие durable intent отличает новую установку.
		waitingMetrics(observability.FromContext(ctx))
		state := "WAITING_FOR_INIT"
		if _, err := os.Stat(filepath.Join(d.StateRoot, "initialization", "plan.json")); err == nil {
			state = "INITIALIZING"
		} else if !errors.Is(err, os.ErrNotExist) {
			state = "FAILED"
		} else {
			entries, err := os.ReadDir(d.StateRoot)
			if err != nil {
				state = "FAILED"
			}
			for _, entry := range entries {
				if entry.Name() != "initialization" {
					state = "FAILED"
				}
			}
		}
		listener.SetDeadline(time.Now().Add(100 * time.Millisecond))
		conn, err := listener.AcceptUnix()
		if err == nil {
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			_ = json.NewEncoder(conn).Encode(map[string]any{
				"version": 1, "state": state, "service_running": true,
				"runtime_initialized": false, "postgresql_observed_online": false,
				"gcs_operational": false, "quorum": false, "authoritative": false,
				"admission": "blocked",
			})
			_ = conn.Close()
		} else if n, ok := err.(net.Error); !ok || !n.Timeout() {
			return launch, err
		}
		select {
		case <-ctx.Done():
			return launch, ctx.Err()
		case <-tick.C:
		}
	}
}

// ServeInitializedNode сохраняет единственного владельца Run.
func ServeInitializedNode(ctx context.Context, path string) error {
	d, err := ReadInitializationDefaults(path)
	if err != nil {
		return &StartupError{err}
	}
	metrics, stopMetrics, metricsErr := observability.Start(d.Metrics)
	if metricsErr != nil {
		slog.Warn("metrics_listener_unavailable", "error", metricsErr)
	}
	defer stopMetrics()
	if metrics != nil {
		ctx = observability.WithRecorder(ctx, metrics)
	}
	// Пока transition не закончен всеми voters, штатный запуск выбранной
	// версии остаётся закрытым независимо от наличия quorum.
	var upgrade struct {
		Phase string `json:"phase"`
	}
	if data, err := os.ReadFile(filepath.Join(d.StateRoot, "initialization", "offline-upgrade.json")); err == nil {
		if json.Unmarshal(data, &upgrade) != nil || upgrade.Phase != "START_REQUESTED" && upgrade.Phase != "COMPLETED" &&
			upgrade.Phase != "REQUESTED" && upgrade.Phase != "CANCELLED" {
			return &StartupError{errors.New("offline upgrade: требуется завершение согласованного окна")}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return &StartupError{err}
	}
	if _, err := os.Stat(d.LegacyConfig); err == nil {
		// Ранее установленный узел сохраняет прежний config и flags.
		if _, err := os.Stat(filepath.Join(d.StateRoot, "initialization", "plan.json")); !errors.Is(err, os.ErrNotExist) {
			return &StartupError{errors.New("конфликт legacy и initialization state")}
		}
		c, err := ReadConfig(d.LegacyConfig)
		if err != nil {
			return &StartupError{err}
		}
		_ = os.Setenv("MMDB_SERVICE_MANAGED", "1")
		return Run(ctx, c)
	} else if !errors.Is(err, os.ErrNotExist) {
		return &StartupError{err}
	}
	if err := privateIPC(d.RuntimeRoot); err != nil {
		return &StartupError{err}
	}
	lock, err := os.OpenFile(filepath.Join(d.RuntimeRoot, "initialization.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return &StartupError{err}
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return &StartupError{err}
	}
	stopManagement, err := startManagement(ctx, d, path)
	if err != nil {
		return &StartupError{err}
	}
	defer stopManagement()
	_ = os.Remove(filepath.Join(d.RuntimeRoot, "phase.json"))
	launch, err := waitInitialization(ctx, d, nil)
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return &StartupError{err}
	}
	flags := []string{"MMDB_ATOMIC_AUTO_TRIAL", "MMDB_RELEASE_FRESHNESS_TRIAL", "MMDB_P122D_EXECUTION", "MMDB_P122E_COMMIT", "MMDB_P123_PENDING", "MMDB_P12_WITNESS_WAIT", "MMDB_P12_COMPLETION_REUSE", "MMDB_P12_RELEASE_COORDINATION"}
	original := map[string]string{}
	for _, k := range flags {
		original[k] = os.Getenv(k)
	}
	for {
		if launch.Phase == "hold" {
			// Все runtime прежнего профиля должны завершиться до активации.
			phasePath := filepath.Join(d.RuntimeRoot, "phase.json")
			body, err := json.Marshal(launch)
			if err != nil {
				return err
			}
			if err := os.WriteFile(phasePath, body, 0600); err != nil {
				return err
			}
			next, err := waitInitialization(ctx, d, &launch)
			_ = os.Remove(phasePath)
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return err
			}
			if next.Config != launch.Config || (next.Phase != "sequential" && next.Phase != "multimaster") {
				return errors.New("неразрешённая активация профиля")
			}
			launch = next
		}
		for _, k := range flags {
			_ = os.Unsetenv(k)
		}
		if launch.Phase == "multimaster" {
			for _, k := range flags[:4] {
				_ = os.Setenv(k, "1")
			}
			for _, k := range flags[4:] {
				if original[k] != "" {
					_ = os.Setenv(k, original[k])
				}
			}
		}
		c, err := ReadConfig(launch.Config)
		if err != nil {
			return &StartupError{err}
		}
		_ = os.Setenv("MMDB_SERVICE_MANAGED", "1")
		runCtx, cancel := context.WithCancel(ctx)
		changed := make(chan error, 1)
		go func(current initializationLaunch) {
			tick := time.NewTicker(200 * time.Millisecond)
			defer tick.Stop()
			defer cancel()
			for {
				select {
				case <-runCtx.Done():
					changed <- nil
					return
				case <-tick.C:
					next, err := readLaunch(d)
					if err != nil {
						changed <- err
						return
					}
					if next != current {
						if current.Phase != "prepare" || next.Config != current.Config || next.Phase != "hold" {
							changed <- errors.New("неразрешённая смена запуска")
							return
						}
						changed <- nil
						return
					}
				}
			}
		}(launch)
		// Маркер наблюдения относится только к текущей попытке Run.
		// Он не заменяет authoritative READY.
		phasePath := filepath.Join(d.RuntimeRoot, "phase.json")
		body, err := json.Marshal(launch)
		if err != nil {
			cancel()
			<-changed
			return err
		}
		if err := os.WriteFile(phasePath, body, 0600); err != nil {
			cancel()
			<-changed
			return err
		}
		err = Run(runCtx, c)
		_ = os.Remove(phasePath)
		cancel()
		watchErr := <-changed
		if err != nil {
			return err
		}
		if watchErr != nil {
			return fmt.Errorf("initialization launch: %w", watchErr)
		}
		if ctx.Err() != nil {
			return nil
		}
		next, err := readLaunch(d)
		if err != nil {
			return err
		}
		if next == launch {
			return nil
		}
		if launch.Phase != "prepare" || next.Config != launch.Config || next.Phase != "hold" {
			return errors.New("неразрешённая смена запуска")
		}
		launch = next
	}
}

// CheckBootstrapInstallation переиспользует точную проверку installation.
func CheckBootstrapInstallation(c Config) error {
	_, err := c.installed()
	return err
}

func CheckBootstrapArtifact(c Config) (string, string, error) {
	a, err := c.artifact()
	if err != nil {
		return "", "", err
	}
	stamp, err := c.postgresStamp()
	if err != nil {
		return "", "", err
	}
	if stamp.Patch.ABI != 5 {
		return "", "", errors.New("требуется hook ABI 5")
	}
	return a.Server, a.Extension, nil
}
