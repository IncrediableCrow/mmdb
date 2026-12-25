package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"syscall"

	"mmdb/protocol/manifest"
	"mmdb/src/foundation"
	"mmdb/src/integration"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "metrics", "diagnostics":
			if err := monitoring(os.Args[1], os.Args[2:], os.Stdout); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		case "operate":
			path := "/etc/mmdb/mmdb.conf"
			if len(os.Args) == 3 {
				path = os.Args[2]
			} else if len(os.Args) != 2 {
				fmt.Fprintln(os.Stderr, "operate [CONFIG]")
				os.Exit(2)
			}
			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()
			if err := integration.ServeInitializedNode(ctx, path); err != nil {
				fmt.Fprintln(os.Stderr, err)
				var startup *integration.StartupError
				if errors.As(err, &startup) {
					os.Exit(78)
				}
				os.Exit(1)
			}
			return
		case "init", "init-agent", "status", "health", "nodes", "add", "remove", "replace", "can-stop", "prepare-stop", "cancel-stop", "stop-status", "execute-stop", "versions", "upgrade", "upgrade-status", "rollback", "recovery":
			exe, err := os.Executable()
			if err == nil {
				exe, err = filepath.EvalSymlinks(exe)
			}
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			path := filepath.Join(filepath.Dir(filepath.Dir(exe)), "libexec", "initialize.py")
			// Exec сохраняет lifecycle управляющей команды и доставку сигналов.
			// Versioned installation остаётся immutable при импорте Python modules.
			if err := syscall.Exec("/usr/bin/python3", append([]string{"python3", "-B", path}, os.Args[1:]...), os.Environ()); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		}
	}
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Print(manifest.JSON())
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "cluster" {
		if err := clusterCommand(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			var startup *integration.StartupError
			if os.Getenv("MMDB_SERVICE_MANAGED") == "1" && errors.As(err, &startup) {
				os.Exit(78)
			}
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "validate-config" {
		if _, err := foundation.DecodeConfig(os.Stdin); err != nil {
			revision := "unavailable"
			if info, ok := debug.ReadBuildInfo(); ok {
				for _, setting := range info.Settings {
					if setting.Key == "vcs.revision" {
						revision = setting.Value
					}
				}
			}
			logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
			logger.Error("config_validation_failed",
				"event", "config_validation_failed", "component", "mmdbctl", "version", manifest.Version(),
				"revision", revision, "architecture", runtime.GOARCH,
				"error_class", foundation.Classify(err), "operation", err.Error())
			os.Exit(1)
		}
		fmt.Println("Конфигурация корректна")
		return
	}
	fmt.Fprintln(os.Stderr, "Использование: mmdbctl version | mmdbctl validate-config < config.json | mmdbctl cluster <операция> <config.json>")
	os.Exit(2)
}
