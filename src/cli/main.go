package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"runtime/debug"

	"mmdb/protocol/manifest"
	"mmdb/src/foundation"
	"mmdb/src/integration"
)

func main() {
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
