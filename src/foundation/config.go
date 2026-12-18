package foundation

import (
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strings"
)

type Config struct {
	ClusterID     string `json:"cluster_id"`
	LogicalNodeID string `json:"logical_node_id"`
	StateDir      string `json:"state_dir"`
	LogLevel      string `json:"log_level"`
}

func DecodeConfig(input io.Reader) (Config, error) {
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	var config Config
	if err := decoder.Decode(&config); err != nil {
		return Config{}, Wrap(InvalidConfiguration, "config.decode", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return Config{}, Wrap(InvalidConfiguration, "config.decode", fmt.Errorf("требуется ровно один JSON object"))
	}
	if strings.TrimSpace(config.ClusterID) == "" || strings.TrimSpace(config.LogicalNodeID) == "" {
		return Config{}, Wrap(InvalidConfiguration, "config.identity", fmt.Errorf("требуются cluster_id и logical_node_id"))
	}
	if !filepath.IsAbs(config.StateDir) || filepath.Clean(config.StateDir) == "/" {
		return Config{}, Wrap(InvalidConfiguration, "config.state_dir", fmt.Errorf("требуется абсолютный путь к отдельному каталогу"))
	}
	switch config.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, Wrap(InvalidConfiguration, "config.log_level", fmt.Errorf("допустимы debug, info, warn, error"))
	}
	return config, nil
}
