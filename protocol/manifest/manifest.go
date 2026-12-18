package manifest

import (
	_ "embed"
	"encoding/json"
)

//go:embed versions.json
var raw string

func JSON() string { return raw }

func Version() string {
	var data struct {
		Version string `json:"mmdb_version"`
	}
	if err := json.Unmarshal([]byte(raw), &data); err != nil {
		panic(err)
	}
	return data.Version
}

func ProtocolVersion() uint32 {
	var data struct{ Protocol uint32 }
	if err := json.Unmarshal([]byte(raw), &data); err != nil {
		panic(err)
	}
	return data.Protocol
}
