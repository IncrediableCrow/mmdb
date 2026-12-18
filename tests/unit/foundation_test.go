package unit_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"mmdb/protocol"
	"mmdb/protocol/manifest"
	"mmdb/src/foundation"
)

func TestConfig(t *testing.T) {
	input, err := os.ReadFile("testdata/config.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := foundation.DecodeConfig(strings.NewReader(string(input))); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		"{}", "null", string(input) + "{}",
		strings.Replace(string(input), "/var/lib/mmdb-test-fixture", "relative", 1),
		strings.Replace(string(input), "info", "other", 1),
		strings.Replace(string(input), "log_level", "unexpected", 1),
	} {
		if _, err := foundation.DecodeConfig(strings.NewReader(invalid)); foundation.Classify(err) != foundation.InvalidConfiguration {
			t.Fatalf("не отклонён ошибочный fixture %s: %v", invalid, err)
		}
	}
}

func TestProtocol(t *testing.T) {
	var version struct{ Protocol uint32 }
	if err := json.Unmarshal([]byte(manifest.JSON()), &version); err != nil {
		t.Fatal(err)
	}
	envelope := protocol.Envelope{Version: version.Protocol, Cluster: "fixture", Member: 1, Epoch: 1, Request: "request-1"}
	if err := envelope.Validate(); err != nil {
		t.Fatal(err)
	}
	envelope.Version++
	if err := envelope.Validate(); foundation.Classify(err) != foundation.IncompatibleVersion {
		t.Fatal(err)
	}
	envelope.Version--
	envelope.Epoch = 0
	if err := envelope.Validate(); foundation.Classify(err) != foundation.InvalidIdentity {
		t.Fatal(err)
	}
}

func TestErrors(t *testing.T) {
	cause := errors.New("приватная причина")
	for _, kind := range []foundation.Kind{
		foundation.InvalidConfiguration, foundation.UnsupportedCapability, foundation.IncompatibleVersion,
		foundation.IncompatibleABI, foundation.TemporaryUnavailable, foundation.QuorumUnavailable,
		foundation.UnknownOutcome, foundation.UnknownCommandOutcome, foundation.StorageFailure, foundation.InvalidIdentity, foundation.StaleState,
		foundation.IntegrityViolation, foundation.Internal,
	} {
		err := fmt.Errorf("conformance: %w", foundation.Wrap(kind, "fixture", cause))
		if !errors.Is(err, cause) || foundation.Classify(err) != kind || strings.Contains(err.Error(), cause.Error()) {
			t.Fatal(err)
		}
	}
	if foundation.Classify(cause) != foundation.Internal || foundation.Classify(nil) != "" {
		t.Fatal("неверная классификация общей ошибки")
	}
}
