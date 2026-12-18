// Package protocol определяет семантические поля протокола без сетевого кодирования.
package protocol

import (
	"fmt"
	"strings"

	"mmdb/protocol/manifest"
	"mmdb/src/foundation"
)

type ClusterID string
type MemberID uint64
type MembershipEpoch uint64
type RequestID string
type TransactionID string

type Envelope struct {
	Version uint32
	Cluster ClusterID
	Member  MemberID
	Epoch   MembershipEpoch
	Request RequestID
}

func (e Envelope) Validate() error {
	if version := manifest.ProtocolVersion(); e.Version != version {
		return foundation.Wrap(foundation.IncompatibleVersion, "protocol.validate", fmt.Errorf("версия %d, требуется %d", e.Version, version))
	}
	if strings.TrimSpace(string(e.Cluster)) == "" || e.Member == 0 || e.Epoch == 0 ||
		strings.TrimSpace(string(e.Request)) == "" {
		return foundation.Wrap(foundation.InvalidIdentity, "protocol.validate", fmt.Errorf("требуются cluster, member, epoch и request"))
	}
	return nil
}
