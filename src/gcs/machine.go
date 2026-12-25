package gcs

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/observability"
)

const (
	StateVersion    = 1
	RecordProbe     = "record_probe"
	ProbeCapability = "probe-v1"
	maxCommandBytes = 16 << 10
)

type CommandID string

type Command struct {
	Envelope protocol.Envelope
	ID       CommandID
	Type     string
	Required []string
	Value    string
}

type Result struct {
	ID          CommandID
	Index       uint64
	Term        uint64
	Value       string
	Transaction *TransactionOutcome `json:",omitempty"`
	Rejection   string              `json:",omitempty"`
}

type commandEntry struct {
	StateVersion uint32
	Command      Command
}

type record struct {
	command       Command
	result        Result
	transient     bool
	archiveReplay bool
	summary       *decisionSummary
}

type machine struct {
	metrics                *observability.Recorder
	updatedAtomicRecords   []record
	archiveApplyError      error
	installActiveArchive   ActiveArchiveInstaller
	removedArchiveCommands []CommandID
	replayedArchive        []byte
	watchArchiveDigest     string
	watchArchiveMaterial   []byte
	watchArchive           OutcomeArchivePublication
	replaying              bool
	semanticReplay         *snapshotReplayStore
	membership             Membership
	configHistory          []membershipEntry
	identity               Identity
	applied                uint64
	records                map[CommandID]record
	transactions           *transactionState
}

func newMachine(id Identity) *machine {
	m := genesis(id)
	if id.DynamicMembership && !m.voter(id.Member) {
		// Learner начинает принимать только snapshot от genesis voters.
		m.Voters = [3]protocol.MemberID{}
	}
	return &machine{identity: id, membership: m, records: make(map[CommandID]record), transactions: newTransactions()}
}

func member(id Identity, n protocol.MemberID) bool { return n != 0 && slices.Contains(id.Voters[:], n) }

func validate(id Identity, c Command) error {
	if err := c.Envelope.Validate(); err != nil {
		return err
	}
	isLearner := c.Envelope.Member == id.learner && id.learner != 0
	if c.Envelope.Cluster != id.Cluster || c.Envelope.Epoch != id.Epoch ||
		(!member(id, c.Envelope.Member) && !isLearner) || strings.TrimSpace(string(c.ID)) == "" ||
		len(c.ID) > 128 || len(c.Envelope.Request) > 128 {
		return foundation.Wrap(foundation.InvalidIdentity, "gcs.command.identity", nil)
	}
	if isOperationalRetry(c.Type) {
		q, err := decodeAtomicRetry(c.Value)
		if err != nil || !id.DynamicMembership || !id.DevelopmentCapacity || q.Owner.Member != c.Envelope.Member || len(c.Required) != 0 {
			return foundation.Wrap(foundation.InvalidIdentity, "gcs.atomic_retry.command", err)
		}
		if c.Type == legacyAtomicRetryCommand {
			inner, _ := decodeTransaction(q.Admission)
			if q.Runtime != 0 || q.Phase == "execute" && inner.Operation != RegisterAndAdmit ||
				q.Phase != "reserve" && q.Phase != "execute" && q.Phase != "close" {
				return foundation.Wrap(foundation.IncompatibleVersion, "gcs.atomic_retry.legacy_shape", nil)
			}
		}
		return nil
	}
	if c.Type == transactionCommand || c.Type == readBarrier {
		if len(c.Required) != 0 || len(c.Value) > maxCommandBytes {
			return foundation.Wrap(foundation.InvalidConfiguration, "gcs.transaction.size", nil)
		}
		if c.Type == readBarrier && c.Value == "" {
			return nil
		}
		if c.Type == transactionCommand {
			if q, err := decodeTransaction(c.Value); err == nil {
				if q.FreshnessVersion != 0 {
					return foundation.Wrap(foundation.IncompatibleVersion, "gcs.freshness.typed_producer", nil)
				}
				if q.Operation == RegisterAndAdmit && (!id.DynamicMembership || !id.DevelopmentCapacity || q.ID != "" || q.Token != (GrantToken{})) {
					return foundation.Wrap(foundation.UnsupportedCapability, "gcs.atomic_admission.profile_or_shape", nil)
				}
				if (lifecycleOperation(q.Operation) || q.Operation == RegisterAndAdmit || checkpointOperation(q.Operation) || isLearner || q.Origin.Member == id.learner && id.learner != 0) &&
					q.Origin.Member != c.Envelope.Member {
					return foundation.Wrap(foundation.InvalidIdentity, "gcs.lifecycle.submitter", nil)
				}
				if isLearner && q.Operation != RegisterGeneration && q.Operation != AttestLearner &&
					q.Operation != ReleaseRecovery && q.Operation != CancelRecovery {
					return foundation.Wrap(foundation.UnsupportedCapability, "gcs.learner.recovery_only", nil)
				}
				return nil
			}
		}
		return foundation.Wrap(foundation.InvalidConfiguration, "gcs.transaction.encoding", nil)
	}
	if id.DevelopmentCapacity || isLearner || c.Type != RecordProbe || len(c.Required) > 1 ||
		(len(c.Required) == 1 && c.Required[0] != ProbeCapability) {
		return foundation.Wrap(foundation.UnsupportedCapability, "gcs.command.capability", nil)
	}
	if len(c.Value) > 256 || !utf8.ValidString(c.Value) || !utf8.ValidString(string(c.ID)) || !utf8.ValidString(string(c.Envelope.Request)) || !utf8.ValidString(string(c.Envelope.Cluster)) {
		return foundation.Wrap(foundation.InvalidConfiguration, "gcs.command.size", nil)
	}
	return nil
}

func encode(id Identity, c Command) ([]byte, error) {
	if err := validate(id, c); err != nil {
		return nil, err
	}
	data, err := json.Marshal(commandEntry{StateVersion: StateVersion, Command: c})
	if err == nil && len(data) > maxCommandBytes {
		err = foundation.Wrap(foundation.InvalidConfiguration, "gcs.command.size", nil)
	}
	return data, err
}

func same(a, b Command) bool {
	// Request и отправитель могут меняться при повторе той же команды.
	return a.ID == b.ID && a.Type == b.Type && a.Value == b.Value && slices.Equal(a.Required, b.Required)
}

// matches сохраняет точную проверку дедупликации для исторического COMMIT.
func (r record) matches(c Command) bool {
	if r.summary == nil {
		return same(r.command, c)
	}
	q, err := decodeTransaction(c.Value)
	if err != nil || len(q.Material) != r.summary.Size || sha256.Sum256(q.Material) != q.Fingerprint {
		return false
	}
	q.Material = nil
	body, err := json.Marshal(q)
	if err != nil {
		return false
	}
	c.Value = string(body)
	return same(r.command, c)
}

func admissionConflict(c Command, e *pb.Entry) *record {
	return &record{command: c, transient: true, result: Result{
		ID: c.ID, Index: e.GetIndex(), Term: e.GetTerm(), Rejection: "conflicting_key",
	}}
}

func (m *machine) apply(e *pb.Entry) (*record, error) {
	return m.applySnapshotEntry(e, nil)
}

func (m *machine) applySnapshotEntry(e *pb.Entry, summary *decisionSummary) (*record, error) {
	if e.GetIndex() != m.applied+1 || e.GetTerm() == 0 {
		return nil, fmt.Errorf("недопустимая committed позиция %d", e.GetIndex())
	}
	if e.GetType() != pb.EntryNormal {
		_, q, err := DecodeConfigurationEntry(m.identity, e)
		if err != nil {
			return nil, err
		}
		identity := m.membership.identity(m.identity)
		if q.Binding == (MemberBinding{}) && len(m.configHistory) >= MaxReplacementSteps || !m.transactions.quiescent() ||
			(q.Authorization != 0 && len(m.transactions.pins) != 0) ||
			(q.Phase == RemoveVoter && !removalPrerequisites(identity, m.transactions, q)) ||
			(q.Phase == Promote && (!replacementLeaseMatches(m.transactions.maintenance, q) ||
				!m.transactions.recoveredLearner(identity))) {
			return nil, fmt.Errorf("несовместимое состояние перед сменой состава")
		}
		if q.Binding == (MemberBinding{}) && q.Phase == RemoveVoter && containsReplacement(m.identity, m.configHistory, q.ID) {
			return nil, fmt.Errorf("повтор operation identity replacement")
		}
		next, err := m.membership.next(q, e.GetIndex())
		if err != nil {
			return nil, err
		}
		m.membership = next
		m.transactions.executionPermissions = nil
		rebindReadiness(m.transactions, next)
		if q.Binding == (MemberBinding{}) {
			m.configHistory = append(m.configHistory, membershipEntry{e.GetIndex(), e.GetTerm(), bytes.Clone(e.GetData())})
		}
		m.applied = e.GetIndex()
		return nil, nil
	}
	if len(e.GetData()) == 0 {
		m.applied = e.GetIndex()
		return nil, nil
	}
	var decoded commandEntry
	if len(e.GetData()) > maxCommandBytes || json.Unmarshal(e.GetData(), &decoded) != nil {
		return nil, fmt.Errorf("не удалось декодировать entry %d", e.GetIndex())
	}
	if decoded.StateVersion != StateVersion {
		return nil, foundation.Wrap(foundation.IncompatibleVersion, "gcs.apply.state_version", nil)
	}
	c := decoded.Command
	// P2 принимает только кодирование, порождённое этим encoder. Неизвестные
	// поля, повторяющиеся ключи и альтернативное кодирование останавливают apply.
	identity := m.membership.identity(m.identity)
	canonical, err := encode(identity, c)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical, e.GetData()) {
		return nil, fmt.Errorf("несовместимое кодирование entry %d", e.GetIndex())
	}
	if isOperationalRetry(c.Type) {
		return m.applyAtomicRetry(identity, e, c)
	}
	var q TransactionRequest
	if c.Type == transactionCommand {
		q, _ = decodeTransaction(c.Value)
	}
	// Повтор atomic admission не получает результат другого intent.
	atomicAdmission := q.Operation == RegisterAndAdmit
	intentBound := atomicAdmission || q.Operation == AuthorizeReplacement && q.Lifecycle.Allocate != (MemberBinding{})
	var archived *transactionRecord
	if original, exists := m.records[c.ID]; exists {
		m.applied = e.GetIndex()
		if intentBound && !original.matches(c) {
			return admissionConflict(c, e), nil
		}
		return &original, nil
	}
	if archive := m.transactions.projectedArchive; archive != nil && c.Type != readBarrier {
		var tx protocol.TransactionID
		var lifecycle string
		var kind TransactionOperation
		if c.Type == transactionCommand {
			if q.Lifecycle != nil && !m.transactions.usedLifecycle[q.Lifecycle.ID] {
				lifecycle = q.Lifecycle.ID
			}
			kind, tx = q.Operation, q.ID
			if q.Operation == RegisterTransaction || q.Operation == RegisterAndAdmit {
				tx = transactionID(identity.Cluster, q.Key)
			}
			if _, active := m.transactions.records[tx]; active {
				tx = ""
			}
		}
		original, found, previous, retiredOperation, err := archive.resolveApply(c.ID, tx, lifecycle, kind)
		if err != nil {
			return nil, err
		}
		if found {
			m.applied = e.GetIndex()
			if intentBound && !original.matches(c) {
				return admissionConflict(c, e), nil
			}
			original.transient = true
			original.archiveReplay = true
			return &original, nil
		}
		if retiredOperation {
			// Признак действует только для текущей команды apply.
			m.transactions.archivedLifecycle = lifecycle
			defer func() { m.transactions.archivedLifecycle = "" }()
		}
		archived = previous
	}
	m.applied = e.GetIndex()
	r := record{command: c, result: Result{ID: c.ID, Index: e.GetIndex(), Term: e.GetTerm(), Value: c.Value}}
	if c.Type == readBarrier {
		r.transient = true
	} else if c.Type == transactionCommand {
		if m.membership.Epoch != m.identity.Epoch && m.membership.Operation.Authorization == 0 {
			r.result.Value = ""
			r.result.Rejection = "membership_epoch_pending"
			r.transient = true
			return &r, nil
		}
		if q.Operation == AuthorizeReplacement {
			var rejection string
			q, rejection = m.allocateReplacement(q)
			if rejection != "" {
				r.result.Value, r.result.Rejection, r.transient = "", rejection, true
				return &r, nil
			}
		}
		if q.Operation == AuthorizeReplacement && slices.Contains(m.membership.Retired, q.Lifecycle.NewMember) {
			r.result.Value = ""
			r.result.Rejection = "retired_member"
			r.transient = true
			return &r, nil
		}
		if summary != nil && (q.Operation != ChooseDecision || q.Decision != Commit || len(q.Material) != 0 ||
			q.Fingerprint == ([32]byte{}) || !shaTextDigest(summary.Checkpoint) || summary.Size < 1 || summary.Size > MaxWriteSetBytes) {
			return nil, fmt.Errorf("некорректный summary COMMIT")
		}
		dynamicLifecycle := q.Operation == RegisterGeneration && slices.Contains(identity.allocated[:], q.Origin.Member) ||
			q.Operation == AuthorizeReplacement && q.Lifecycle.Allocate != (MemberBinding{}) ||
			(q.Operation == CancelReplacement || q.Operation == CompleteReplacement) &&
				m.transactions.maintenance != nil && m.transactions.maintenance.Binding != (MemberBinding{})
		prior := m.transactions.materialFloor
		var out TransactionOutcome
		var code string
		var changed bool
		if q.Operation == RetireActiveArchive || q.Operation == ActivateArchiveDelta {
			code, changed, err = m.retireActiveArchive(identity, e.GetIndex(), q)
			if err != nil {
				m.applied = e.GetIndex() - 1
				return nil, err
			}
		} else if q.Operation == AcknowledgeArchiveDelta {
			out, code, changed = m.acknowledgeArchiveDelta(identity, e.GetIndex(), q)
		} else if q.Operation == AcknowledgeOutcomeArchive {
			out, code, changed = m.acknowledgeOutcomeArchive(identity, e.GetIndex(), q)
			if m.archiveApplyError != nil {
				m.applied = e.GetIndex() - 1
				return nil, m.archiveApplyError
			}
		} else if (checkpointOperation(q.Operation)) && q.Checkpoint != nil {
			cert, found, lookupErr := m.transactions.resolveCertificate(q.Checkpoint.ID)
			if lookupErr != nil {
				m.applied = e.GetIndex() - 1
				return nil, lookupErr
			}
			out, code, changed = m.transactions.checkpointTransitionKnown(identity, e.GetIndex(), q, found && cert.RetiredIndex != 0)
		} else {
			out, code, changed = m.transactions.transitionResolved(identity, e.GetIndex(), q, summary != nil, m.replaying, archived, m.metrics)
		}
		if summary != nil && changed {
			tx := m.transactions.records[q.ID]
			tx.MaterialSize = summary.Size
			m.transactions.records[q.ID] = tx
		}
		if changed && (q.Operation == RetireMWS || q.Operation == RefreshRetention) {
			if err := m.summarizeRetirement(prior); err != nil {
				return nil, err
			}
		}
		r.result.Value = ""
		r.result.Transaction = &out
		r.result.Rejection = code
		r.transient = !changed || dynamicLifecycle
		if changed && !dynamicLifecycle {
			r.summary = summary
			cost := retainedTransactionBytes(m.identity, c, r.result)
			if summary != nil {
				// JSON snapshot хранит base64 внутри строки Command.Value.
				cost += base64.StdEncoding.EncodedLen(summary.Size)
			}
			m.transactions.historyBytes += cost
		}
	}
	if !r.transient {
		m.records[c.ID] = r
	}
	return &r, nil
}
