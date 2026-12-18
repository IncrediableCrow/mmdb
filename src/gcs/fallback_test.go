package gcs

import (
	"testing"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

func TestConfirmedRecoveryDeliveryScope(t *testing.T) {
	s := newTransactions()
	identity := Identity{Cluster: "fallback", Voters: [3]protocol.MemberID{1, 2, 3}, Epoch: 1, DynamicMembership: true, DevelopmentCapacity: true}
	donor := Origin{Member: 1, Epoch: 1, Generation: "donor"}
	receiver := Origin{Member: 3, Epoch: 1, Generation: "receiver"}
	s.readiness[1] = Readiness{Origin: donor, Ready: true, Watermark: 2}
	s.readiness[3] = Readiness{Origin: receiver, Ready: true, Watermark: 1}
	s.floor, s.sequence = 2, 2
	key := TransactionKey{Scope: TransactionScope{Database: "probe"}}
	s.records["first"] = transactionRecord{Key: key, Material: []byte("first"), TransactionOutcome: TransactionOutcome{ID: "first", Decision: Commit, Sequence: 1, Released: true}}
	s.records["last"] = transactionRecord{Key: key, Material: []byte("last"), TransactionOutcome: TransactionOutcome{ID: "last", Decision: Commit, Sequence: 2, Released: true}}

	request := TransactionRequest{Origin: donor, Operation: LimitRecoveryDelivery,
		Lifecycle: &LifecycleRequest{ID: "delivery", Receiver: receiver, Database: "probe", Through: 2}}
	s.active = "in-flight"
	if _, reason, changed := s.lifecycle(identity, 3, request); changed || reason != "invalid_recovery_delivery" {
		t.Fatal(reason)
	}
	s.active = ""
	if _, reason, changed := s.lifecycle(identity, 4, request); !changed || reason != "" {
		t.Fatal(reason)
	}
	if s.readiness[3].Ready || !s.clone().deliveryBlocks(3) {
		t.Fatal("ограничение не закрывает readiness или потеряно при clone")
	}
	_, err := s.recoveryDecisions(identity, RecoveryView{Target: s.readiness[3]}, "probe", 3, "", false)
	if foundation.Classify(err) != foundation.UnsupportedCapability {
		t.Fatal("выдан закрытый MWS", err)
	}
	_, err = s.recoveryDecisions(identity, RecoveryView{Target: s.readiness[1]}, "probe", 1, "", false)
	if err != nil {
		t.Fatal("ограничение затронуло healthy donor", err)
	}
	v, err := s.recoveryDecisions(identity, RecoveryView{Target: s.readiness[3]}, "probe", 3, "", true)
	if err != nil || len(v.Decisions) != 2 || v.Decisions[1].Outcome.ID != "last" ||
		len(v.Decisions[1].Material) != 0 || string(s.records["last"].Material) != "last" {
		t.Fatal("изменены authoritative records либо выдан закрытый MWS", v, err)
	}
	_, reason, changed := s.updateReadiness(identity, TransactionRequest{Operation: PublishReadiness, Origin: receiver, Ready: true, Watermark: 2, EvidenceVersion: 2})
	if changed || reason != "required_recovery_material" {
		t.Fatal(reason)
	}
	next := receiver
	next.Generation = "next"
	_, reason, changed = s.updateReadiness(identity, TransactionRequest{Operation: RegisterGeneration, Origin: next, PriorGeneration: receiver.Generation})
	if changed || reason != "required_recovery_pin" {
		t.Fatal(reason)
	}
	membership := Membership{Voters: identity.Voters, Epoch: 7}
	rebindReadiness(s, membership)
	if !s.deliveryBlocks(3) || s.deliveryFor(s.readiness[3].Origin, "probe").Through != 2 {
		t.Fatal("смена epoch вернула закрытый MWS прежней generation")
	}

}
