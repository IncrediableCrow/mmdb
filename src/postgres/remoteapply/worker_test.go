package remoteapply

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

func sampleDecision(valueBytes int) (protocol.TransactionID, gcs.RecoveryDecision) {
	id := protocol.TransactionID(strings.Repeat("a", 64))
	origin := gcs.Origin{Member: 1, Epoch: 2, Generation: "pg-origin"}
	d := gcs.RecoveryDecision{Outcome: gcs.TransactionOutcome{
		ID: id, Grant: gcs.GrantToken{ID: id, Origin: origin, Index: 8}, RequiredWatermark: 3,
		Decision: gcs.Commit, Sequence: 4, DecisionIndex: 10,
	}, FullTransactionID: 42}
	body := append([]byte("MWS\x01"), string(id)...)
	for _, v := range []uint64{8, 1, 2, 42, 3} {
		body = binary.BigEndian.AppendUint64(body, v)
	}
	body = append(body, byte(len(origin.Generation)))
	body = append(body, origin.Generation...)
	body = append(body, 0, 1, 1)
	schema := sha256.Sum256([]byte("MWS/schema/1/public.accounts/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id"))
	body = append(body, schema[:]...)
	body = append(body, 1, 1)
	body = binary.BigEndian.AppendUint64(body, 1)
	body = append(body, 1)
	body = binary.BigEndian.AppendUint32(body, 2)
	body = append(body, 0, 0, 1)
	body = binary.BigEndian.AppendUint16(body, uint16(valueBytes))
	body = append(body, strings.Repeat("a", valueBytes)...)
	body = append(body, 0, 0)
	d.Material, d.Fingerprint = body, sha256.Sum256(body)
	return id, d
}

func TestPrepareDecision(t *testing.T) {
	id, d := sampleDecision(8)
	m, _, err := prepare(id, d, &Metrics{})
	if err != nil || len(m.Operations) != 1 {
		t.Fatal(m, err)
	}
	cases := []struct {
		name   string
		change func(*gcs.RecoveryDecision)
		status Status
	}{
		{"abort-material", func(d *gcs.RecoveryDecision) { d.Outcome.Decision = gcs.Abort; d.Outcome.Reason = "ROLLBACK" }, Invalid},
		{"revoked-material", func(d *gcs.RecoveryDecision) {
			d.Outcome.Decision = gcs.Abort
			d.Outcome.Reason = "REVOKED"
			d.Outcome.Sequence = 0
			d.Outcome.Released = true
		}, Invalid},
		{"pending", func(d *gcs.RecoveryDecision) { d.Outcome.Decision = "" }, NotReady},
		{"grant", func(d *gcs.RecoveryDecision) { d.Outcome.Grant.ID = "other" }, Invalid},
		{"generation", func(d *gcs.RecoveryDecision) { d.Outcome.Grant.Origin.Generation = "stale" }, Invalid},
		{"fingerprint", func(d *gcs.RecoveryDecision) { d.Fingerprint[5] ^= 1 }, Invalid},
		{"truncated", func(d *gcs.RecoveryDecision) {
			d.Material = d.Material[:len(d.Material)-1]
			d.Fingerprint = sha256.Sum256(d.Material)
		}, Invalid},
		{"unsupported-version", func(d *gcs.RecoveryDecision) { d.Material[3]++; d.Fingerprint = sha256.Sum256(d.Material) }, Invalid},
		{"unknown-relation", func(d *gcs.RecoveryDecision) {
			d.Material[111+len("pg-origin")] = 3
			d.Fingerprint = sha256.Sum256(d.Material)
		}, Invalid},
		{"sequence", func(d *gcs.RecoveryDecision) { d.Outcome.Sequence++ }, Invalid},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			id, next := sampleDecision(8)
			tt.change(&next)
			_, _, err := prepare(id, next, &Metrics{})
			var failure *Failure
			if !errors.As(err, &failure) || failure.Status != tt.status {
				t.Fatal(err)
			}
		})
	}
}

func TestRecoveryBindingPreservesXIDEpoch(t *testing.T) {
	id, decision := sampleDecision(8)
	const xidOffset = 4 + 64 + 3*8
	decision.FullTransactionID += 1 << 32
	binary.BigEndian.PutUint64(decision.Material[xidOffset:], decision.FullTransactionID)
	decision.Fingerprint = sha256.Sum256(decision.Material)
	_, raw, err := prepare(id, decision, &Metrics{})
	if err != nil {
		t.Fatal(err)
	}
	var marker markerBinding
	if err := json.Unmarshal(raw, &marker); err != nil || marker.FullTransactionID != decision.FullTransactionID {
		t.Fatalf("утрачен XID epoch: %+v, %v", marker, err)
	}
	decision.FullTransactionID = uint64(uint32(decision.FullTransactionID))
	if _, _, err := prepare(id, decision, &Metrics{}); err == nil {
		t.Fatal("принят другой XID epoch с тем же младшим XID")
	}
}

func BenchmarkPrepare(b *testing.B) {
	for _, size := range []int{8, 512, 1800} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			id, d := sampleDecision(size)
			b.SetBytes(int64(len(d.Material)))
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := prepare(id, d, &Metrics{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestPrepareSplitFloorDecision(t *testing.T) {
	id, d := sampleDecision(8)
	d.Outcome.SplitFloor = gcs.SplitFloorBinding{Version: 1, ExecutionFloor: 3, FullTransactionID: d.FullTransactionID,
		Execution: gcs.ExecutionToken{Owner: d.Outcome.Grant.Origin, Runtime: 1, Allocation: 2, Domain: 1, Intent: [32]byte{1}}}
	d.Outcome.RequiredWatermark, d.Outcome.Sequence = 4, 5
	before := sha256.Sum256(d.Material)
	material, raw, err := prepare(id, d, &Metrics{})
	if err != nil {
		t.Fatal(err)
	}
	var marker markerBinding
	if err := json.Unmarshal(raw, &marker); err != nil {
		t.Fatal(err)
	}
	if marker.Floor != 4 || marker.SplitFloor != d.Outcome.SplitFloor ||
		material.Binding.Floor != 3 || material.Binding.FullTransactionID != d.FullTransactionID || sha256.Sum256(d.Material) != before {
		t.Fatalf("повреждён исходный MWS или marker: %+v, %+v", material.Binding, marker)
	}
	wrong := d
	wrong.Outcome.RequiredWatermark++
	if _, _, err := prepare(id, wrong, &Metrics{}); err == nil {
		t.Fatal("принят неверный предшественник")
	}
	wrong = d
	wrong.Outcome.SplitFloor.FullTransactionID++
	if _, _, err := prepare(id, wrong, &Metrics{}); err == nil {
		t.Fatal("принят другой original XID")
	}
}
