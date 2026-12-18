package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
	"mmdb/src/postgres/writeset"
)

func TestStreamedCheckpointCompleteness(t *testing.T) {
	header := baselineHeader{3, "cluster", "database", gcs.CheckpointSchema, 1, 2000}
	var image bytes.Buffer
	if err := writeBaselineFrame(&image, header); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0x3f}, writeset.MaxValueBytes)
	var boundaries []int
	for i := int64(1); i <= 1600; i++ {
		boundaries = append(boundaries, image.Len())
		if err := writeBaselineFrame(&image, remoteapply.CheckpointRow{Relation: 1, Value: writeset.Row{ID: i, Body: payload}}); err != nil {
			t.Fatal(err)
		}
	}
	if image.Len() <= MaxCheckpointBytes {
		t.Fatal("fixture не превышает прежний предел")
	}
	raw := image.Bytes()
	m := header.manifest(uint64(len(raw)), sha256.Sum256(raw))
	var count int
	if err := verifyBaseline(context.Background(), bytes.NewReader(raw), m, func(row remoteapply.CheckpointRow) error {
		count++
		if row.Value.ID != int64(count) {
			t.Fatal("нарушен порядок строк")
		}
		return nil
	}); err != nil || count != 1600 {
		t.Fatalf("строк %d, ошибка %v", count, err)
	}

	corrupted := bytes.Clone(raw)
	corrupted[boundaries[801]+100] = 'Z'
	missing := append(bytes.Clone(raw[:boundaries[800]]), raw[boundaries[801]:]...)
	duplicate := append(bytes.Clone(raw[:boundaries[801]]), raw[boundaries[800]:]...)
	for label, bad := range map[string][]byte{"missing middle": missing, "corruption": corrupted, "duplicate": duplicate, "truncated": raw[:len(raw)-1]} {
		t.Run(label, func(t *testing.T) {
			if err := verifyBaseline(context.Background(), bytes.NewReader(bad), m, nil); err == nil {
				t.Fatal("недопустимый поток принят")
			}
		})
	}
	for _, change := range []func(*gcs.CheckpointManifest){
		func(m *gcs.CheckpointManifest) { m.Position++ },
		func(m *gcs.CheckpointManifest) { m.Schema = "foreign" },
	} {
		bad := m
		change(&bad)
		if err := verifyBaseline(context.Background(), bytes.NewReader(raw), bad, nil); err == nil {
			t.Fatal("конфликтующий manifest принят")
		}
	}
}
