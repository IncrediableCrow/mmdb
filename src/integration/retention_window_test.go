package integration

import (
	"testing"
	"time"
)

func TestRetentionWindowPreservesBoundedAdmission(t *testing.T) {
	var w retentionWindow
	start := time.Unix(1, 0)
	budget := time.Second
	if w.hold(start, false, budget) || !w.hold(start, true, budget) ||
		!w.hold(start.Add(2*budget), true, budget) ||
		w.hold(start.Add(3*budget), true, budget) ||
		w.hold(start.Add(3*budget+time.Millisecond), true, budget) ||
		!w.hold(start.Add(4*budget), true, budget) {
		t.Fatal("не соблюдена ограниченная подготовка и пауза перед повтором")
	}
	if w.hold(start.Add(5*budget), false, budget) {
		t.Fatal("при отсутствии давления удерживать обычный admission не требуется")
	}
}
