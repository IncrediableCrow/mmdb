package adapter

import (
	"context"
	"testing"
	"time"
)

func TestAdmissionBudget(t *testing.T) {
	for _, s := range []string{"", "0", "100", "200", "400", "600", "800", "auto"} {
		if _, err := AdmissionBudget(s); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []string{"-1", "801", "busy"} {
		if _, err := AdmissionBudget(s); err == nil {
			t.Fatal(s)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*300)
	defer cancel()
	if budgetLeft(ctx, false) < time.Hour {
		t.Fatal("изменён режим без порога")
	}
	ctx = context.WithValue(ctx, budgetKey{}, &attemptBudget{minimum: 400 * time.Millisecond})
	if budgetLeft(ctx, false) > 0 || budgetLeft(ctx, true) <= 0 {
		t.Fatal("неверное разделение бюджета")
	}
}
func TestBudgetHistory(t *testing.T) {
	var w budgetWindow
	ms := time.Millisecond
	if w.estimate(3, 0) != 400*ms {
		t.Fatal("холодный старт")
	}
	for i := 0; i < 7; i++ {
		w.estimate(3, 100*ms)
	}
	if w.estimate(3, time.Second) != 200*ms {
		t.Fatal("выброс")
	}
	for i := 0; i < 100; i++ {
		w.estimate(3, time.Second)
	}
	if w.count != 32 || w.estimate(3, 0) != 800*ms {
		t.Fatal("лимит")
	}
	if w.estimate(4, 0) != 400*ms || w.count != 0 {
		t.Fatal("выборы")
	}
	w.estimate(3, time.Second)
	if w.count != 0 {
		t.Fatal("устаревшее наблюдение")
	}
}
