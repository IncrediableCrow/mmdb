package gcs

import "testing"

func TestCompletionWake(t *testing.T) {
	wake := make(chan struct{}, 1)
	c := Config{CompletionWake: wake}
	c.wakeCompletion(1, 1, 2, 1)
	c.ExecutionTrial, c.VariantBTrial = true, true
	c.wakeCompletion(1, 1, 2, 1)
	c.VariantBTrial = false
	c.wakeCompletion(1, 1, 1, 1)
	if len(wake) != 0 {
		t.Fatal("неприменимое событие")
	}
	c.wakeCompletion(1, 1, 2, 1)
	if len(wake) != 1 {
		t.Fatal("пропущен Decide")
	}
	c.wakeCompletion(2, 1, 2, 2)
	<-wake
	c.wakeCompletion(2, 1, 2, 2)
	if len(wake) != 1 {
		t.Fatal("пропущен RELEASE")
	}
}
