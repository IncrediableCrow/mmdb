package integration

import (
	"os"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

// Ожидание ограничено двумя обычными тиками completion worker.
const releaseFallbackDelay = 150 * time.Millisecond

var coordinateRelease = os.Getenv("MMDB_P12_RELEASE_COORDINATION") == "1"

// releaseSchedule не хранит полномочие на RELEASE. Смена подсказки для
// той же позиции не продлевает ожидание.
type releaseSchedule struct {
	grant    gcs.GrantToken
	decision uint64
	started  time.Time
}

func (s *releaseSchedule) attempt(now time.Time, out gcs.TransactionOutcome, member, preferred protocol.MemberID) string {
	if preferred == 0 {
		return "uncoordinated"
	}
	if s.grant != out.Grant || s.decision != out.DecisionIndex {
		*s = releaseSchedule{grant: out.Grant, decision: out.DecisionIndex, started: now}
	}
	switch {
	case preferred == member:
		return "preferred"
	case !now.Before(s.started.Add(releaseFallbackDelay)):
		return "fallback"
	default:
		return "deferred"
	}
}

// Ответ на публикацию с двумя receipt позволяет предложить RELEASE сразу.
// Повторная доставка может дать несколько инициаторов. Любой другой
// worker вправе продолжить после ограниченного ожидания той же позиции.
func (s *releaseSchedule) second(now time.Time,out gcs.TransactionOutcome,published bool) string {
 if s.grant!=out.Grant || s.decision!=out.DecisionIndex {
  *s=releaseSchedule{grant:out.Grant,decision:out.DecisionIndex,started:now}
 }
 if published && out.ReceiptCount==2 {return "publisher"}
 if now.Sub(s.started)>=releaseFallbackDelay{return "fallback"}
 return "deferred"
}
