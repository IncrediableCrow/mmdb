package integration

import (
	"context"
	"net/http"
	"time"

	"mmdb/src/gcs"
)

func (p *peerNetwork) serveProgress(w http.ResponseWriter, req *http.Request) {
	if _, ok := p.authenticate(req); !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	if p.self.node.Load() == nil || !p.self.pgOnline.Load() {
		http.Error(w, "origin недоступен", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type originSuspected bool

func (o originSuspected) Suspect(context.Context, gcs.GrantToken) bool { return bool(o) }

func (p *peerNetwork) observeProgress() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var term uint64
	var token gcs.GrantToken
	missed := 0
	for {
		select {
		case <-p.r.ctx.Done():
			return
		case <-ticker.C:
			node := p.self.node.Load()
			if node == nil {
				missed = 0
				continue
			}
			status := node.Status()
			if status.Role != "StateLeader" || status.State != "running" {
				missed = 0
				continue
			}
			ctx, cancel := context.WithTimeout(p.r.ctx, 350*time.Millisecond)
			s, err := node.InspectAdmission(ctx)
			next := s.ActiveOutcome.Grant
			if err != nil || next.ID == "" || s.ActiveOutcome.Decision != "" {
				cancel()
				missed = 0
				continue
			}
			if next != token || status.Term != term {
				token, term = next, status.Term
				missed = 0
			}
			present := p.self.pgOnline.Load()
			if next.Origin.Member != p.self.spec.ID {
				present = false
				if link := p.link(next.Origin.Member); link != nil {
					res, err := p.request(ctx, link, "/v1/progress", nil)
					if err == nil {
						present = res.StatusCode == http.StatusNoContent
						res.Body.Close()
					}
				}
			}
			cancel()
			if present {
				missed = 0
				continue
			}
			missed++
			if missed < 3 || node.Status().Role != "StateLeader" || node.Status().Term != term {
				continue
			}
			// Сетевое подозрение инициирует A1; исход задаёт committed CAS.
			ctx, cancel = context.WithTimeout(p.r.ctx, p.r.c.timeout())
			out, proposed, err := node.ResolveSuspected(ctx, gcs.CommandID("p11-resolve-"+token.ID), token, originSuspected(true))
			cancel()
			if err == nil && proposed {
				p.r.log.Info("origin_resolve", "id", token.ID, "reason", out.Reason, "decision", out.Decision)
			}
			missed = 0
		}
	}
}
