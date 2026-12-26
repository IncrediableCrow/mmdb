package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"time"

	"mmdb/src/gcs"
)

// Отдельный advisory RPC по существующему mTLS. Не использует очередь Raft.
type turnRequest struct {
	Term  uint64
	Token gcs.ExecutionToken
}

func (p *peerNetwork) serveTurn(w http.ResponseWriter, r *http.Request) {
	if os.Getenv("MMDB_FINALIZE_MODE") != "fair" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	peer, ok := p.authenticate(r)
	node := p.self.node.Load()
	if !ok || node == nil {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	var q turnRequest
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2048))
	if err != nil || json.Unmarshal(raw, &q) != nil || q.Token.Owner.Member != peer.Member {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2500*time.Millisecond)
	defer cancel()
	if !node.WaitFinalizeTurn(ctx, q.Term, q.Token) {
		w.WriteHeader(http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (r *cluster) finalizeTurn(ctx context.Context, node *gcs.Service, token gcs.ExecutionToken) bool {
	st := node.Status()
	if st.Leader == 0 {
		return false
	}
	if st.Member == st.Leader {
		return node.WaitFinalizeTurn(ctx, st.Term, token)
	}
	if r.peer == nil {
		return false
	}
	link := r.peer.link(st.Leader)
	if link == nil {
		return false
	}
	body, err := json.Marshal(turnRequest{st.Term, token})
	if err != nil {
		return false
	}
	start := time.Now()
	resp, err := r.peer.request(ctx, link, "/v1/finalize-hint", body)
	r.metrics.Observe("finalize_hint", time.Since(start))
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent
}
