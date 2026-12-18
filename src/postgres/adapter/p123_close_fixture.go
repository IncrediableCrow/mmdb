//go:build mmdb_archive_transfer_fixture

package adapter

import (
	"context"
	"os"
	"sync"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
)

type p123CloseKey struct {
	probe  *Probe
	domain uint8
}

var p123Closed sync.Map

// Повторяется только closure, уже подтверждённый после cleanup backend.
func (p *Probe) observeP123Close(ctx context.Context, node *gcs.Service, token gcs.ExecutionToken) {
	if os.Getenv("MMDB_TEST_P123_DUPLICATE_CLOSE") != "1" || p.Logger == nil {
		return
	}
	err := node.CloseExecution(ctx, token)
	if err == nil {
		p123Closed.Store(p123CloseKey{p, token.Domain}, token)
	}
	p.Logger.Info("p123_duplicate_close", "allocation", token.Allocation, "domain", token.Domain, "result", foundation.Classify(err))
}

func (p *Probe) observeP123Reuse(ctx context.Context, node *gcs.Service, token gcs.ExecutionToken) {
	if os.Getenv("MMDB_TEST_P123_DUPLICATE_CLOSE") != "1" || p.Logger == nil {
		return
	}
	old, ok := p123Closed.LoadAndDelete(p123CloseKey{p, token.Domain})
	if !ok {
		return
	}
	prior := old.(gcs.ExecutionToken)
	if prior.Allocation >= token.Allocation {
		return
	}
	err := node.CloseExecution(ctx, prior)
	p.Logger.Info("p123_stale_close", "allocation", prior.Allocation, "replacement", token.Allocation,
		"domain", token.Domain, "result", foundation.Classify(err))
}
