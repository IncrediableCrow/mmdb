package gcs

import (
	"context"
	"fmt"
	"mmdb/protocol"
	"testing"
	"time"
)

func TestSafeIndexQuorum(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	c := &fixtureCluster{ctx: ctx, net: &fixtureNet{capacity: 128}}
	t.Cleanup(func() {
		cancel()
		for _, node := range c.nodes[1:] {
			if node != nil {
				_ = node.Shutdown(context.Background())
			}
		}
	})
	for id := protocol.MemberID(1); id <= 3; id++ {
		config := fixtureConfig(id)
		config.Fixture, config.StorageTrial, config.ForwardTransactions = false, true, true
		config.DynamicMembership, config.DevelopmentCapacity = true, true
		config.OperationalTrial, config.ExecutionTrial = true, true
		config.LeaderReadIndex = true
		node, err := Start(ctx, config, &operationalFixtureStorage{newFixtureStorage()}, c.net)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = node
	}
	run := func(fn func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- fn() }()
		c.until(t, func() bool {
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				return true
			default:
				return false
			}
		})
	}
	old := c.leader(t, 0)
	c.until(t, func() bool {
		for _, node := range c.nodes[1:] {
			if node.Status().Applied == 0 || node.Status().Leader != old.Status().Member {
				return false
			}
		}
		return true
	})
	oldID := old.Status().Member
	read := func() error {
		used, err := old.tryReadIndex(ctx)
		if !used {
			return fmt.Errorf("не был выбран ReadIndex")
		}
		return err
	}
	before := old.Status().Applied
	run(read)
	if old.Status().Applied != before {
		t.Fatal("новая запись для ReadIndex")
	}
	c.net.block(oldID, true)
	limited, stop := context.WithTimeout(ctx, 60*time.Millisecond)
	defer stop()
	if used, err := old.tryReadIndex(limited); !used || err == nil {
		t.Fatalf("изоляция %v %v", used, err)
	}
	fresh := c.leader(t, oldID)
	c.until(t, func() bool { return fresh.Status().Applied > before })
	old = fresh
	run(read)
}
