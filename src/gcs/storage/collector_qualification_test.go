package storage

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
)

func TestCollectorOriginReplay(t *testing.T) {
	prefix := os.Getenv("MMDB_P6_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется MMDB_P6_PREFIX и непривилегированный пользователь")
	}
	profiles := []struct {
		name, prefix string
		collector    bool
	}{{"p6-p5-mode", prefix, false}, {"p6-collector", prefix, true}}
	if p5 := os.Getenv("MMDB_P5_PREFIX"); p5 != "" {
		profiles = append(profiles, struct {
			name, prefix string
			collector    bool
		}{"p5-core", p5, false})
	}
	for _, profile := range profiles {
		for member := uint64(1); member <= 3; member++ {
			t.Run(fmt.Sprintf("%s/%d", profile.name, member), func(t *testing.T) {
				p5PostgreSQL(t, profile.prefix, member, profile.collector, true, "")
			})
		}
	}
}

func p61CheckReplay(t *testing.T, c *cluster, member uint64, scope gcs.TransactionScope,
	inspect func(string) string, data string, collector bool, sql func(...string) <-chan sqlResult,
	wait func(<-chan sqlResult) sqlResult, replay func() sqlResult) {
	t.Helper()
	ticks := []uint64{1, 2, 3}
	readGrant := func() gcs.GrantToken {
		state, err := c.nodes[member].InspectAdmission(c.ctx)
		if err != nil || state.Active == "" || state.ActiveOutcome.Decision != "" ||
			state.ActiveOutcome.Grant.Origin != txOrigin(member) {
			t.Fatalf("не подтверждён active GRANT: %+v, %v", state, err)
		}
		return state.ActiveOutcome.Grant
	}
	assertResolved := func(token gcs.GrantToken) {
		c.until(ticks, func() bool {
			state, err := c.nodes[member].InspectAdmission(c.ctx)
			return err == nil && state.Active == ""
		})
		node := c.nodes[member]
		out := txCall(c, ticks, func(ctx context.Context) transactionReply {
			outcome, found, err := node.LookupOutcome(ctx, scope, "", token.ID)
			if !found && err == nil {
				err = fmt.Errorf("не найден origin outcome")
			}
			return transactionReply{outcome, err}
		})
		if out.err != nil || out.out.Grant != token || out.out.Decision != gcs.Abort ||
			out.out.Reason != "REVOKED" || !out.out.Released || out.out.ReceiptCount != 0 ||
			out.out.DecisionIndex <= token.Index {
			t.Fatalf("не подтверждён Resolve: %+v", out)
		}
		t.Logf("origin=%d collector=%t id=%s grant=%d decision=%d %s/%s released=%t receipts=%d",
			member, collector, token.ID, token.Index, out.out.DecisionIndex, out.out.Decision,
			out.out.Reason, out.out.Released, out.out.ReceiptCount)
	}
	// При collector=true реальный INSERT создаёт tuple material до отката.
	commands := []string{"BEGIN", "SELECT pg_catalog.pg_current_xact_id()"}
	if collector {
		commands = append(commands, "INSERT INTO public.accounts(id,shard) VALUES (17,3)")
	}
	origin := sql(append(commands, "SELECT pg_catalog.pg_sleep(1)", "ROLLBACK")...)
	c.until(ticks, func() bool {
		return inspect("SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") == "1"
	})
	token := readGrant()
	result := make(chan sqlResult, 1)
	go func() { result <- replay() }()
	c.until(ticks, func() bool {
		return inspect("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1296909378 AND NOT granted") == "1"
	})
	if r := wait(origin); r.err != nil || !strings.Contains(r.text, "ROLLBACK") || strings.Contains(r.text, "DETAIL: P6 ") {
		t.Fatal("origin rollback", r)
	}
	if r := wait(result); r.err != nil || !strings.Contains(r.text, "ROLLBACK") {
		t.Fatal("replay ownership", r)
	}
	if locks := inspect("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1296909378"); locks != "0" {
		t.Fatal("advisory lock удерживается после rollback", locks)
	}
	assertResolved(token)
	if err := adapter.InvalidateReadiness(data); err != nil {
		t.Fatal("readiness guard не освобождён", err)
	}
	// Возвращаем то же подтверждение readiness после явного тестового перехода.
	started, err := strconv.ParseInt(inspect("SELECT (extract(epoch FROM (pg_postmaster_start_time() - TIMESTAMPTZ '2000-01-01 00:00:00+00')) * 1000000)::bigint"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if err := adapter.PublishReadiness(data, adapter.ReadinessEvidence{
		Generation: txOrigin(member).Generation, Recovery: 2, Epoch: 1, Member: member, PostmasterStart: started,
	}); err != nil {
		t.Fatal(err)
	}

	next := sql(append(commands, "SELECT pg_catalog.pg_sleep(1)", "ROLLBACK")...)
	c.until(ticks, func() bool {
		return inspect("SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") == "1"
	})
	nextToken := readGrant()
	if nextToken.ID == token.ID || nextToken.Index <= token.Index {
		t.Fatal("следующий GRANT повторил прежнюю попытку", token, nextToken)
	}
	if r := wait(next); r.err != nil || !strings.Contains(r.text, "ROLLBACK") {
		t.Fatal("следующая локальная попытка", r)
	}
	assertResolved(nextToken)
}

// Контроль воспроизводит застывшие lease прежнего планировщика отдельно
// от PostgreSQL, затем возобновляет общий clock на тех же узлах.
func TestCollectorFixtureClock(t *testing.T) {
	c := newCluster(t, Segmented)
	txBootstrap(c, 1)
	c.net.isolate(1, true)
	c.until([]uint64{1}, func() bool { return c.nodes[1].Status().Role != "StateLeader" })
	c.net.isolate(1, false)
	for i := 0; i < 60; i++ {
		if err := c.nodes[1].Tick(c.ctx); err != nil {
			t.Fatal(err)
		}
		c.deliver(nil)
		time.Sleep(time.Millisecond)
	}
	if c.nodes[1].Status().Role != "StatePreCandidate" ||
		c.nodes[2].Status().Role != "StateFollower" || c.nodes[3].Status().Role != "StateFollower" {
		t.Fatal("не воспроизведён stop follower clock")
	}
	c.sqlTick = time.Now()
	c.until([]uint64{1, 2, 3}, func() bool {
		for i := 1; i <= 3; i++ {
			if c.nodes[i].Status().Role == "StateLeader" {
				return true
			}
		}
		return false
	})
}
