package storage

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"mmdb/src/gcs"
)

func TestTransparentStandardClients(t *testing.T) {
	p92StandardClients(t, false)
}

func TestStandardClientsUnknown(t *testing.T) {
	p92StandardClients(t, true)
}

func p92StandardClients(t *testing.T, unknown bool) {
	prefix := os.Getenv("MMDB_P91_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется непривилегированный тестовый PostgreSQL P9.1")
	}
	for _, name := range []string{"database-sql", "pgx", "psycopg", "jdbc"} {
		t.Run(name, func(t *testing.T) {
			program := ""
			var args []string
			switch name {
			case "pgx":
				program = os.Getenv("MMDB_P91_PGX")
			case "psycopg":
				program = os.Getenv("MMDB_P91_PYTHON")
				args = []string{"../../../tests/integration/standard-clients/transparent_psycopg.py"}
			case "jdbc":
				program = os.Getenv("MMDB_P91_JAVA")
				args = []string{"-cp", os.Getenv("MMDB_P91_JDBC_CLASSPATH"), "TransparentJdbc"}
			}
			if program == "" && name != "database-sql" {
				t.Skip("внешний клиент не предоставлен тестовому стенду")
			}
			c := newClusterWithin(t, Segmented, 90*time.Second)
			c.leader(1)
			c.sqlTick = time.Now()
			txBootstrap(c, 1)
			a := p9OpenProfile(t, c, prefix, 1, !unknown, true)
			b := p9OpenProfile(t, c, prefix, 2, true, true)
			var client p91Client
			if name == "database-sql" {
				conn := a.conn("", "probe")
				done := make(chan sqlResult, 1)
				client.done = done
				go func() {
					ctx, cancel := context.WithTimeout(c.ctx, 18*time.Second)
					defer cancel()
					tx, err := conn.BeginTx(ctx, nil)
					if err == nil {
						defer tx.Rollback()
						_, err = tx.ExecContext(ctx, "INSERT INTO accounts(id,shard,amount) VALUES($1,$2,$3)", 51, 2, 4)
					}
					statement := ""
					if err == nil {
						statement = "STATEMENT 1\n"
						err = tx.Commit()
					}
					if err != nil {
						if state, ok := err.(interface{ SQLState() string }); ok {
							statement += "SQLSTATE " + state.SQLState()
						}
						done <- sqlResult{statement, err}
						return
					}
					done <- sqlResult{statement + "COMMIT lib/pq", nil}
				}()
			} else {
				// Драйверы соединяются по обычному PostgreSQL TCP без изменения query mode.
				client = p91Launch(t, a, "127.0.0.1", program, args...)
			}
			id := p91Complete(t, c, a, b, client)
			got := p9Wait(c, client.done)
			if unknown {
				if got.err == nil || !strings.Contains(got.text, "STATEMENT 1") ||
					!strings.Contains(got.text, "SQLSTATE 40003") || strings.Contains(got.text, "COMMIT ") {
					t.Fatalf("неверный результат клиента: %q (%v)", got.text, got.err)
				}
				d := p8Call(c, func(ctx context.Context) gcs.RecoveryDecision {
					res, err := c.nodes[1].ReadRecoveryDecision(ctx, id)
					if err != nil {
						return gcs.RecoveryDecision{}
					}
					return res
				})
				if d.Outcome.ID != id || !d.Outcome.ConsensusACKReady() {
					t.Fatal(d.Outcome)
				}
			} else if got.err != nil || !strings.Contains(got.text, "COMMIT") {
				t.Fatal(got)
			}
			t.Logf("client=%s global_id=%s result=%q", name, id, got.text)
			for _, p := range []*p9Postgres{a, b} {
				if p.local("SELECT id||':'||amount FROM accounts") != "51:4" ||
					p.local("SELECT global_id FROM mmdb_apply.applied") != string(id) {
					t.Fatal("неверный эффект клиента")
				}
			}
		})
	}
}
