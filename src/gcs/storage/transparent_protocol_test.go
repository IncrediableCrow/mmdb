package storage

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
)

type p91Client struct {
	process *exec.Cmd
	input   io.WriteCloser
	lines   <-chan string
	done    <-chan sqlResult
}

func p91Launch(t *testing.T, p *p9Postgres, host, program string, args ...string) p91Client {
	t.Helper()
	cmd := exec.CommandContext(p.c.ctx, program, args...)
	cmd.Env = append(os.Environ(), "PGHOST="+host, "PGPORT="+p.port, "PGDATABASE=probe",
		"PGUSER="+p.role, "PGPASSWORD="+p.password)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := make(chan string, 64)
	done := make(chan sqlResult, 1)
	go func() {
		var all strings.Builder
		scan := bufio.NewScanner(output)
		for scan.Scan() {
			line := scan.Text()
			lines <- line
			fmt.Fprintln(&all, line)
		}
		err := cmd.Wait()
		done <- sqlResult{text: all.String() + stderr.String(), err: err}
	}()
	t.Cleanup(func() { _ = input.Close() })
	return p91Client{cmd, input, lines, done}
}

func p91Line(t *testing.T, c *cluster, client p91Client, want string) {
	t.Helper()
	c.until([]uint64{1, 2, 3}, func() bool {
		select {
		case line := <-client.lines:
			return line == want
		case got := <-client.done:
			t.Fatalf("ожидался %s: %+v", want, got)
		default:
			return false
		}
		return false
	})
}

func (p p91Client) resume(t *testing.T) {
	t.Helper()
	if _, err := io.WriteString(p.input, "\n"); err != nil {
		t.Fatal(err)
	}
}

func p91Worker(t *testing.T, p *p9Postgres, leader *gcs.Service) *remoteapply.Worker {
	t.Helper()
	w, err := remoteapply.Open(p.config, leader)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func p91Pending(t *testing.T, client p91Client) {
	t.Helper()
	select {
	case result := <-client.done:
		t.Fatalf("ответ клиента до RELEASE: %s (%v)", result.text, result.err)
	default:
	}
	for {
		select {
		case line := <-client.lines:
			if line == "COMMIT" || line == "first" || line == "after-sync" {
				t.Fatalf("итоговый ответ до RELEASE: %s", line)
			}
		default:
			return
		}
	}
}

func p91Complete(t *testing.T, c *cluster, a, b *p9Postgres, client p91Client) protocol.TransactionID {
	t.Helper()
	var id protocol.TransactionID
	c.until([]uint64{1, 2, 3}, func() bool {
		p91Pending(t, client)
		state, err := c.nodes[a.member].InspectAdmission(c.ctx)
		if err != nil || state.ActiveOutcome.Decision != gcs.Commit {
			return false
		}
		id = state.Active
		return a.local("SELECT count(*) FROM mmdb_apply.applied WHERE global_id='"+string(id)+"'") == "1"
	})
	writer := p91Worker(t, a, c.nodes[a.member])
	b.worker = p91Worker(t, b, c.nodes[a.member])
	if r := p73Receipt(c, writer, id); r.err != nil {
		t.Fatal(r.err)
	}
	if r := p73Release(c, writer, id); r.err == nil {
		t.Fatal("RELEASE с одним receipt")
	}
	result := b.apply(id, remoteapply.Applied)
	if r := p73Receipt(c, b.worker, id); r.err != nil {
		t.Fatal(r.err)
	}
	p91Pending(t, client)
	if r := p73Release(c, writer, id); r.err != nil || !r.out.Released {
		t.Fatal(r)
	}
	t.Logf("origin=%d peer=%d global_id=%s watermark=%d", a.member, b.member, id, result.Watermark)
	return id
}

func p91Ready(c *cluster, a, b *p9Postgres, watermark uint64) {
	for _, p := range []*p9Postgres{a, b} {
		p.publish(watermark)
		txReady(c, a.member, p.member, watermark)
	}
}

func p91CompileLibpq(t *testing.T, prefix string) string {
	t.Helper()
	info := func(flag string) string {
		out, err := exec.Command(filepath.Join(prefix, "bin/pg_config"), flag).Output()
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(out))
	}
	program := filepath.Join(p8Dir(t), "libpq-test")
	lib := info("--libdir")
	if b, err := exec.Command("cc", "-I"+info("--includedir"), "../../../tests/integration/transparent_libpq.c", "-L"+lib,
		"-Wl,-rpath,"+lib, "-lpq", "-o", program).CombinedOutput(); err != nil {
		t.Fatalf("сборка теста libpq: %v: %s", err, b)
	}
	return program
}

func TestTransparentProtocol(t *testing.T) {
	prefix := os.Getenv("MMDB_P91_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется отдельная установка MMDB_P91_PREFIX и непривилегированный пользователь")
	}
	wire := p91CompileLibpq(t, prefix)
	for member, mode := range []string{"simple", "params", "prepared", "flush"} {
		t.Run(mode, func(t *testing.T) {
			origin := uint64(member%3 + 1)
			c := newClusterWithin(t, Segmented, 90*time.Second)
			c.leader(origin)
			c.sqlTick = time.Now()
			txBootstrap(c, origin)
			a := p9OpenProfile(t, c, prefix, origin, true, true)
			b := p9OpenProfile(t, c, prefix, origin%3+1, true, true)
			var client p91Client
			switch mode {
			case "simple":
				client = p91Launch(t, a, a.root, filepath.Join(a.bin, "psql"), "-XAt", "-v", "ON_ERROR_STOP=1",
					"-c", "BEGIN", "-c", "INSERT INTO accounts(id,shard,amount) VALUES (1,1,101),(2,1,4)",
					"-c", "UPDATE accounts SET amount=amount-100 WHERE id=1", "-c", "DELETE FROM accounts WHERE id=2",
					"-c", "INSERT INTO accounts_aux(id,shard) VALUES(7,2)", "-c", "COMMIT")
			default:
				client = p91Launch(t, a, "127.0.0.1", wire, mode)
			}
			if mode == "flush" {
				p91Line(t, c, client, "before-sync")
				state, err := c.nodes[a.member].InspectAdmission(c.ctx)
				if err != nil || state.Active == "" || state.ActiveOutcome.Decision != "" ||
					a.local("SELECT count(*) FROM accounts") != "0" {
					t.Fatal(state, err)
				}
				client.resume(t)
			}
			first := p91Complete(t, c, a, b, client)
			if mode == "prepared" {
				p91Line(t, c, client, "first")
				p91Ready(c, a, b, 1)
				client.resume(t)
				if second := p91Complete(t, c, a, b, client); first == second {
					t.Fatal("повтор prepared statement переиспользовал global ID")
				}
			}
			reply := p9Wait(c, client.done)
			if reply.err != nil {
				t.Fatalf("клиент: %+v", reply)
			}
			t.Logf("mode=%s client=%q", mode, reply.text)
			var query, expected string
			switch mode {
			case "simple":
				query = "SELECT id||':'||amount FROM accounts"
				expected = "1:1"
			case "params":
				query = "SELECT id||':'||(amount IS NULL)||':'||note||':'||encode(body,'hex') FROM accounts"
				expected = "11:true:текст:00ff78"
			case "prepared":
				query = "SELECT string_agg(id||':'||amount||':'||(enabled IS NULL),',' ORDER BY id) FROM accounts"
				expected = "13:7:true,14:8:true,15:8:true"
			case "flush":
				query = "SELECT id||':'||amount FROM accounts"
				expected = "13:8"
			}
			for _, p := range []*p9Postgres{a, b} {
				if got := p.local(query); got != expected {
					t.Fatal(got, expected)
				}
			}
		})
	}
}

func TestTransparentUnknownSync(t *testing.T) {
	prefix := os.Getenv("MMDB_P91_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется непривилегированный тестовый PostgreSQL P9.1")
	}
	c := newClusterWithin(t, Segmented, 90*time.Second)
	c.leader(1)
	c.sqlTick = time.Now()
	txBootstrap(c, 1)
	a := p9OpenProfile(t, c, prefix, 1, false, true)
	b := p9OpenProfile(t, c, prefix, 2, true, true)
	client := p91Launch(t, a, "127.0.0.1", p91CompileLibpq(t, prefix), "params")
	id := p91Complete(t, c, a, b, client)
	if got := p9Wait(c, client.done); got.err == nil || !strings.Contains(got.text, "40003 tx=0") ||
		strings.Contains(got.text, "INSERT 0 1\n") {
		t.Fatalf("неверный ответ на Sync: %s (%v)", got.text, got.err)
	}
	if a.local("SELECT global_id FROM mmdb_apply.applied") != string(id) ||
		b.local("SELECT global_id FROM mmdb_apply.applied") != string(id) {
		t.Fatal("ошибка ответа изменила распределённый исход")
	}
	t.Logf("implicit Sync вернул 40003 при сохранённом COMMIT, global_id=%s", id)
}
