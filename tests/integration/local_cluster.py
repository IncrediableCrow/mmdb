#!/usr/bin/env python3
"""Сквозная проверка кластера. Запуск непривилегированным владельцем."""
import argparse
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
from workspace_tmp import temporary_root
import signal
import socket
import statistics
import subprocess
import tempfile
import time


def execute(args, **kwargs):
    return subprocess.run(args, text=True, capture_output=True, timeout=75, **kwargs)


def require(result):
    assert result.returncode == 0, (result.args, result.stdout, result.stderr)
    return result.stdout


def ports():
    endpoints = [socket.socket() for _ in range(3)]
    try:
        for endpoint in endpoints:
            endpoint.bind(("127.0.0.1", 0))
        return [endpoint.getsockname()[1] for endpoint in endpoints]
    finally:
        for endpoint in endpoints:
            endpoint.close()


def report(name, **values):
    print(json.dumps({"event": name, **values}, ensure_ascii=False), flush=True)


def rss(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    raise RuntimeError(f"VmRSS отсутствует для {pid}")


def bytes_under(root):
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def test(ctl, prefix, output, ipc, pqprobe, clients, faults, read_workload=0):
    config_path = output / "cluster.json"
    state = output / "state"
    config = {"profile": "p10-local", "cluster_id": "p10-qualification",
              "state_dir": str(state), "ipc_dir": str(ipc),
              "postgres_prefix": str(prefix), "database": "probe",
              "members": [{"id": i, "port": p} for i, p in enumerate(ports(), 1)],
              "tick_ms": 45, "operation_ms": 4000, "log_level": "debug"}
    if read_workload:
        config.update(read_trial=True, long_history=True, log_level="warn")
    config_path.write_text(json.dumps(config))

    def command(op, *args, failed=False):
        result = execute([ctl, "cluster", op, config_path, *map(str, args)])
        if failed:
            assert result.returncode != 0, (op, result.stdout)
            return result.stderr
        return json.loads(require(result) or "null")

    start = time.monotonic()
    require(execute([ctl, "cluster", "validate", config_path]))
    invalid = dict(config, members=[config["members"][0], config["members"][0], config["members"][2]])
    invalid_path = output / "invalid.json"
    invalid_path.write_text(json.dumps(invalid))
    assert execute([ctl, "cluster", "validate", invalid_path]).returncode != 0
    command("bootstrap")
    report("bootstrap", ms=(time.monotonic() - start) * 1000, bytes=bytes_under(state))
    assert "новый каталог" in command("bootstrap", failed=True)
    env = dict(os.environ, PGPASSFILE=str(state / "client.pgpass"), TMPDIR=str(output))
    processes = []
    latencies = []

    def ready(*expected, ms=20000):
        end = time.monotonic() + ms / 1000
        last = None
        while time.monotonic() < end:
            try:
                last = command("status")
            except AssertionError:
                time.sleep(.04)
                continue
            if last["Quorum"] and tuple(m["Member"]["id"] for m in last["Members"] if m["Eligible"]) == expected:
                return last
            time.sleep(.04)
        raise AssertionError(last)

    def begin(label):
        log = (output / f"{label}.log").open("w")
        start = time.monotonic()
        try:
            proc = subprocess.Popen([ctl, "cluster", "run", config_path], stdout=log, stderr=log)
            processes.append(proc)
        finally:
            log.close()
        status = ready(1, 2, 3)
        report(label, ms=(time.monotonic() - start) * 1000, leader=status["Leader"],
               generations=[m["Recovery"]["Local"]["Generation"] for m in status["Members"]])
        return proc

    def client_args(member):
        return [prefix / "bin/psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose",
                "-h", "127.0.0.1", "-p", str(config["members"][member - 1]["port"]), "-U", "mmdb_user", "-d", "probe"]

    def sql(member, *statements, failure=None):
        args = client_args(member)
        for statement in statements:
            args.extend(("-c", statement))
        start = time.monotonic()
        result = execute(args, env=env)
        elapsed = (time.monotonic() - start) * 1000
        if failure is not None:
            assert result.returncode != 0 and failure in result.stderr, (result.stdout, result.stderr)
            return result.stderr.strip()
        tags = require(result).splitlines()
        latencies.append(elapsed)
        report("sql", origin=member, tags=tags, ms=elapsed, phases=result.stderr.strip())
        return tags

    def write(member, i):
        tags = sql(member, f"INSERT INTO accounts(id,shard,amount) VALUES ({i},1,20)")
        assert tags == ["INSERT 0 1"], tags

    def same(*members):
        items = [command("rows", i) for i in members]
        assert items and all(x == items[0] for x in items), items
        return items[0]

    @contextmanager
    def lock(member):
        # Штатная локальная блокировка задерживает P7 apply без подстановки решений.
        args = client_args(member)
        args[args.index("127.0.0.1")] = str(ipc / str(member))
        args[args.index("mmdb_user")] = "mmdb_apply_worker"
        with subprocess.Popen(args, env=env, text=True, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as pg:
            pg.stdin.write("BEGIN;\nLOCK TABLE accounts IN SHARE ROW EXCLUSIVE MODE;\n")
            pg.stdin.flush()
            try:
                assert [pg.stdout.readline().strip(), pg.stdout.readline().strip()] == ["BEGIN", "LOCK TABLE"]
                yield
            finally:
                pg.stdin.write("ROLLBACK;\n")
                pg.stdin.close()
                assert pg.wait(timeout=8) == 0, pg.stderr.read()

    def active(decided):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            status = command("status")["Global"]
            if status["Active"] and bool(status["ActiveOutcome"]["Decision"]) == decided:
                return status["ActiveOutcome"]
            time.sleep(.04)
        raise AssertionError(status)

    def recovery_cases():
        with lock(1):
            with subprocess.Popen(client_args(1) + ["-c", "INSERT INTO accounts VALUES(900,1)"],
                                  env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as pg:
                waiting = active(False)
                pg.send_signal(signal.SIGINT)
                stdout, stderr = pg.communicate(timeout=12)
                assert pg.returncode != 0 and "57014" in stderr and not stdout, (stdout, stderr)
        ready(1, 2, 3)
        assert same(1, 2, 3)["accounts"] == []
        revoked = command("transaction", waiting["ID"])
        assert revoked["Decision"] == "ABORT" and revoked["Reason"] == "REVOKED"
        report("cancellation", outcome=revoked, response=stderr.strip())

        with ExitStack() as locks:
            locks.enter_context(lock(2))
            locks.enter_context(lock(3))
            with subprocess.Popen(client_args(1) + ["-c", "BEGIN", "-c", "INSERT INTO accounts VALUES(901,1)", "-c", "COMMIT"],
                                  env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as pg:
                pending = active(True)
                assert pending["Decision"] == "COMMIT" and not pending["Released"]
                stdout, stderr = pg.communicate(timeout=12)
                assert pg.returncode != 0 and "40003" in stderr and "COMMIT" not in stdout, (stdout, stderr)
                acknowledged = command("transaction", pending["ID"])
                assert acknowledged["Decision"] == "COMMIT" and not acknowledged["Released"]
                assert command("rows", 1)["bindings"] == [pending["ID"]]
                report("pending_commit", outcome=acknowledged, response=stderr.strip(), tags=stdout.splitlines())
        ready(1, 2, 3)
        done = command("transaction", pending["ID"])
        assert done["Released"] and done["Decision"] == "COMMIT"
        rows = same(1, 2, 3)
        assert rows["bindings"] == [pending["ID"]] and [row["id"] for row in rows["accounts"]] == [901]
        report("pending_recovered", outcome=done)

        oversize = sql(1, "INSERT INTO accounts(id,shard,note) VALUES(903,1,'" + "x" * 5000 + "')",
                       failure="54000")
        ready(1, 2, 3)
        assert same(1, 2, 3) == rows
        report("payload_rejection", response=oversize)

        key, intent = "8" * 32, "9" * 64
        registration = sql(1, f"SELECT mmdb_client.register_transaction('{key}','{intent}')",
                           f"/*mmdb:key={key}*/ BEGIN", "INSERT INTO accounts VALUES(904,1)", "COMMIT")
        ready(1, 2, 3)
        lookup = json.loads(sql(2, f"SELECT mmdb_client.transaction_status('{key}')")[0])
        assert lookup["global_id"] == registration[0] and lookup["decision"] == "COMMIT" and lookup["completion"] == "RELEASED"
        assert same(1, 2, 3)["bindings"] == [pending["ID"], lookup["global_id"]]
        report("optional_k5", outcome=lookup)


    def read_cases(n, proc):
        read_latencies = []

        def select(member, sqltext, expected):
            start = time.monotonic()
            assert sql(member, sqltext) == expected
            read_latencies.append((time.monotonic() - start) * 1000)

        first = "SELECT amount FROM accounts WHERE id=1"
        assert sql(1, "BEGIN READ ONLY", first, first, "COMMIT") == ["BEGIN", "COMMIT"]
        assert command("status")["Global"]["Registered"] == 0
        sql(1, "INSERT INTO accounts(id,shard,amount,note) VALUES(1,1,100,NULL),(2,1,100,'text')")
        select(1, first, ["100"])
        select(2, first, ["100"])
        select(3, first, ["100"])
        assert sql(2, "BEGIN", first,
                   "UPDATE accounts SET amount=amount+1 WHERE id=1", first,
                   "INSERT INTO accounts_aux(id,shard,amount) VALUES(3,2,17)",
                   "SELECT amount FROM accounts_aux WHERE id=3 AND shard=2", "COMMIT") == [
                       "BEGIN", "100", "UPDATE 1", "101", "INSERT 0 1", "17", "COMMIT"]
        select(1, first, ["101"])
        select(3, first, ["101"])
        ready(1, 2, 3)
        assert sql(3, "BEGIN", "UPDATE accounts SET amount=amount-1 WHERE id=1", first, "COMMIT") == [
            "BEGIN", "UPDATE 1", "100", "COMMIT"]
        select(1, first, ["100"])
        select(2, first, ["100"])
        select(3, "SELECT * FROM accounts_aux ORDER BY id LIMIT 1", ["3|2|17||||"])
        ready(1, 2, 3)
        sql(3, "DELETE FROM accounts_aux WHERE id=3 AND shard=2")
        select(3, "SELECT amount FROM accounts_aux WHERE id=3 AND shard=2", [])
        ready(1, 2, 3)
        before = command("status")["Global"]["Registered"]
        select(1, "SELECT note FROM accounts WHERE id=1", [""])
        sql(1, "SELECT amount FROM accounts FOR UPDATE", failure="0A000")
        sql(1, "SELECT pg_catalog.pg_sleep(1) FROM accounts", failure="0A000")
        sql(1, "BEGIN READ ONLY", "INSERT INTO accounts VALUES(999,1)", failure="25006")
        assert command("status")["Global"]["Registered"] == before
        sql(1, "BEGIN", "UPDATE accounts SET amount=amount+1 WHERE id=1", first,
            "INSERT INTO accounts(id,shard) VALUES(1,1)", failure="23505")
        select(1, first, ["100"])

        if pqprobe:
            for member in range(1, 4):
                pe = dict(env, PGHOST="127.0.0.1", PGPORT=str(config["members"][member-1]["port"]),
                          PGUSER="mmdb_user", PGDATABASE="probe")
                report("read_libpq", origin=member, tags=require(execute([pqprobe, "read"], env=pe)).splitlines())
        for index, client in enumerate(clients):
            ready(1, 2, 3)
            member = index % 3 + 1
            pe = dict(env, PGHOST="127.0.0.1", PGPORT=str(config["members"][member-1]["port"]),
                      PGUSER="mmdb_user", PGDATABASE="probe", P10_READ="1")
            pe["PGPASSWORD"] = (state / "client.pgpass").read_text().splitlines()[0].rsplit(":", 1)[1]
            report("read_client", program=Path(client[0]).name, result=require(execute(client, env=pe)).strip())
        if pqprobe:
            ready(1, 2, 3)
            pe = dict(env, PGHOST=str(ipc / "3"), PGPORT=str(config["members"][2]["port"]),
                      PGUSER="mmdb_user", PGDATABASE="probe")
            pe["PGPASSWORD"] = (state / "client.pgpass").read_text().splitlines()[0].rsplit(":", 1)[1]
            with subprocess.Popen([pqprobe, "stale-portal"], env=pe, stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as bound:
                assert [bound.stdout.readline().strip(), bound.stdout.readline().strip()] == ["BEGIN", "bound"]
                sql(1, "UPDATE accounts SET amount=amount+1 WHERE id=1")
                ready(1, 2, 3)
                stdout, stderr = bound.communicate(input="\n", timeout=10)
                assert bound.returncode == 0 and stdout.strip() == "57P03", (bound.returncode, stdout, stderr)
                report("snapshot_rejected", sqlstate=stdout.strip())
            select(3, first, ["101"])
            sql(1, "UPDATE accounts SET amount=amount-1 WHERE id=1")
        report("read_matrix", before=before, coverage="A/B/C, cross-origin, READ ONLY, mixed, rollback, NULL")

        # До RELEASE у третьего узла открыты чтение и старое локальное состояние.
        # После RELEASE свежий SELECT обязан дождаться актуального prefix либо отклониться.
        ready(1, 2, 3)
        with lock(3):
            assert sql(1, "UPDATE accounts SET amount=amount+1 WHERE id=1")[-1] == "UPDATE 1"
            lag_error = sql(3, first, failure="57P03")
            report("lag_rejected", error=lag_error)
        ready(1, 2, 3)
        select(3, first, ["101"])
        command("down", 3)
        ready(1, 2)
        sql(2, "UPDATE accounts SET amount=amount-1 WHERE id=1")
        select(1, first, ["100"])
        command("up", 3)
        ready(1, 2, 3)
        select(3, first, ["100"])
        command("down", 2)
        command("down", 3)
        assert not command("status")["Quorum"]
        report("read_no_quorum", error=sql(1, first, failure="57P03"))
        command("up", 2)
        command("up", 3)
        ready(1, 2, 3)

        def sample():
            status = command("status")["Global"]
            pids = [int((state / str(i) / "data/postmaster.pid").read_text().splitlines()[0]) for i in range(1, 4)]
            return dict(registered=status["Registered"], history_bytes=status["MetadataBytes"],
                        raft_bytes=[bytes_under(state / str(i) / "raft") for i in range(1, 4)],
                        pg_wal_bytes=[bytes_under(state / str(i) / "data/pg_wal") for i in range(1, 4)],
                        storage_bytes=bytes_under(state), supervisor_rss_kib=rss(proc.pid),
                        postmaster_rss_kib=[rss(pid) for pid in pids],
                        postgres_children_rss_kib=[
                            [rss(int(child)) for child in Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
                             if Path(f"/proc/{child}/status").exists()]
                            for pid in pids])

        rows_before = same(1, 2, 3)
        order = (1, 2, 3)
        initial = sample()
        start = time.monotonic()
        txn_ms, wait_ms = [], []
        for j in range(n):
            t = time.monotonic()
            ready(*order)
            wait_ms.append((time.monotonic()-t)*1000)
            member = order[j % 3]
            t = time.monotonic()
            if j % 2 == 0:
                sql(member, "BEGIN", first,
                    "UPDATE accounts SET amount=amount-1 WHERE id=1",
                    "UPDATE accounts SET amount=amount+1 WHERE id=2", first, "COMMIT")
            else:
                sql(member, "BEGIN", "UPDATE accounts SET amount=amount+1 WHERE id=1",
                    "UPDATE accounts SET amount=amount-1 WHERE id=2",
                    f"INSERT INTO accounts_aux(id,shard,amount) VALUES({j+1000},2,7)",
                    f"DELETE FROM accounts_aux WHERE id={j+1000} AND shard=2", "COMMIT")
            txn_ms.append((time.monotonic()-t)*1000)
            select(order[(j+1) % 3], first, [str(99 if j % 2 == 0 else 100)])
        duration = time.monotonic() - start
        ready(*order)
        rows_after = same(*order)
        assert rows_after["accounts"] == rows_before["accounts"]
        assert rows_after["accounts_aux"] == rows_before["accounts_aux"]
        assert rows_after["watermark"] == rows_before["watermark"] + n
        assert len(set(rows_after["bindings"])) == len(rows_after["bindings"]) == len(rows_before["bindings"]) + n
        report("read_workload", attempted=n, committed=n, aborted=0, unknown=0, seconds=duration,
               tps=n/duration, transaction_median=statistics.median(txn_ms),
               transaction_p95=sorted(txn_ms)[(95*n+99)//100-1] if n >= 20 else None,
               transaction_p99=sorted(txn_ms)[(99*n+99)//100-1] if n >= 100 else None,
               read_median=statistics.median(read_latencies[-n:]), ready_wait_median=statistics.median(wait_ms),
               initial=initial, final=sample())
        outcome = command("transaction", rows_after["bindings"][-1])
        def compact_when_idle(member):
            deadline = time.monotonic() + config["operation_ms"] / 1000
            while True:
                attempt = execute([ctl, "cluster", "compact", config_path, str(member)])
                if attempt.returncode == 0:
                    return json.loads(attempt.stdout)
                if "temporary_unavailability" not in attempt.stderr or time.monotonic() >= deadline:
                    return json.loads(require(attempt))
                time.sleep(.05)

        snapshots = [compact_when_idle(member) for member in order]
        compacted = sample()
        compacted["snapshots"] = snapshots
        assert compacted["registered"] == initial["registered"] + n
        command("stop")
        assert proc.wait(timeout=25) == 0
        begin("restart")
        assert command("transaction", outcome["ID"]) == outcome
        assert same(*order) == rows_after
        select(3, first, ["100"])
        sql(3, "UPDATE accounts SET amount=amount+1 WHERE id=1")
        select(2, first, ["101"])
        report("retained", outcome=outcome, compacted=compacted)
        if n != 10:
            return
        ready(*order)
        with subprocess.Popen(client_args(3), env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as client:
            client.stdin.write(f"BEGIN READ ONLY;\n{first};\n")
            client.stdin.flush()
            assert [client.stdout.readline().strip(), client.stdout.readline().strip()] == ["BEGIN", "101"]
            sql(1, "UPDATE accounts SET amount=amount+1 WHERE id=1")
            client.stdin.write(f"{first};\nCOMMIT;\n")
            client.stdin.flush()
            assert [client.stdout.readline().strip(), client.stdout.readline().strip()] == ["102", "COMMIT"]
            client.stdin.close()
            assert client.wait(timeout=8) == 0, client.stderr.read()
            report("read_committed_new_snapshot", same_session=True, seen=[101, 102])

        ready(*order)
        assert sql(2, "BEGIN", "UPDATE accounts SET amount=amount+1 WHERE id=1",
                   first, "ROLLBACK") == ["BEGIN", "UPDATE 1", "103", "ROLLBACK"]
        select(2, first, ["102"])
        ready(*order)
        checkpoint = command("checkpoint", 1)
        old = command("status")["Members"][2]["Recovery"]["Local"]["Generation"]
        command("down", 3)
        ready(1, 2)
        sql(2, "UPDATE accounts SET amount=amount+1 WHERE id=1")
        select(1, first, ["103"])
        ready(1, 2)
        sql(1, "UPDATE accounts SET amount=amount+1 WHERE id=1")
        select(2, first, ["104"])
        (state / "3/data").rename(state / "3/prior-data")
        command("restore", 3, checkpoint["id"])
        result = execute(client_args(3) + ["-c", first], env=env)
        if result.returncode == 0:
            assert result.stdout.strip() == "104", result.stdout
        else:
            assert "57P03" in result.stderr, result.stderr
        restored = ready(*order)["Members"][2]["Recovery"]["Local"]["Generation"]
        assert restored != old
        select(3, first, ["104"])
        sql(3, "UPDATE accounts SET amount=amount-1 WHERE id=1")
        select(2, first, ["103"])
        report("read_restored", old_generation=old, new_generation=restored,
               read_outcome="104" if result.returncode == 0 else "57P03")

        # Контроль несовместимого prefix выполняется только на одноразовом стенде.
        ready(*order)
        args = client_args(3)
        args[args.index("127.0.0.1")] = str(ipc / "3")
        args[args.index("mmdb_user")] = "mmdb_apply_worker"
        require(execute(args + ["-c", "UPDATE mmdb_apply.prefix SET generation='fixture-mismatch'"], env=env))
        report("read_wrong_generation", error=sql(3, first, failure="57P03"))


    try:
        proc = begin("initial")
        report("activation", **command("capabilities"))
        if read_workload:
            read_cases(read_workload, proc)
            return
        if faults:
            recovery_cases()
            return
        start = time.monotonic()
        for i in range(10):
            ready(1, 2, 3)
            if i < 9:
                write(i % 3 + 1, i + 100)
            else:
                assert sql(1, "BEGIN", "UPDATE accounts SET amount=amount-5 WHERE id=100",
                           "UPDATE accounts SET amount=amount+5 WHERE id=101",
                           "INSERT INTO accounts_aux(id,shard) VALUES(100,1),(100,2)",
                           "DELETE FROM accounts WHERE id=108", "COMMIT")[-1] == "COMMIT"
        ready(1, 2, 3)
        data = same(1, 2, 3)
        amounts = {r["id"]: r["amount"] for r in data["accounts"]}
        assert len(set(data["bindings"])) == data["watermark"] == 10
        assert amounts == {100: 15, 101: 25, **dict.fromkeys(range(102, 108), 20)}
        assert [(r["id"], r["shard"]) for r in data["accounts_aux"]] == [(100, 1), (100, 2)]
        initial_id = data["bindings"][0]
        outcome_before = command("transaction", initial_id)
        assert outcome_before["Decision"] == "COMMIT" and outcome_before["Released"]
        report("workload", transactions=10, ms=(time.monotonic() - start) * 1000,
               median_ms=statistics.median(latencies), max_ms=max(latencies), watermark=data["watermark"],
               first=outcome_before, bytes=bytes_under(state), supervisor_rss_kib=rss(proc.pid),
               postgres_rss_kib=[rss(int((state / str(i) / "data/postmaster.pid").read_text().splitlines()[0])) for i in range(1, 4)])

        # Конкурентный admission, rollback и следующий grant без ручного RELEASE.
        with subprocess.Popen(client_args(1), env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as p:
            p.stdin.write("BEGIN;\nINSERT INTO accounts(id,shard) VALUES(900,1);\n")
            p.stdin.flush()
            assert [p.stdout.readline().strip(), p.stdout.readline().strip()] == ["BEGIN", "INSERT 0 1"]
            revoked_id = command("status")["Global"]["Active"]
            assert revoked_id
            error = sql(2, "INSERT INTO accounts(id,shard) VALUES(901,1)", failure="55P03")
            p.stdin.write("ROLLBACK;\n")
            p.stdin.flush()
            assert p.stdout.readline().strip() == "ROLLBACK"
            p.stdin.close()
            assert p.wait(timeout=8) == 0
        ready(1, 2, 3)
        assert same(1, 2, 3) == data
        revoked = command("transaction", revoked_id)
        assert revoked["Decision"] == "ABORT" and revoked["Reason"] == "REVOKED" and revoked["Released"]
        report("concurrent_rollback", rejection=error, outcome=revoked)
        error = sql(3, "BEGIN", "UPDATE accounts SET amount=amount+1 WHERE id=102",
                    "INSERT INTO accounts(id,shard) VALUES(100,1)", failure="23505")
        ready(1, 2, 3)
        assert same(1, 2, 3) == data
        report("sql_error", rejection=error)
        assert sql(1, "SELECT 1") == ["1"]
        report("read_contract", rejection=sql(1, "SELECT amount FROM accounts WHERE id=100", failure="0A000"))

        for absent in range(1, 4):
            start = time.monotonic()
            command("down", absent)
            pair = tuple(i for i in range(1, 4) if i != absent)
            for index, origin in enumerate(pair):
                ready(*pair)
                write(origin, 110 + absent * 2 + index)
            ready(*pair)
            same(*pair)
            command("up", absent)
            ready(1, 2, 3)
            data = same(1, 2, 3)
            report("pair", members=pair, returned=absent, watermark=data["watermark"],
                   elapsed_ms=(time.monotonic() - start) * 1000)

        command("down", 2)
        command("down", 3)
        assert not command("status")["Quorum"]
        error = sql(1, "INSERT INTO accounts(id,shard) VALUES(902,1)", failure="ERROR:")
        assert command("rows", 1) == data
        command("up", 2)
        command("up", 3)
        ready(1, 2, 3)
        report("no_quorum", rejection=error)

        checkpoint = command("checkpoint", 1)
        before = command("status")["Members"][2]["Recovery"]["Local"]["Generation"]
        start = time.monotonic()
        command("down", 3)
        ready(1, 2)
        write(2, 120)
        ready(1, 2)
        write(1, 121)
        (state / "3/data").rename(state / "3/prior-data")
        command("restore", 3, checkpoint["id"])
        status = ready(1, 2, 3)
        after = status["Members"][2]["Recovery"]["Local"]["Generation"]
        assert before != after
        restored = same(1, 2, 3)
        write(3, 122)
        ready(1, 2, 3)
        report("restore", checkpoint=checkpoint, old_generation=before, new_generation=after,
               restored_watermark=restored["watermark"], elapsed_ms=(time.monotonic() - start) * 1000)

        def client_env(target):
            return dict(env, PGHOST="127.0.0.1", PGPORT=str(config["members"][target-1]["port"]),
                        PGUSER="mmdb_user", PGDATABASE="probe")

        if pqprobe:
            ready(1, 2, 3)
            res = execute([pqprobe, "params"], env=client_env(1))
            report("libpq", origin=1, mode="params", stdout=require(res), stderr=res.stderr)
            ready(1, 2, 3)
            with subprocess.Popen([pqprobe, "prepared"], env=client_env(2), stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as p:
                lines = []
                for line in p.stdout:
                    lines.append(line.strip())
                    if line.strip() == "first":
                        ready(1, 2, 3)
                        p.stdin.write("\n")
                        p.stdin.flush()
                assert p.wait(timeout=10) == 0, p.stderr.read()
                assert lines.count("INSERT 0 1") == 4 and "COMMIT" in lines and "DISCARD ALL" in lines
                report("libpq", origin=2, mode="prepared", tags=lines)
            ready(1, 2, 3)

        for index, client in enumerate(clients):
            ready(1, 2, 3)
            e = client_env(index % 3 + 1)
            # JDBC использует стандартный параметр getConnection password.
            e["PGPASSWORD"] = (state / "client.pgpass").read_text().splitlines()[0].rsplit(":", 1)[1]
            e["P10_ROW_ID"] = str(130 + index)
            result = execute(client, env=e)
            report("client", program=Path(client[0]).name, result=require(result).strip())
        ready(1, 2, 3)
        data = same(1, 2, 3)
        start = time.monotonic()
        for member in range(1, 4):
            command("compact", member)
        assert command("transaction", initial_id) == outcome_before
        assert command("transaction", revoked_id) == revoked
        report("compaction", ms=(time.monotonic() - start) * 1000, bytes=bytes_under(state))

        for member in range(1, 4):
            command("postgres-stop", member)
            assert not command("status")["Members"][member-1]["Eligible"]
            command("postgres-start", member)
            command("gcs-restart", member)
            ready(1, 2, 3)
        assert same(1, 2, 3) == data
        command("stop")
        assert proc.wait(timeout=25) == 0
        begin("restart")
        assert command("transaction", initial_id) == outcome_before
        assert command("transaction", revoked_id) == revoked
        assert same(1, 2, 3) == data
        write(2, 123)
        ready(1, 2, 3)
        final = same(1, 2, 3)
        assert final["watermark"] == data["watermark"] + 1
        report("complete", transactions=final["watermark"], bytes=bytes_under(state))
        # Достижение development лимита проверяется по согласованному счётчику.
        status = command("status")["Global"]
        while status["Registered"] + 1 < status["Limit"]:
            write(1, 300 + status["Registered"])
            status = ready(1, 2, 3)["Global"]
        before_limit = same(1, 2, 3)
        rejection = sql(1, "INSERT INTO accounts(id,shard) VALUES(399,1)", failure="55P03")
        status = command("status")["Global"]
        assert status["Registered"] == status["Limit"] and same(1, 2, 3) == before_limit
        report("capacity", rejection=rejection, registered=status["Registered"], limit=status["Limit"],
               watermark=before_limit["watermark"])
    finally:
        if any(p.poll() is None for p in processes):
            try:
                command("stop")
            except AssertionError:
                for proc in processes:
                    if proc.poll() is None:
                        proc.terminate()
            for proc in processes:
                proc.wait(timeout=30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ctl", type=lambda path: Path(path).resolve())
    parser.add_argument("prefix", type=lambda path: Path(path).resolve())
    parser.add_argument("--output", type=lambda path: Path(path).resolve())
    parser.add_argument("--libpq", type=lambda path: Path(path).resolve())
    parser.add_argument("--client", action="append", default=[], type=json.loads)
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--read-workload", type=int, default=0, choices=(10, 100))
    args = parser.parse_args()
    if args.output is not None:
        args.output.mkdir(mode=0o700)
        test(args.ctl, args.prefix, args.output, args.output / "ipc", args.libpq, args.client, args.faults, args.read_workload)
    else:
        with tempfile.TemporaryDirectory(prefix="p10-", dir=temporary_root()) as directory:
            root = Path(directory)
            test(args.ctl, args.prefix, root, root / "ipc", args.libpq, args.client, args.faults, args.read_workload)
