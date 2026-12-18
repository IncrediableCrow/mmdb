#!/usr/bin/env python3
"""Проверка replacement через независимый runtime и стандартный psql."""

import argparse
import base64
import hashlib
import http.client
import json
import os
import secrets
import ssl
import subprocess
import time
from pathlib import Path

from local_cluster import execute, report, require
from independent_nodes import endpoints


def until(check, failure, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(.1)
    raise AssertionError(failure)


def test(ctl, prefix, certs, root, order, interrupt, summary_runtime=None, retirement=False, archive=False, streamed=False):
    root.mkdir(mode=0o700)
    cluster = "membership-replacement-test"
    count = 3 + len(order)
    require(execute([certs, root, cluster, str(count)]))
    ports = endpoints(count * 2)
    peers = [{"id": n, "port": ports[n-1], "peer": f"127.0.0.1:{ports[n+count-1]}"} for n in range(1, count+1)]
    environment = dict(os.environ, TMPDIR=str(root),
                       MMDB_BOOTSTRAP_PASSWORD=base64.b32encode(secrets.token_bytes(20)).decode())
    boundary = root/"summary-boundary"
    if summary_runtime:
        assert order == [1, 2, 3]
        environment["MMDB_SNAPSHOT_FIXTURE"] = str(boundary)
    principal = secrets.token_hex(16)
    processes = {}
    active_retirement = archive and os.environ.get("MMDB_TEST_REPLACEMENT_AFTER_ACTIVE_RETIREMENT") == "1"
    k5_key = secrets.token_hex(16)
    k5_intent = "a"*64
    k5_id = None
    archived_index = None
    archived_digest = None
    additional_outcomes = {}

    def args(n, action, *extra):
        return [ctl, "cluster", action, root/f"{n}.json", *map(str, extra)]

    def command(n, action, *extra, wait=False):
        result = execute(args(n, action, *extra), env=environment)
        if wait and result.returncode:
            return None
        return json.loads(require(result) or "null")

    def begin(n):
        with (root/f"{n}.log").open("a") as log:
            processes[n] = subprocess.Popen(args(n, "run"), env=environment, stdout=log, stderr=log)

    def stop(n):
        command(n, "stop")
        assert processes.pop(n).wait(timeout=40) == 0

    def ready(*nodes):
        def current():
            for n in nodes:
                s = command(n, "status", wait=True)
                if not s or not s["Quorum"] or not any(m["Member"]["id"] == n and m["Eligible"] for m in s["Members"]):
                    return False
            return True
        until(current, f"участники {nodes} не получили READY", timeout=45)

    def client(n):
        return [prefix/"bin/psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-h", "127.0.0.1",
                "-p", str(peers[n-1]["port"]), "-U", "mmdb_user", "-d", "probe"]

    def client_env(n):
        return dict(environment, PGPASSFILE=str(root/f"s{n}"/"client.pgpass"))

    def sql(n, *statements, reject=False):
        args = client(n)
        for statement in statements:
            args.extend(("-c", statement))
        attempt = execute(args, env=client_env(n))
        if reject:
            assert attempt.returncode and not attempt.stdout, (attempt.stdout, attempt.stderr)
            return attempt.stderr.strip()
        return require(attempt).strip()

    def same_state(nodes):
        states = [command(n, "rows", n) for n in nodes]
        if streamed:
            # S1 v3 восстанавливает только markers после baseline. Все
            # совпадающие позиции должны иметь те же global IDs.
            longest = max(states, key=lambda state: len(state["bindings"]))
            expected = {key: value for key, value in longest.items() if key != "bindings"}
            for state in states:
                actual = {key: value for key, value in state.items() if key != "bindings"}
                bindings = state["bindings"]
                assert actual == expected and (not bindings or longest["bindings"][-len(bindings):] == bindings), states
        else:
            assert all(state == states[0] for state in states), states
        return states[0]

    def outcomes(node, previous):
        assert all(command(node, "transaction", key) == state for key, state in previous.items())

    def retired_transport(old, survivor):
        context = ssl.create_default_context(cafile=root/"ca.pem")
        context.load_cert_chain(root/f"{old}.pem", root/f"{old}.key")
        host, port = peers[survivor-1]["peer"].split(":")
        conn = http.client.HTTPSConnection(host, int(port), context=context, timeout=5)
        try:
            conn.request("POST", "/v1/health", headers={"X-MMDB-Protocol": "1", "X-MMDB-Development": "true"})
            response = conn.getresponse()
            assert response.status == 403
            response.read()
        finally:
            conn.close()

    def replace(voters, index, target):
        new = 4 + index
        healthy = [n for n in voters if n != target]
        observer = healthy[0]
        operation = f"replace-{target}"
        before = same_state(voters)
        previous = {key: command(observer, "transaction", key) for key in before["bindings"]}
        gcs_only = os.environ.get("MMDB_TEST_GCS_ONLY_LOSS") == "1"
        old_binding = next(m["Recovery"] for m in command(target,"status")["Members"]
                           if m["Member"]["id"]==target)
        stop(target)
        if gcs_only:
            old_dir=root/f"s{target}"/str(target)
            old_pgdata=old_dir/"data"
            old_control=hashlib.sha256((old_pgdata/"global/pg_control").read_bytes()).hexdigest()
            old_storage=command(observer,"retention-status")
            (old_dir/"raft").rename(old_dir/"raft-isolated-loss-fixture")
            begin(target)
            try:
                def old_runtime_refused():
                    status=command(target,"status",wait=True)
                    if status and not status["Quorum"]:
                        return status
                refused=until(old_runtime_refused,"старая Raft identity не отказала после потери storage")
                assert not any(m["Eligible"] for m in refused["Members"])
            finally:
                stop(target)
            assert not (old_dir/"raft").exists()
            assert hashlib.sha256((old_pgdata/"global/pg_control").read_bytes()).hexdigest()==old_control
            report("gcs_only_identity_refused",member=target,pgdata=old_binding,watermark=before["watermark"],
                   bindings=before["bindings"],archive=old_storage["ActiveArchiveDigest"],
                   retirement_index=old_storage["ActiveArchiveIndex"])
        else:
            (root/f"s{target}").rename(root/f"s{target}-lost")
        if active_retirement and index == 0:
            archive_path = root/f"s{healthy[1]}"/str(healthy[1])/"outcome-archive"/(archived_digest+".v1")
            held = archive_path.with_suffix(".fixture")
            archive_path.rename(held)
            try:
                denied = execute(args(observer,"replacement-assess",target), env=environment)
                assert denied.returncode
                report("replacement_without_verified_survivor_rejected",target=target)
            finally:
                held.rename(archive_path)
        assessed = until(lambda: command(observer, "replacement-assess", target, wait=True), "assessment недоступен")
        assert assessed["Target"]["Member"] == target
        pause = time.monotonic()
        if retirement:
            state = until(lambda:command(observer,"replacement-start",target,new,operation,wait=True),
                          "replacement после retention не получил актуальные health proofs",45)
        else:
            state = command(observer, "replacement-start", target, new, operation)
        assert state["Lease"]["ID"] == operation

        def registered():
            state = command(observer, "replacement-status", wait=True)
            if state and state["Membership"]["Learner"] == new and state["Membership"]["Retired"][-1] == target:
                return state
            return None

        learner = until(registered, "learner не зарегистрирован")
        report("learner_registered", state=learner)
        ready(*healthy)
        assert sql(observer, "SELECT amount FROM accounts WHERE id=1") == str(42 + index*2)
        assert sql(healthy[1], "UPDATE accounts SET amount=amount+1 WHERE id=1") == "UPDATE 1"
        report("client_resumed", operation=operation, elapsed_ms=(time.monotonic()-pause)*1000)
        ready(*healthy)
        retired_transport(target, observer)
        if interrupt:
            denied = execute(args(observer, "drain", observer, "conflicting-stop"), env=environment)
            assert denied.returncode and "maintenance_occupied" in denied.stderr
            lost = root/f"s{target}-lost"
            lost.rename(root/f"s{target}")
            begin(target)
            def online():
                status = command(target, "status", wait=True)
                return status and any(item["Member"]["id"] == target and item["Recovery"]["PostgreSQLOnline"]
                                      for item in status["Members"])
            until(online, "старый PostgreSQL не запустился для отрицательной проверки")
            read = sql(target, "SELECT amount FROM accounts WHERE id=1", reject=True)
            write = sql(target, "UPDATE accounts SET amount=0 WHERE id=1", reject=True)
            assert "57P03" in read and any(code in write for code in ("55P03", "57P03", "40003")), (read, write)
            stop(target)
            (root/f"s{target}").rename(lost)
            report("retired_sql_refused", member=target, read=read, write=write)
            stop(healthy[1])
            begin(healthy[1])
            ready(*healthy)
            resumed = command(observer, "replacement-start", target, new, operation)
            assert resumed["Lease"] == learner["Lease"]
            assert resumed["Membership"]["Learner"] == new
            report("resume_after_voter_restart", operation=operation, epoch=resumed["Membership"]["Epoch"])

        if archive:
            for n in healthy:
                until(lambda: command(n,"compact",n,wait=True), "нет v5 compaction для learner")
        command(new, "bootstrap")
        staged_gate=os.environ.get("MMDB_TEST_ARCHIVE_STAGED_GATE")
        if staged_gate:
            Path(staged_gate).touch()
        cuts=os.environ.get("MMDB_TEST_ARCHIVE_SNAPSHOT_CUTS")
        if cuts:
            cut_dir=Path(cuts)
            cut_dir.mkdir()
            receiver=root/f"s{new}"/str(new)
            phases=("snapshot.descriptor","snapshot.transfer","snapshot.bytes-before-validation","snapshot.before-sync",
                    "archive.before-index","archive.index-transaction","archive.index-durable","snapshot.validated","snapshot.persisted")
            if os.environ.get("MMDB_TEST_ARCHIVE_ONLY_INDEX_TRANSACTION")=="1":
                phases=("archive.index-transaction",)
            for phase in phases:
                (cut_dir/str(new)).write_text(phase)
                begin(new)
                killed=processes.pop(new)
                assert killed.wait(timeout=45)==-9
                (root/f"i{new}"/"admin.sock").unlink(missing_ok=True)

                assert not (cut_dir/str(new)).exists()
                assert not (receiver/"data"/"postmaster.pid").exists()
                log_path=root/f"{new}.log"
                boundary=[json.loads(line) for line in log_path.read_text().splitlines()
                          if line.startswith("{") and '"msg":"archive_process_cut"' in line][-1]
                assert boundary["boundary"]==phase
                raft=receiver/"raft"
                chain=json.loads((raft/"CURRENT").read_bytes()[32:])
                base=json.loads((raft/chain[0]).read_bytes()[32:])["Base"]
                persisted=int((base["Snapshot"] or {}).get("metadata",{}).get("index",0))
                assert (persisted>0)==(phase=="snapshot.persisted")
                if phase=="archive.index-transaction":
                    local_archive=receiver/"outcome-archive"
                    assert hashlib.sha256((local_archive/(archived_digest+".v1")).read_bytes()).hexdigest()==archived_digest
                    assert not (local_archive/"active"/(archived_digest+".index-v1")).exists()
                    assert list((local_archive/"active").glob(".archive-index-*"))
                if phase=="snapshot.persisted":
                    assert boundary["applied"]<persisted and boundary["committed"]>=persisted
                report("c6_snapshot_crash",phase=phase,persisted=persisted,boundary=boundary,member=new)
        leader_gates=os.environ.get("MMDB_TEST_ARCHIVE_LEADER_GATES")
        transfer_gate=os.environ.get("MMDB_TEST_ARCHIVE_TRANSFER_GATE")
        if leader_gates and transfer_gate:
            Path(transfer_gate).touch()
        begin(new)
        log = root/f"{new}.log"
        if leader_gates and transfer_gate:
            try:
                until(lambda:any('"msg":"archive_transfer_fixture_wait"' in (root/f"{n}.log").read_text()
                                 for n in healthy),"нет paused archive transfer")
                original=command(observer,"status")["Leader"]
                successor=next(n for n in healthy if n!=original)
                Path(leader_gates).mkdir(exist_ok=True)
                (Path(leader_gates)/str(original)).write_text(str(successor))
                until(lambda:(command(observer,"status",wait=True) or {}).get("Leader")==successor,
                      "leader не изменился во время acquisition")
                assert command(observer,"status")["Quorum"]
                state=command(observer,"replacement-status")
                assert state["Lease"]["ID"]==operation and state["Membership"]["Learner"]==new
                assert '"msg":"archive_dependency_staged"' not in log.read_text()
                report("c6_leader_during_acquisition_and_learner",old=original,new=successor,learner=new,operation=operation)
            finally:
                Path(transfer_gate).unlink(missing_ok=True)
        if staged_gate:
            try:
                until(lambda:'"msg":"archive_staged_cut"' in log.read_text(),"нет разреза archive staging")
                receiver=root/f"s{new}"/str(new)
                assert (receiver/"outcome-archive"/(archived_digest+".v1")).exists()
                assert "restored snapshot" not in log.read_text()
                process=processes.pop(new)
                process.kill()
                process.wait(timeout=15)
                # После SIGKILL child PostgreSQL ещё не был запущен.
                assert not (receiver/"data"/"postmaster.pid").exists()
            finally:
                Path(staged_gate).unlink(missing_ok=True)
            begin(new)
            report("archive_staged_crash_restarted",member=new,digest=archived_digest)
        until(lambda: "sst_staged" in log.read_text(), "отсутствует S1 transfer", timeout=45)
        if interrupt:
            prepared = root/f"s{new}"/str(new)
            until(lambda: (prepared/"learner-restore-preparation").exists() and (prepared/"data").exists(),
                  "не началась offline подготовка PGDATA")
            cold = sql(new, "INSERT INTO accounts (id,shard,amount) VALUES (99,1,100)", reject=True)
            report("learner_sql_refused", member=new, result=cold)
            stop(new)
            assert not (prepared/"recovery/recovery.json").exists(), "ожидался разрез до durable intent P8"
        start = time.monotonic()
        assert sql(observer, "UPDATE accounts SET amount=amount+1 WHERE id=1") == "UPDATE 1"
        observed = command(observer, "replacement-status")
        assert observed["Membership"]["Learner"] == new and observed["Lease"]["ID"] == operation
        ready(*healthy)
        assert sql(healthy[1], f"INSERT INTO accounts (id,shard,amount) VALUES ({new},1,45)") == "INSERT 0 1"
        pair_rows = command(observer, "rows", observer)
        pair_decisions = [command(observer, "transaction", key) for key in pair_rows["bindings"][-2:]]
        assert all(d["Decision"] == "COMMIT" and d["Released"] and d["ReceiptCount"] == 2 for d in pair_decisions)
        report("healthy_pair_sql", operation=operation, elapsed_ms=(time.monotonic()-start)*1000, receipts=[2, 2])
        if interrupt:
            ready(*healthy)
            with subprocess.Popen(client(observer), env=client_env(observer), text=True, stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE) as writer:
                writer.stdin.write("BEGIN;\nUPDATE accounts SET amount=0 WHERE id=1;\n")
                writer.stdin.flush()
                assert [writer.stdout.readline().strip(), writer.stdout.readline().strip()] == ["BEGIN", "UPDATE 1"]
                try:
                    begin(new)
                    until(lambda: "learner_postgres_recovered" in log.read_text(), "learner не завершил P8 под активным GRANT", timeout=45)
                    staged = [json.loads(line) for line in log.read_text().splitlines() if '"msg":"sst_staged"' in line]
                    assert len(staged) >= 2 and len({(event["operation"], event["checkpoint"]) for event in staged}) == 1
                    assert command(observer, "replacement-status")["Membership"]["Learner"] == new
                    abort_id = command(observer, "status")["Global"]["Active"]
                    assert abort_id
                    read = sql(new, "SELECT amount FROM accounts WHERE id=1", reject=True)
                    write = sql(new, "INSERT INTO accounts (id,shard,amount) VALUES (99,1,100)", reject=True)
                    assert "57P03" in read and any(code in write for code in ("55P03", "57P03")), (read, write)
                    report("online_learner_sql_refused", member=new, read=read, write=write)
                    report("resume_sst_same_pin", operation=operation, checkpoint=staged[0]["checkpoint"])
                finally:
                    writer.stdin.write("ROLLBACK;\n")
                    writer.stdin.close()
                    assert writer.stdout.readline().strip() == "ROLLBACK"
                    assert writer.wait(timeout=10) == 0, writer.stderr.read()
        after = [new if n == target else n for n in voters]
        ready(*after)

        def complete():
            state = command(observer, "replacement-status", wait=True)
            return state if state and state["Lease"] is None and state["Membership"]["Voters"] == after else None

        complete_state = until(complete, "операция осталась незавершённой")
        if interrupt:
            decision = command(observer, "transaction", abort_id)
            assert decision["Decision"] == "ABORT" and decision["Released"]
            additional_outcomes[abort_id] = decision
            report("active_grant_delayed_promotion", operation=operation, abort=abort_id)
        if archive:
            assert "archive_dependency_staged" in log.read_text()
            report("archive_learner_installed", member=new, operation=operation)
        assert "restored snapshot" in log.read_text() and "learner_postgres_recovered" in log.read_text()
        assert sql(new, "SELECT amount FROM accounts WHERE id=1") == str(44 + index*2)
        assert sql(new, f"SELECT amount FROM accounts WHERE id={new}") == "45"
        assert sql(new, "BEGIN", f"UPDATE accounts SET amount=amount+1 WHERE id={new}", "COMMIT") == "BEGIN\nUPDATE 1\nCOMMIT"
        report("promoted_client_commit", member=new, operation=operation)
        ready(*after)
        actual = same_state(after)
        if streamed:
            state = command(new, "status")
            recovery = next(m["Recovery"] for m in state["Members"] if m["Member"]["id"] == new)
            assert recovery["BaselinePosition"] > 0 and recovery["AgreedReady"], recovery
            installs = [json.loads(line) for line in log.read_text().splitlines()
                        if '"msg":"learner_postgres_recovered"' in line]
            assert any(event["installed"] and event["baseline"] == recovery["BaselinePosition"]
                       and event["source"] == "S1" for event in installs), installs
            report("s1_v3_promoted", member=new, status=recovery)
        else:
            assert actual["bindings"][:len(before["bindings"])] == before["bindings"]
        if active_retirement:
            retention_state=command(new,"retention-status")
            assert retention_state["ActiveArchiveIndex"]==archived_index
            assert retention_state["ArchivedRegistrations"]==2
            assert retention_state["ActiveRegistrations"]==len(actual["bindings"])-2
            lookup=json.loads(sql(new,f"SELECT mmdb_client.transaction_status('{k5_key}')"))
            assert lookup["global_id"]==k5_id and lookup["completion"]=="RELEASED",lookup
            assert sql(new,f"SELECT mmdb_client.register_transaction('{k5_key}','{k5_intent}')")==k5_id
            conflict=sql(new,f"SELECT mmdb_client.register_transaction('{k5_key}','"+("b"*64)+"')",reject=True)
            assert "23505" in conflict,conflict
            report("archive_replacement_history",member=new,operation=operation,index=archived_index,
                   registrations=retention_state["ActiveRegistrations"],remaining=retention_state["RemainingRegistrations"])
        if gcs_only:
            binding=next(m["Recovery"] for m in command(new,"status")["Members"] if m["Member"]["id"]==new)
            assert binding["Local"]["Generation"]!=old_binding["Local"]["Generation"]
            assert hashlib.sha256((old_pgdata/"global/pg_control").read_bytes()).hexdigest()==old_control
            report("gcs_only_authorized_replacement",old=target,new=new,pgdata=binding,original_pgdata_preserved=True)
        outcomes(new, previous)
        retry = command(observer, "replacement-start", target, new, operation)
        assert retry == complete_state
        fail = execute(args(observer, "replacement-start", new, target, f"retired-{target}"), env=environment)
        assert fail.returncode and "retired member ID" in fail.stderr
        report("replacement_completed", state=complete_state, floor=actual["watermark"],
               bindings=len(actual["bindings"]), elapsed_ms=(time.monotonic()-pause)*1000)
        return after

    try:
        for n in range(1, count+1):
            cfg = {"profile": "p10-local", "dynamic_membership": True, "cluster_id": cluster,
                   "database": "probe", "state_dir": str(root/f"s{n}"), "ipc_dir": str(root/f"i{n}"),
                   "postgres_prefix": str(prefix), "members": peers[:3], "replacement_peers": peers[3:],
                   "tick_ms": 45, "operation_ms": 4000, "log_level": "info", "read_trial": True, "long_history": True,
                   "node": {"member": n, "ca": str(root/"ca.pem"), "certificate": str(root/f"{n}.pem"),
                            "key": str(root/f"{n}.key"), "principal": principal}}
            (root/f"{n}.json").write_text(json.dumps(cfg))
            if n <= 3:
                command(n, "bootstrap")
        voters = [1, 2, 3]
        for n in voters:
            begin(n)
        ready(*voters)
        if active_retirement:
            initial=sql(3,f"SELECT mmdb_client.register_transaction('{k5_key}','{k5_intent}')",
                        f"/*mmdb:key={k5_key}*/ BEGIN","INSERT INTO accounts (id,shard,amount) VALUES (1,1,42)","COMMIT")
            k5_id, *tags=initial.splitlines()
            assert len(k5_id)==64 and tags==["BEGIN","INSERT 0 1","COMMIT"],initial
        else:
            assert sql(3, "INSERT INTO accounts (id,shard,amount) VALUES (1,1,42)") == "INSERT 0 1"
        ready(*voters)
        if retirement:
            first,second,third=voters
            checkpoint_action = "checkpoint-v3" if streamed else "checkpoint-v2"
            capture=until(lambda:command(first,checkpoint_action,first,wait=True),"нет retention checkpoint")
            cp=capture["Manifest"]["ID"]
            proof=until(lambda:command(second,checkpoint_action,second,cp,wait=True),"нет второй durable copy")
            assert proof["AvailableIndex"]
            assert command(third,checkpoint_action,third,cp)["Manifest"]==proof["Manifest"]
            for n in voters:
                command(n,"retention-baseline",n,cp)
            epoch=command(first,"retention-status")["Epoch"]
            cut=command(first,"retention-start",cp,"before-replacement",epoch)
            for n in voters:
                until(lambda:(command(n,"retention-status",wait=True) or {}).get("Local",{}).get("Published"),
                      "нет physical retirement")
            report("p112b_replacement_prerequisite",operation=cut)
            if archive:
                owners = [n for n in voters if n != order[0]]
                for n in owners:
                    publication = command(n,"archive-stage",n)["Publication"]
                assert publication["PublishedIndex"] > 0
                if active_retirement:
                    for cycle in (1,2):
                        if cycle == 2:
                            assert sql(first,"UPDATE accounts SET amount=42 WHERE id=1")=="UPDATE 1"
                            ready(*voters)
                            capture=until(lambda:command(first,"checkpoint-v2",first,wait=True),"нет второй границы")
                            cp=capture["Manifest"]["ID"]
                            assert command(second,"checkpoint-v2",second,cp)["AvailableIndex"]
                            assert command(third,"checkpoint-v2",third,cp)["AvailableIndex"]
                            for n in voters:
                                command(n,"retention-baseline",n,cp)
                            command(first,"retention-start",cp,"c6-second-cycle",epoch)
                            for n in owners:
                                publication=command(n,"archive-stage",n)["Publication"]
                        active = command(owners[0], "archive-retire", owners[0])
                        assert active["ActiveArchiveIndex"] and active["ActiveRegistrations"] == 0,active
                        for n in voters:
                            until(lambda: (command(n,"retention-status",wait=True) or {}).get("ActiveArchiveIndex")==active["ActiveArchiveIndex"],
                                  "active retirement отсутствует на участнике")
                        archived_index=active["ActiveArchiveIndex"]
                        archived_digest=active["ActiveArchiveDigest"]
                        report("replacement_after_active_retirement",cycle=cycle,index=archived_index,digest=archived_digest)
                    for n in voters:
                        until(lambda:command(n,"compact",n,wait=True),"нет compaction архивной проекции")
                    for n in voters:
                        stop(n)
                    for n in voters:
                        begin(n)
                    ready(*voters)
                    if os.environ.get("MMDB_TEST_ARCHIVED_SERVICE_REPLAY")=="1":
                        snapshot = command(first,"retention-status")
                        assert snapshot["Archive"]["Manifest"]["ServiceHistory"]
                        before_replay=command(first,"rows",first)
                        label='"command":"retention-baseline-'
                        def archived_baseline():
                            return any(label in line and '"msg":"archive_command_replayed"' in line
                                       for member in voters for line in (root/f"{member}.log").read_text().splitlines())
                        assert not archived_baseline()
                        duplicate=command(first,"retention-baseline",first,cp)
                        assert duplicate["checkpoint"]==cp and duplicate["position"]==2
                        until(archived_baseline,"нет exact replay служебной команды")
                        assert command(first,"rows",first)==before_replay
                        assert command(first,"retention-status")["CumulativeRegistrations"]==snapshot["CumulativeRegistrations"]
                        report("c7a_exact_service_replay",checkpoint=cp,position=duplicate["position"],
                               original_archive_index=snapshot["ActiveArchiveIndex"])
        for index, target in enumerate(order):
            voters = replace(voters, index, target)
            if retirement:
                def copies():
                    status=command(voters[0],"retention-status",wait=True)
                    if status:
                        for candidate in status["Candidates"]:
                            if candidate["Manifest"]["ID"]==cp:
                                return len(candidate["EligibleCopies"])==3
                    return False
                until(copies,"replacement не восстановил redundancy",45)
        observer = voters[0]
        rows = same_state(voters)
        previous = {key: command(observer, "transaction", key) for key in rows["bindings"]}
        previous.update(additional_outcomes)
        membership = command(observer, "replacement-status")
        if summary_runtime:
            first, second, third = voters
            capture = until(lambda: command(first, "checkpoint-v2", first, wait=True), "нет первого S1 v2 capture")
            checkpoint = capture["Manifest"]["ID"]
            proof = until(lambda: command(second, "checkpoint-v2", second, checkpoint, wait=True), "нет независимого S1 v2 capture")
            assert proof["CertifiedIndex"] and proof["AvailableIndex"]
            assert command(third,"checkpoint-v2",third,checkpoint)["Manifest"]==proof["Manifest"]
            for n in voters:
                baseline = command(n,"checkpoint-baseline-v2",n,checkpoint)
                assert baseline["position"]==rows["watermark"]
            boundary.write_text(checkpoint)
        for n in voters:
            until(lambda: command(n, "compact", n, wait=True), f"compaction недоступна на {n}")
        if active_retirement:
            for n in voters:
                stop(n)
                local_archive=root/f"s{n}"/str(n)/"outcome-archive"
                index_file=local_archive/"active"/(archived_digest+".index-v1")
                index_file.unlink()
                before=time.monotonic()
                begin(n)
                ready(*voters)
                assert index_file.exists()
                assert same_state(voters)==rows
                report("archive_index_rebuilt",member=n,elapsed_ms=(time.monotonic()-before)*1000,size=index_file.stat().st_size)
                stop(n)
                segment=local_archive/(archived_digest+".v1")
                segment.unlink()
                before=time.monotonic()
                begin(n)
                ready(*voters)
                assert segment.exists() and same_state(voters)==rows
                report("archive_material_reacquired",member=n,elapsed_ms=(time.monotonic()-before)*1000,size=segment.stat().st_size)
                if n >= 4 and os.environ.get("MMDB_TEST_PGDATA_ONLY_LOSS") == "1":
                    def generation():
                        information=command(n,"status")
                        return next(m["Recovery"]["Local"]["Generation"] for m in information["Members"] if m["Member"]["id"]==n)
                    old_generation=generation()
                    stop(n)
                    pgdata=root/f"s{n}"/str(n)/"data"
                    pgdata.rename(pgdata.with_name("pgdata-only-loss-fixture"))
                    started=time.monotonic()
                    begin(n)
                    ready(*voters)
                    assert generation()!=old_generation and same_state(voters)==rows
                    assert command(n,"retention-status")["ActiveArchiveIndex"]==archived_index
                    report("archive_pgdata_only_recovered",member=n,old_generation=old_generation,
                           generation=generation(),elapsed_ms=(time.monotonic()-started)*1000)

        for n in voters:
            stop(n)
        if summary_runtime:
            boundary.unlink()
            for n in voters:
                raft = root/f"s{n}"/str(n)/"raft"
                chain = json.loads((raft/"CURRENT").read_bytes()[32:])
                raw = base64.b64decode(json.loads((raft/chain[0]).read_bytes()[32:])["Base"]["Snapshot"]["data"])
                contents = json.loads(raw[32:])
                assert contents["Version"]==4 and not any(
                    json.loads(record["Command"]["Value"]).get("Material")
                    for record in contents["Records"] if record["Command"]["Type"]=="transaction-v1")
            ctl = summary_runtime
        for n in voters:
            begin(n)
        ready(*voters)
        assert same_state(voters) == rows
        for n in voters:
            assert command(n, "replacement-status") == membership
            outcomes(n, previous)
            assert sql(n, "SELECT amount FROM accounts WHERE id=1") == str(42+2*len(order))
        if active_retirement:
            for n in voters:
                lookup=json.loads(sql(n,f"SELECT mmdb_client.transaction_status('{k5_key}')"))
                assert lookup["global_id"]==k5_id and lookup["completion"]=="RELEASED",lookup
                assert sql(n,f"SELECT mmdb_client.register_transaction('{k5_key}','{k5_intent}')")==k5_id
                assert command(n,"retention-status")["ActiveArchiveIndex"]==archived_index
        assert sql(observer, "UPDATE accounts SET amount=amount+1 WHERE id=1") == "UPDATE 1"
        ready(*voters)
        report("restart_verified", state=membership, final=same_state(voters))
        if summary_runtime:
            leader = command(observer,"status")["Leader"]
            assert leader in voters and leader not in [1,2,3]
            report("p112a_post_replacement_snapshot", voters=voters, leader=leader, checkpoint=checkpoint,
                   retired=membership["Membership"]["Retired"], epoch=membership["Membership"]["Epoch"])
    finally:
        for n in list(processes):
            if processes[n].poll() is None:
                stop(n)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for field in ("ctl", "prefix", "certs", "root"):
        p.add_argument(field, type=lambda s: Path(s).resolve())
    p.add_argument("--scenario", choices=("a", "b", "c", "sequential"), default="c")
    p.add_argument("--interrupt", action="store_true")
    p.add_argument("--summary-runtime",type=lambda s:Path(s).resolve())
    p.add_argument("--retirement",action="store_true")
    p.add_argument("--archive",action="store_true")
    p.add_argument("--checkpoint-v3", action="store_true")
    a = p.parse_args()
    if a.archive and not a.retirement:
        p.error("--archive требует --retirement")
    if a.checkpoint_v3 and (not a.retirement or a.archive or a.summary_runtime):
        p.error("--checkpoint-v3 требует --retirement в сценарии без legacy archive fixture")
    order = [1, 2, 3] if a.scenario == "sequential" else ["abc".index(a.scenario) + 1]
    test(a.ctl, a.prefix, a.certs, a.root, order, a.interrupt, a.summary_runtime, a.retirement, a.archive, a.checkpoint_v3)
