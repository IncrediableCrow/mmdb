#!/usr/bin/env python3
"""Независимые runtime, S1 v2 и восстановление по сертифицированному suffix."""

import argparse
import base64
import hashlib
import json
import os
import secrets
import select
import signal
import socket
import statistics
import threading
import subprocess
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

from local_cluster import bytes_under, execute, report, require, rss
from independent_nodes import endpoints
from membership_replacement import until



class CheckpointTransferCut:
    """Прозрачный TCP relay обрывает одну длинную выдачу, сохраняя mTLS."""

    def __init__(self, port, donor_port):
        self.listener=socket.socket()
        self.listener.bind(("127.0.0.1",port))
        self.listener.listen()
        self.donor_port=donor_port
        self.armed=threading.Event()
        self.cut=threading.Event()
        threading.Thread(target=self.accept,daemon=True).start()

    def accept(self):
        while True:
            try:
                client,_=self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self.relay,args=(client,),daemon=True).start()

    def relay(self, client):
        with client:
            try:
                with socket.create_connection(("127.0.0.1",self.donor_port),timeout=5) as donor:
                    forwarded=0
                    while True:
                        readable,_,_=select.select((client,donor),(),(),10)
                        if not readable:
                            return
                        for entry in readable:
                            data=entry.recv(65536)
                            if not data:
                                return
                            if entry is donor:
                                boundary=32768
                                if self.armed.is_set() and not self.cut.is_set() and forwarded+len(data)>=boundary:
                                    client.sendall(data[:max(boundary-forwarded,0)])
                                    self.cut.set()
                                    return
                                client.sendall(data)
                                forwarded+=len(data)
                            else:
                                donor.sendall(data)
            except OSError:
                return

def test(ctl, prefix, certs, root, target, extra_rows, replace_owner, fault_outcomes, receiver_restart, paired_commits, fallback=False, fallback_cut="", fallback_controls=False, fallback_donor_stop=False, fallback_transfer_cut=False, fallback_baseline=False, material_fixture=False, retention_workload="", summary_runtime=None, retirement=False, archive=False, sustained=0, resume=0):
    root.mkdir(mode=0o700,exist_ok=bool(resume))
    cluster = "p111b-lab"
    count=4 if replace_owner else 3
    if resume:
        schemes=json.loads((root/"1.json").read_text())["members"]
        ports=[member["port"] for member in schemes]
    else:
        require(execute([certs, root, cluster,str(count)]))
        ports=endpoints(count*2+int(fallback_transfer_cut))
        schemes=[{"id":n,"port":ports[n-1],"peer":f"127.0.0.1:{ports[n+count-1]}"} for n in range(1,count+1)]
    nodes = (1, 2, 3)
    donors = [n for n in nodes if n != target]
    principal = secrets.token_hex(16)
    env = dict(os.environ, TMPDIR=str(root), MMDB_BOOTSTRAP_PASSWORD=base64.b32encode(secrets.token_bytes(20)).decode())
    summary_boundary = root/"snapshot-fixture-checkpoint"
    if summary_runtime:
        assert fault_outcomes and not fallback and not replace_owner and not extra_rows
        env["MMDB_SNAPSHOT_FIXTURE"] = str(summary_boundary)
    cut_file = root/"material-cut.json"
    if material_fixture:
        env["MMDB_RECOVERY_FIXTURE"] = str(cut_file)

    def cut_material(sequence, checkpoint="", unpinned=False):
        staged = cut_file.with_suffix(".new")
        staged.write_text(json.dumps(dict(Cluster=cluster, Member=target, Sequence=sequence, Checkpoint=checkpoint, Unpinned=unpinned)))
        staged.replace(cut_file)

    def refuse_sql():
        for stmt in ("SELECT amount FROM accounts WHERE id=1", "UPDATE accounts SET amount=999 WHERE id=1"):
            result = execute(client(target)+["-v","VERBOSITY=verbose","-c",stmt],
                             env=dict(env,PGPASSFILE=str(root/f"s{target}"/"client.pgpass")))
            assert result.returncode and "57P03" in result.stderr, result.stderr

    processes = {}
    relay=None
    if fallback_transfer_cut:
        assert fallback and not replace_owner and extra_rows>=1000
        relay=CheckpointTransferCut(ports[-1],ports[donors[0]+count-1])

    def command(n, action, *args, observe=False):
        result = execute([ctl, "cluster", action, root/f"{n}.json", *map(str,args)], env=env)
        if observe and result.returncode:
            return None
        return json.loads(require(result) or "null")

    def begin(n):
        with (root/f"{n}.log").open("a") as log:
            processes[n] = subprocess.Popen([ctl,"cluster","run",root/f"{n}.json"], env=env,stdout=log,stderr=log)

    def stop(n):
        command(n,"stop")
        assert processes.pop(n).wait(timeout=30)==0

    def ready(*ids):
        def checked():
            for n in ids:
                s=command(n,"status",observe=True)
                if not s or not s["Quorum"] or not any(m["Member"]["id"]==n and m["Eligible"] for m in s["Members"]):
                    return False
            return True
        until(checked,f"отсутствует READY {ids}",60)

    def client(n):
        return [prefix/"bin/psql","-XAt","-v","ON_ERROR_STOP=1","-h","127.0.0.1",
              "-p",str(ports[n-1]),"-d","probe","-U","mmdb_user"]
    def sql(n,*statements):
        psql=client(n)
        for stmt in statements:
            psql.extend(("-c",stmt))
        return require(execute(psql,env=dict(env,PGPASSFILE=str(root/f"s{n}"/"client.pgpass")))).splitlines()

    def local_query(n,statement):
        return require(execute([prefix/"bin/psql","-XAt","-v","ON_ERROR_STOP=1","-h",root/f"i{n}"/str(n),
                                "-p",str(ports[n-1]),"-d","probe","-U","mmdb_apply_worker","-c",statement],env=env)).strip()

    def terminal_abort(n, crash):
        with subprocess.Popen(client(n),env=dict(env,PGPASSFILE=str(root/f"s{n}"/"client.pgpass")),
                              stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as writer:
            writer.stdin.write("BEGIN;\nUPDATE accounts SET amount=0 WHERE id=1;\n")
            writer.stdin.flush()
            assert [writer.stdout.readline().strip(),writer.stdout.readline().strip()]==["BEGIN","UPDATE 1"]
            key=command(donors[0],"status")["Global"]["Active"]
            assert key
            if crash:
                require(execute([prefix/"bin/pg_ctl","-D",root/f"s{n}"/str(n)/"data","-m","immediate","-w","stop"],env=env))
            else:
                writer.stdin.write("ROLLBACK;\n")
            writer.stdin.close()
            if not crash:
                assert writer.stdout.readline().strip()=="ROLLBACK"
            writer.wait(timeout=10)
        answer=until(lambda:command(donors[0],"transaction",key,observe=True),"согласованный ABORT отсутствует",45)
        assert answer["Decision"]=="ABORT" and answer["Released"] and (not crash or answer["Reason"]=="REVOKED")
        if crash:
            command(n,"postgres-stop",n)
            command(n,"postgres-start",n)
        ready(*nodes)
        report("terminal_outcome", reason=answer["Reason"],id=key)
        return key,answer

    def consistent():
        states=[command(n,"rows",n) for n in nodes]
        assert all(s==states[0] for s in states), states
        return states[0]

    def memory():
        return {"runtime_rss_kib":[rss(processes[n].pid) for n in nodes],
                "postgres_rss_kib":[rss(int((root/f"s{n}"/str(n)/"data/postmaster.pid").read_text().splitlines()[0]))
                                    for n in nodes]}

    def cert_pair(first,second):
        ready(first,second)
        t=time.monotonic()
        proposal=until(lambda:command(first,"checkpoint-v2",first,observe=True),"первая аттестация не выполнена")
        length=(time.monotonic()-t)*1000
        assert not proposal["CertifiedIndex"] and not proposal["AvailableIndex"],proposal
        mismatch=execute([ctl,"cluster","checkpoint-v2",root/f"{second}.json",str(second),"0"*64],env=env)
        assert mismatch.returncode and "independent_digest_mismatch" in mismatch.stderr
        proof=until(lambda:command(second,"checkpoint-v2",second,proposal["Manifest"]["ID"],observe=True),"вторая аттестация не согласована")
        assert proof["Manifest"]==proposal["Manifest"] and proof["CertifiedIndex"]>0 and proof["AvailableIndex"]>proof["CertifiedIndex"],(proposal,proof)
        assert {origin["Member"] for origin in proof["Copies"] if origin["Member"]}=={first,second}
        report("certified",proof=proof,capture_persist_attest_ms=length,two_attestations_ms=(time.monotonic()-t)*1000)
        return proof

    def sustained_workload(prior, keys, intent, total):
        assert total >= 300
        first, second = donors
        original_pid = [processes[n].pid for n in nodes]
        latencies = []
        started = time.monotonic()
        crossings = set()
        for ordinal in range(resume or 1, total+1):
            if ordinal == resume:
                assert sql(first,"SELECT amount FROM accounts WHERE id=1")==[str(42+resume)]
                status=command(first,"retention-status")
                assert status["GlobalSequence"]==resume+3
                assert status["CumulativeRegistrations"]==resume+5
                report("c7a_resume_verified",confirmed_prior_commits=resume,status=status)
            else:
                n = nodes[(ordinal-1) % len(nodes)]
                ready(n)
                tick = time.monotonic()
                try:
                    assert sql(n,"BEGIN","UPDATE accounts SET amount=amount+1 WHERE id=1","COMMIT")==["BEGIN","UPDATE 1","COMMIT"]
                except Exception:
                    report("c7a_workload_interrupted",attempted=ordinal,committed=ordinal-1,unclassified=1)
                    raise
                latencies.append((time.monotonic()-tick)*1000)
            status = command(first,"retention-status")
            registered = status["CumulativeRegistrations"]
            for threshold in (256,257):
                if registered == threshold and threshold not in crossings:
                    crossings.add(threshold)
                    report("c7a_registration_crossing",committed=ordinal,status=status)
            if ordinal in (100,200,total):
                report("c7a_workload_progress",attempted=ordinal,committed=ordinal,abort=0,unknown=0,
                       rejected_admission=0, elapsed_s=time.monotonic()-started,
                       client_median_ms=statistics.median(latencies),status=status)
            if ordinal % 50 != 0 and ordinal != total:
                continue
            if ordinal == resume and status["Retirement"]["Through"]==status["GlobalSequence"]:
                cp=status["Retirement"]["Checkpoint"]
                cert=next(c["Manifest"] for c in status["Candidates"] if c["Manifest"]["ID"]==cp)
            else:
                cert = cert_pair(first,second)["Manifest"]
                cp = cert["ID"]
                assert command(target,"checkpoint-v2",target,cp)["Manifest"]==cert
                for member in nodes:
                    command(member,"retention-baseline",member,cp)
                command(first,"retention-start",cp,f"c7a-retire-{ordinal}",status["Epoch"])
            before = command(first,"retention-status")
            publication_start = time.monotonic()
            for member in donors:
                ready(*donors)
                publication = command(member,"archive-stage",member)["Publication"]
                report("c7a_archive_ack",member=member,committed=ordinal,publication=publication)
            publication_ms = (time.monotonic()-publication_start)*1000
            assert publication["PublishedIndex"]>0 and publication["Manifest"]["ServiceHistory"]
            retirement_start = time.monotonic()
            after = command(first,"archive-retire",first)
            retirement_ms = (time.monotonic()-retirement_start)*1000
            assert after["CumulativeRegistrations"]==before["CumulativeRegistrations"]
            assert after["ActiveRegistrations"]==0 and after["RemainingRegistrations"]==256
            assert after["ActiveHistoryBytes"]<before["ActiveHistoryBytes"]
            assert after["RetainedCommandRecords"]<before["RetainedCommandRecords"]
            for member in nodes:
                until(lambda:command(member,"compact",member,observe=True),"нет compaction C7a")
            member_dir = root/f"s{first}"/str(first)
            report("c7a_cycle",committed=ordinal,position=cert["Position"],before=before,after=after,
                   publication_ms=publication_ms,retirement_ms=retirement_ms,
                   archive_bytes=bytes_under(member_dir/"outcome-archive"),
                   index_bytes=bytes_under(member_dir/"outcome-archive"/"active"),
                   checkpoint_bytes=bytes_under(root/f"s{first}"/"checkpoints"),
                   raft_bytes=bytes_under(member_dir/"raft"),total_bytes=bytes_under(root/f"s{first}"),
                   applied_bytes=int(local_query(first,"SELECT pg_total_relation_size('mmdb_apply.applied')")),
                   runtime_peak_kib=[int(next(x.split()[1] for x in Path(f"/proc/{processes[m].pid}/status").read_text().splitlines() if x.startswith("VmHWM:"))) for m in nodes],
                   **memory())
        assert crossings=={256,257}
        assert original_pid==[processes[n].pid for n in nodes]
        assert consistent()["watermark"]>256
        total_seconds=time.monotonic()-started
        report("c7a_workload_complete",attempted=total,committed=total,abort=0,unknown=0,rejected_admission=0,
               measured_commits=len(latencies),elapsed_s=total_seconds,tps=len(latencies)/total_seconds,
               client_p95_ms=sorted(latencies)[int(len(latencies)*.95)-1])
        bindings = {n:local_query(n,"SELECT * FROM mmdb_apply.applied ORDER BY sequence") for n in nodes}
        final_state = command(first,"retention-status")
        for n in nodes:
            stop(n)
        restart_start = time.monotonic()
        for n in nodes:
            begin(n)
        ready(*nodes)
        for n in nodes:
            now = command(n,"retention-status")
            assert now["CumulativeRegistrations"]==final_state["CumulativeRegistrations"]
            assert now["ActiveRegistrations"]==0 and now["ActiveArchiveIndex"]==final_state["ActiveArchiveIndex"]
            assert local_query(n,"SELECT * FROM mmdb_apply.applied ORDER BY sequence")==bindings[n]
            assert all(command(n,"transaction",tx)==out for tx,out in prior.items())
            for key, global_id in keys.items():
                status = json.loads(sql(n,f"SELECT mmdb_client.transaction_status('{key}')")[0])
                assert status["global_id"]==global_id and status["completion"]=="RELEASED"
                assert sql(n,f"SELECT mmdb_client.register_transaction('{key}','{intent}')")==[global_id]
        assert sql(target,"UPDATE accounts SET amount=amount+1 WHERE id=1")==["UPDATE 1"]
        ready(*nodes)
        assert consistent()["watermark"]>256
        report("c7a_restart",restart_ms=(time.monotonic()-restart_start)*1000,post_restart_commit=True,
               preserved_applied_markers=True,retirement=final_state["ActiveArchiveIndex"],**memory())

    def qualify_retirement(prior, keys):
        stop(target)
        ready(*donors)
        assert sql(donors[0],"UPDATE accounts SET amount=43 WHERE id=1")==["UPDATE 1"]
        ready(*donors)
        checkpoint=cert_pair(*donors)["Manifest"]
        cp=checkpoint["ID"]
        boundary=checkpoint["Position"]
        markers=("SELECT sequence,global_id,local_generation,local_xid,origin_commit,binding "
                 f"FROM mmdb_apply.applied WHERE sequence<={boundary} ORDER BY sequence")
        original={n:local_query(n,markers) for n in donors}
        def retirement_rejected(epoch, reason):
            reply=execute([ctl,"cluster","retention-start",root/f"{donors[0]}.json",cp,
                           "negative-retirement",str(epoch)],env=env)
            assert reply.returncode and reason in reply.stderr, reply.stderr
        epoch=command(donors[0],"retention-status")["Epoch"]
        retirement_rejected(epoch+1,"устарел")
        retirement_rejected(epoch,"retention_baseline_missing")
        for n in donors:
            assert command(n,"retention-baseline",n,cp)["position"]==boundary
        assert sql(donors[1],"UPDATE accounts SET amount=44 WHERE id=1")==["UPDATE 1"]
        ready(*donors)

        def disk(n):
            raft=root/f"s{n}"/str(n)/"raft"
            chain=json.loads((raft/"CURRENT").read_bytes()[32:])
            active=(raft/chain[0]).read_bytes()[32:]
            data=json.loads(active)["Base"]["Snapshot"]["data"]
            raw=base64.b64decode(data) if data else b""
            snapshot=json.loads(raw[32:]) if raw else {"Version":0,"Records":[]}
            return raft, chain, raw, snapshot

        for n in donors:
            command(n,"compact",n)
        before={}
        prior_segments={}
        olds={}
        for n in donors:
            raft, chain, raw, snapshot=disk(n)
            before[n]={"snapshot":len(raw),"segments":len(chain),"raft_bytes":bytes_under(raft),
                       "state_bytes":bytes_under(root/f"s{n}")}
            prior_segments[n]={path:(raft/path).stat().st_size for path in chain}
            olds[n]=[(json.loads(x["Command"]["Value"])["Material"]) for x in snapshot["Records"]
                      if x["Command"]["Type"]=="transaction-v1" and x["Result"]["Transaction"]
                      and 0<x["Result"]["Transaction"]["Sequence"]<=boundary
                      and json.loads(x["Command"]["Value"]).get("Material")]
            assert len(olds[n])>=3
        start=time.monotonic()
        current=command(donors[0],"retention-status")
        assessment_ms=(time.monotonic()-start)*1000
        start=time.monotonic()
        operation=command(donors[0],"retention-start",cp,"retire-for-recovery",current["Epoch"])
        agreed_ms=(time.monotonic()-start)*1000
        assert operation["Through"]==boundary and operation["MWSBytes"]>0
        assert command(donors[0],"retention-start",cp,"retire-for-recovery",current["Epoch"])==operation
        begin_write=time.monotonic()
        assert sql(donors[0],"UPDATE accounts SET amount=44 WHERE id=1")==["UPDATE 1"]
        report("p112b_healthy_pair_write",elapsed_ms=(time.monotonic()-begin_write)*1000)
        ready(*donors)
        for n in donors:
            def published():
                status=command(n,"retention-status",observe=True)
                return status if status and status["Local"]["Published"] else None
            status=until(published,"нет локальной reclamation",60)
            raft,chain,raw,x=disk(n)
            assert x["Version"]==4
            assert len([r for r in x["Records"] if r.get("Summary")])==len(olds[n])
            assert all(old.encode() not in raw for old in olds[n])
            assert all(old.encode() not in (raft/f).read_bytes() for f in chain for old in olds[n])
            removed=sum(size for path,size in prior_segments[n].items() if not (raft/path).exists())
            assert removed>0
            report("p112b_reclaimed",member=n,index=status["Local"]["SnapshotIndex"],before=before[n],
                   snapshot_bytes=len(raw),retained_mws=status["RetainedMWSBytes"],obsolete_segment_bytes=removed,
                   raft_bytes=bytes_under(raft),state_bytes=bytes_under(root/f"s{n}"),operation=operation,runtime_rss_kib=rss(processes[n].pid))
        report("p112b_agreed",assessment_ms=assessment_ms,retirement_ms=agreed_ms,operation=operation)

        publication=None
        if archive:
            initial=command(donors[0],"retention-status")
            one=command(donors[0],"archive-stage",donors[0])
            assert not one["Publication"]["PublishedIndex"]
            if os.environ.get("MMDB_TEST_AGREED_RETIREMENT") == "1":
                premature=execute([ctl,"cluster","archive-retire",root/f"{donors[0]}.json",str(donors[0])],env=env)
                assert premature.returncode and "archive ещё не опубликован" in premature.stderr
                assert command(donors[0],"retention-status")["RemainingRegistrations"]==initial["RemainingRegistrations"]
            two=command(donors[1],"archive-stage",donors[1])
            publication=two["Publication"]
            assert one["Manifest"]==two["Manifest"] and publication["PublishedIndex"]>operation["Index"]
            manifest=two["Manifest"]
            for n in donors:
                path=root/f"s{n}"/str(n)/"outcome-archive"/(manifest["Digest"]+".v1")
                raw=path.read_bytes()
                assert len(raw)==manifest["Size"] and hashlib.sha256(raw).hexdigest()==manifest["Digest"]
            assert command(donors[0],"retention-status")["RemainingRegistrations"]==initial["RemainingRegistrations"]
            report("p112c_archive_published",manifest=manifest,publication=publication,
                   remaining_registrations=initial["RemainingRegistrations"])
            for n in donors:
                _,_,before_snapshot,_=disk(n)
                compacted=command(n,"compact",n)
                _,_,after_snapshot,snapshot=disk(n)
                assert snapshot["Version"]==5
                assert compacted["index"]>=publication["PublishedIndex"]
                assert manifest["Digest"].encode() in after_snapshot
                report("p112c_archive_compacted",member=n,index=compacted["index"],
                       before_snapshot_bytes=len(before_snapshot),snapshot_bytes=len(after_snapshot))
        for n in donors:
            stop(n)
            raft,chain,_,_=disk(n)
            assert set(p.name for p in raft.glob("segment-*"))==set(chain)
        for n in donors:
            begin(n)
        ready(*donors)
        for n in donors:
            assert local_query(n,markers)==original[n]
            assert sql(n,"SELECT amount FROM accounts WHERE id=1")==["44"]

        if publication:
            for n in donors:
                assert command(n,"retention-status")["Archive"]==publication
            assert all(command(donors[0],"transaction",tx)==out for tx,out in prior.items())
            report("p112c_archive_restarted",publication=publication,authoritative_source="RSM")
        transfer_gate=os.environ.get("MMDB_TEST_ARCHIVE_TRANSFER_GATE") if archive else None
        overlap=[]
        if transfer_gate:
            Path(transfer_gate).touch()
        start=time.monotonic()
        begin(target)
        if transfer_gate:
            try:
                def waiting_donor():
                    for n in donors:
                        if '"msg":"archive_transfer_fixture_wait"' in (root/f"{n}.log").read_text():
                            return n
                    return None
                sender=until(waiting_donor,"не началась управляемая передача архива")
                client_start=time.time_ns()
                assert sql(donors[0],"SELECT amount FROM accounts WHERE id=1")==["44"]
                for n in donors:
                    ready(*donors)
                    assert sql(n,"UPDATE accounts SET amount=44 WHERE id=1")==["UPDATE 1"]
                    end=time.time_ns()
                    tx=local_query(n,"SELECT global_id FROM mmdb_apply.applied ORDER BY sequence DESC LIMIT 1")
                    out=command(n,"transaction",tx)
                    assert out["Decision"]=="COMMIT" and out["Released"] and out["ReceiptCount"]>=2
                    overlap.append(dict(end_ns=end,outcome=out))
                report("archive_transfer_sql_overlap",sender=sender,client_start_ns=client_start,
                       release_verified_ns=time.time_ns(),transactions=overlap)
            finally:
                Path(transfer_gate).unlink(missing_ok=True)
        ready(*nodes)
        def completed():
            s=command(target,"status",observe=True)
            return s and s["Members"][target-1]["Fallback"]["Completed"]
        fallback=until(completed,"нет завершённого automatic fallback",45)
        assert fallback["Manifest"]["ID"]==cp
        assert fallback["Pin"]["Receiver"]["Generation"] != fallback["Generation"]
        assert sql(target,"SELECT amount FROM accounts WHERE id=1")==["44"]
        assert sql(target,"UPDATE accounts SET amount=45 WHERE id=1")==["UPDATE 1"]
        ready(*nodes)
        state=consistent()
        assert state["watermark"]==boundary+3+len(overlap)
        for n in nodes:
            assert all(command(n,"transaction",tx)==out for tx,out in prior.items())
        for key,global_id in keys.items():
            status=json.loads(sql(target,f"SELECT mmdb_client.transaction_status('{key}')")[0])
            assert status["global_id"]==global_id and status["completion"]=="RELEASED"
            def conflict():
                return execute(client(target)+["-v","VERBOSITY=verbose","-c",
                               f"SELECT mmdb_client.register_transaction('{key}','"+("b"*64)+"')"],
                               env=dict(env,PGPASSFILE=str(root/f"s{target}"/"client.pgpass")))
            rejected=conflict()
            assert rejected.returncode and "23505" in rejected.stderr, rejected.stderr
        latest=command(donors[0],"transaction",state["bindings"][-1])
        assert latest["Decision"]=="COMMIT" and latest["Released"] and latest["ReceiptCount"]>=2
        assert command(target,"retention-status")["Local"]["Published"]
        report("p112b_fallback",member=target,checkpoint=cp,operation=operation,
               elapsed_ms=(time.monotonic()-start)*1000,watermark=state["watermark"],generation=fallback["Generation"])
        if publication:
            manifest=publication["Manifest"]
            path=root/f"s{target}"/str(target)/"outcome-archive"/(manifest["Digest"]+".v1")
            assert hashlib.sha256(path.read_bytes()).hexdigest()==manifest["Digest"]
            assert disk(target)[3]["Version"]==5
            proc_status = Path(f"/proc/{processes[target].pid}/status")
            peak_rss = None
            if proc_status.exists():
                for line in proc_status.read_text().splitlines():
                    if line.startswith("VmHWM:"):
                        peak_rss = int(line.split()[1])
                        break
            history = command(target,"retention-status")
            report("archive_snapshot_runtime",receiver=target,peak_rss_kib=peak_rss,
                   snapshot_bytes=len(disk(target)[2]),active_registrations=history["ActiveRegistrations"],
                   remaining_slots=history["RemainingRegistrations"])

            original_receiver_markers = local_query(target, markers)
            for damage in ("intact", "missing", "corrupt"):
                stop(target)
                if damage == "missing":
                    path.unlink()
                    for n in donors:
                        stop(n)
                if damage == "corrupt":
                    path.write_bytes(b"corrupt archive fixture")
                begin(target)
                if damage == "missing":
                    until(lambda: "archive.snapshot.acquire" in (root/f"{target}.log").read_text(),
                          "не подтверждена недоступность archive dependency")
                    status=command(target,"status",observe=True)
                    assert not path.exists()
                    assert not status or not any(m["Eligible"] for m in status["Members"])
                    for n in donors:
                        begin(n)
                ready(*nodes)
                assert local_query(target, markers) == original_receiver_markers
                assert hashlib.sha256(path.read_bytes()).hexdigest()==manifest["Digest"]
                assert sql(target,"SELECT amount FROM accounts WHERE id=1")==["45"]
                report("archive_snapshot_restart",receiver=target,dependency=damage)
            assert all(command(target,"transaction",tx)==out for tx,out in prior.items())
            for key, global_id in keys.items():
                status = json.loads(sql(target, f"SELECT mmdb_client.transaction_status('{key}')")[0])
                assert status["global_id"] == global_id and status["completion"] == "RELEASED", status
            report("p112c_k5_lookup_with_local_archive", receiver=target, outcomes=len(keys),
                   active_registrations=command(target,"retention-status")["ActiveRegistrations"])
            projected = os.environ.get("MMDB_ARCHIVE_PROJECTION_MEMBER") == str(target)
            report("p112c_archive_transferred",receiver=target,automatic=True,manifest=manifest,
                   authoritative_source="archive projection" if projected else "RSM")
        if archive and os.environ.get("MMDB_ARCHIVE_PROJECTION_MEMBER") == str(target):
            assert command(target, "retention-status")["ActiveRegistrations"] < command(donors[0], "retention-status")["ActiveRegistrations"]
            before_duplicate = command(target,"retention-status")["ActiveRegistrations"]
            before_rows = consistent()
            for k, global_id in keys.items():
                assert sql(target,f"SELECT mmdb_client.register_transaction('{k}','{intent}')")==[global_id]
            assert command(target,"retention-status")["ActiveRegistrations"] == before_duplicate
            assert consistent() == before_rows
            duplicates = [json.loads(line) for line in (root/f"{target}.log").read_text().splitlines()
                          if line.startswith("{") and '"msg":"archive_command_replayed"' in line]
            assert len({event["command"] for event in duplicates}) >= len(keys)
            assert all(event["applied"] > event["original_index"] for event in duplicates)
            report("archive_exact_raft_replay",receiver=target,duplicates=duplicates)
            assert sql(target,"UPDATE accounts SET amount=46 WHERE id=1")==["UPDATE 1"]
            ready(*nodes)
            outcome=command(target,"transaction",consistent()["bindings"][-1])
            assert outcome["Released"] and outcome["ReceiptCount"]>=2
            report("archive_projection_strict_release",receiver=target,outcome=outcome)
            return
        if archive and os.environ.get("MMDB_TEST_AGREED_RETIREMENT") == "1":
            def retire_active(expected, participants=nodes):
                before = command(donors[0],"retention-status")
                outcome = command(donors[0],"archive-retire",donors[0])
                assert outcome["ActiveArchiveIndex"] > before["ActiveArchiveIndex"]
                assert before["ActiveRegistrations"] - outcome["ActiveRegistrations"] == expected
                assert outcome["RemainingRegistrations"] - before["RemainingRegistrations"] == expected
                assert before["CumulativeRegistrations"] == outcome["CumulativeRegistrations"]
                assert before["ActiveHistoryBytes"] > outcome["ActiveHistoryBytes"]
                report("agreed_active_retirement",before=before,after=outcome)
                for n in participants:
                    until(lambda: (command(n,"retention-status",observe=True) or {}).get("ActiveArchiveIndex")==outcome["ActiveArchiveIndex"],
                          "retirement не применён участником")
                    actual=command(n,"retention-status")
                    assert actual["ActiveRegistrations"]==outcome["ActiveRegistrations"]
                    assert actual["RetainedCommandRecords"]==outcome["RetainedCommandRecords"]
                duplicate=command(donors[0],"archive-retire",donors[0])
                assert duplicate["ActiveArchiveIndex"]==outcome["ActiveArchiveIndex"]
                assert duplicate["RemainingRegistrations"]==outcome["RemainingRegistrations"]
                return outcome
            def current_memory(n):
                metrics = {}
                p = Path(f"/proc/{processes[n].pid}/status")
                if p.exists():
                    for line in p.read_text().splitlines():
                        if line.startswith(("VmRSS:", "VmHWM:")):
                            metrics[line.split(":")[0]] = int(line.split()[1])
                return metrics
            def verify_after_restart(outcome, amount):
                nodes_markers={n:local_query(n,markers) for n in nodes}
                for n in nodes:
                    until(lambda:command(n,"compact",n,observe=True),"нет compaction после active retirement")
                    raft, chain, image, detail = disk(n)
                    assert detail["Version"]==5
                    archive_path=root/f"s{n}"/str(n)/"outcome-archive"
                    digest=outcome["ActiveArchiveDigest"]
                    active_index=archive_path/"active"/(digest+".index-v1")
                    report("agreed_active_retirement_storage",member=n,index=outcome["ActiveArchiveIndex"],
                           snapshot=len(image),segments=sum((raft/name).stat().st_size for name in chain),
                           archive=(archive_path/(digest+".v1")).stat().st_size,
                           bbolt=active_index.stat().st_size,memory=current_memory(n))
                for n in nodes:
                    stop(n)
                for entry in (root/f"s{target}"/str(target)/"outcome-archive"/"active").glob("*.index-v1"):
                    entry.unlink()
                restarted_at=time.monotonic()
                for n in nodes:
                    begin(n)
                ready(*nodes)
                for n in nodes:
                    assert local_query(n,markers)==nodes_markers[n]
                    assert sql(n,"SELECT amount FROM accounts WHERE id=1")==[str(amount)]
                    actual=command(n,"retention-status")
                    assert actual["ActiveRegistrations"]==outcome["ActiveRegistrations"]
                    assert actual["ActiveArchiveIndex"]==outcome["ActiveArchiveIndex"]
                    assert all(command(n,"transaction",tx)==out for tx,out in prior.items())
                for k, global_id in keys.items():
                    assert sql(target,f"SELECT mmdb_client.register_transaction('{k}','{intent}')")==[global_id]
                report("agreed_active_retirement_restarted",index=outcome["ActiveArchiveIndex"],receiver=target,elapsed_ms=(time.monotonic()-restarted_at)*1000)
            first=retire_active(publication["Manifest"]["Transactions"])
            assert int(disk(target)[3]["Index"]) < first["ActiveArchiveIndex"]
            stop(target)
            begin(target)
            ready(*nodes)
            assert command(target,"retention-status")["ActiveArchiveIndex"]==first["ActiveArchiveIndex"]
            assert command(target,"retention-status")["ActiveRegistrations"]==first["ActiveRegistrations"]
            report("active_retirement_wal_replay",receiver=target,index=first["ActiveArchiveIndex"])
            verify_after_restart(first,45)
            assert sql(target,"UPDATE accounts SET amount=46 WHERE id=1")==["UPDATE 1"]
            ready(*nodes)
            assert command(target,"retention-status")["ActiveRegistrations"]==first["ActiveRegistrations"]+1
            next_cp=cert_pair(*donors)["Manifest"]
            next_id=next_cp["ID"]
            assert command(target,"checkpoint-v2",target,next_id)["Manifest"]==next_cp
            for n in nodes:
                command(n,"retention-baseline",n,next_id)
            replay_gate=os.environ.get("MMDB_TEST_ARCHIVE_REPLAY_GATE")
            if replay_gate:
                stop(target)
                assert disk(target)[3]["Archive"]["Manifest"]["Digest"]==first["ActiveArchiveDigest"]
            epoch=command(donors[0],"retention-status")["Epoch"]
            command(donors[0],"retention-start",next_id,"c5-cycle-2",epoch)
            for n in donors:
                next_publication=command(n,"archive-stage",n)["Publication"]
            assert next_publication["PublishedIndex"]>publication["PublishedIndex"]
            second=retire_active(next_publication["Manifest"]["Transactions"]-publication["Manifest"]["Transactions"],
                                 donors if replay_gate else nodes)
            if replay_gate:
                for n in donors:
                    until(lambda:command(n,"compact",n,observe=True),"нет snapshot Archive-2")
                    assert disk(n)[3]["Archive"]["Manifest"]["Digest"]==second["ActiveArchiveDigest"]
                locations=[root/f"s{n}"/str(n)/"outcome-archive"/(first["ActiveArchiveDigest"]+".v1") for n in nodes]
                hidden=[p.with_suffix(".fixture") for p in locations]
                for src,dst in zip(locations,hidden):
                    src.rename(dst)
                Path(replay_gate).touch()
                deny_derive=Path(replay_gate+".deny-derive")
                deny_derive.touch()
                old_position=disk(target)[3]["Index"]
                log_path=root/f"{target}.log"
                previous_log_bytes=log_path.stat().st_size
                try:
                    begin(target)
                    until(lambda:"archive.snapshot.acquire" in log_path.read_text()[previous_log_bytes:],
                          "не подтверждён fail-closed при недоступности всех путей")
                    denied=command(target,"status",observe=True)
                    assert not denied or not any(m["Eligible"] for m in denied["Members"])
                    assert not locations[-1].exists() and disk(target)[3]["Index"]==old_position
                    report("c6_all_archive_sources_unavailable",receiver=target,snapshot=old_position)
                    deny_derive.unlink()
                    ready(*nodes)
                    assert command(target,"retention-status")["ActiveArchiveIndex"]==second["ActiveArchiveIndex"]
                    assert hashlib.sha256(locations[-1].read_bytes()).hexdigest()==first["ActiveArchiveDigest"]
                    staged=[json.loads(line) for line in (root/f"{target}.log").read_text().splitlines()
                            if line.startswith("{") and '"msg":"archive_dependency_staged"' in line and first["ActiveArchiveDigest"] in line]
                    assert staged[-1]["route"]=="/v1/outcome-archive-derive",staged[-1]
                    report("c6_superseding_equivalent",receiver=target,archive1=first["ActiveArchiveDigest"],
                           archive2=second["ActiveArchiveDigest"],transfer=staged[-1])
                finally:
                    deny_derive.unlink(missing_ok=True)
                    Path(replay_gate).unlink(missing_ok=True)
                    for src,dst in zip(hidden,locations):
                        src.replace(dst)
            verify_after_restart(second,46)
            assert sql(target,"UPDATE accounts SET amount=47 WHERE id=1")==["UPDATE 1"]
            ready(*nodes)
            report("agreed_active_retirement_sql",outcome=command(target,"transaction",consistent()["bindings"][-1]))
            cuts=os.environ.get("MMDB_TEST_ARCHIVE_PROCESS_CUTS")
            if cuts:
                cut_dir=Path(cuts)
                cut_dir.mkdir()
                third_cp=cert_pair(*donors)["Manifest"]
                third_id=third_cp["ID"]
                assert command(target,"checkpoint-v2",target,third_id)["AvailableIndex"]
                for n in nodes:
                    command(n,"retention-baseline",n,third_id)
                command(donors[0],"retention-start",third_id,"c6-crash-cycle",epoch)
                baseline=command(target,"retention-status")

                def cut_process(member, phase, action):
                    proof=command(member,"status")
                    old_leader=proof["Leader"]
                    old_snapshot=disk(member)[3]["Index"]
                    (cut_dir/str(member)).write_text(phase)
                    result=execute([ctl,"cluster",action,root/f"{member}.json",str(member)],env=env)
                    assert result.returncode
                    child=processes.pop(member)
                    assert child.wait(timeout=10)==-9
                    log=[json.loads(line) for line in (root/f"{member}.log").read_text().splitlines()
                         if line.startswith("{") and '"msg":"archive_process_cut"' in line]
                    boundary=log[-1]
                    assert boundary["boundary"]==phase
                    assert not (cut_dir/str(member)).exists()
                    after_snapshot=disk(member)[3]["Index"]
                    if phase in ("archive.before-index","archive.index-durable"):
                        assert boundary["committed"]>boundary["applied"]
                    if phase=="storage.segment.synced":
                        assert after_snapshot==old_snapshot
                    if phase in ("storage.manifest.published","storage.before-cleanup","storage.cleanup.removed"):
                        assert after_snapshot>old_snapshot
                    other=[x for x in nodes if x!=member]
                    ready(*other)
                    new_leader=command(other[0],"status")["Leader"]
                    if old_leader==member:
                        assert old_leader!=new_leader
                    agreed=command(other[0],"retention-status")
                    begin(member)
                    ready(*nodes)
                    recovered=command(member,"retention-status")
                    assert recovered["ActiveRegistrations"]==agreed["ActiveRegistrations"]
                    assert recovered["ActiveArchiveIndex"]==agreed["ActiveArchiveIndex"]
                    assert sql(member,"SELECT amount FROM accounts WHERE id=1")==["47"]
                    assert all(command(member,"transaction",tx)==out for tx,out in prior.items())
                    report("c6_process_cut",boundary=boundary,snapshot_before=old_snapshot,
                           snapshot_after=after_snapshot,old_leader=old_leader,new_leader=new_leader,
                           agreed=agreed,recovered=recovered)
                    return recovered

                owner=command(target,"status")["Leader"]
                other_owner=next(n for n in nodes if n!=owner)
                for member,phase in ((owner,"archive.copy-before-sync"),(owner,"archive.copy-durable"),(owner,"archive.ack-applied"),
                                     (other_owner,"archive.copy-durable"),(other_owner,"archive.ack-applied")):
                    evidence=cut_process(member,phase,"archive-stage")
                    assert evidence["ActiveRegistrations"]==baseline["ActiveRegistrations"]
                    if member==owner or phase=="archive.copy-durable":
                        assert not evidence["Archive"]["PublishedIndex"] or evidence["Archive"]["Manifest"]["Checkpoint"]!=third_id
                assert evidence["Archive"]["Manifest"]["Checkpoint"]==third_id
                assert evidence["Archive"]["PublishedIndex"]>0
                leader=command(target,"status")["Leader"]
                retired=cut_process(leader,os.environ.get("MMDB_TEST_ARCHIVE_RETIRE_CUT","archive.before-index"),"archive-retire")
                assert retired["ActiveRegistrations"]==baseline["ActiveRegistrations"]-1
                assert retired["RemainingRegistrations"]==baseline["RemainingRegistrations"]+1
                for phase in ("segment.synced","manifest.published","before-cleanup","cleanup.removed"):
                    retired_again=cut_process(target,"storage."+phase,"compact")
                    assert retired_again["ActiveArchiveIndex"]==retired["ActiveArchiveIndex"]
                    assert retired_again["RemainingRegistrations"]==retired["RemainingRegistrations"]
                assert sql(target,"UPDATE accounts SET amount=48 WHERE id=1")==["UPDATE 1"]
                ready(*nodes)
                final=command(target,"transaction",consistent()["bindings"][-1])
                assert final["Released"] and final["ReceiptCount"]>=2
                report("c6_crash_final_sql",result=final)
            index_gates=os.environ.get("MMDB_TEST_ARCHIVE_INDEX_GATES")
            if index_gates:
                gate=Path(index_gates)/str(target)
                gate.parent.mkdir()
                stop(target)
                index_dir=root/f"s{target}"/str(target)/"outcome-archive"/"active"
                for index_file in index_dir.glob("*.index-v1"):
                    index_file.unlink()
                gate.touch()
                begin(target)
                try:
                    until(lambda:'"msg":"archive_index_fixture_start"' in (root/f"{target}.log").read_text(),
                          "rebuild не начался")
                    ready(*donors)
                    leaders=os.environ.get("MMDB_TEST_ARCHIVE_LEADER_GATES")
                    if leaders:
                        original=command(donors[0],"status")["Leader"]
                        successor=next(n for n in donors if n!=original)
                        Path(leaders).mkdir(exist_ok=True)
                        (Path(leaders)/str(original)).write_text(str(successor))
                        until(lambda:(command(donors[0],"status",observe=True) or {}).get("Leader")==successor,
                              "leader не изменился во время index rebuild")
                        ready(*donors)
                        assert gate.exists()
                        report("c6_leader_during_index_rebuild",old=original,new=successor,receiver=target)
                    started=time.time_ns()
                    assert sql(donors[0],"SELECT amount FROM accounts WHERE id=1")==[str(48 if cuts else 47)]
                    writes=[]
                    for n in donors:
                        ready(*donors)
                        assert sql(n,"UPDATE accounts SET amount=amount+1 WHERE id=1")==["UPDATE 1"]
                        finished=time.time_ns()
                        tx=local_query(n,"SELECT global_id FROM mmdb_apply.applied ORDER BY sequence DESC LIMIT 1")
                        out=command(n,"transaction",tx)
                        assert out["Decision"]=="COMMIT" and out["Released"] and out["ReceiptCount"]>=2
                        writes.append(dict(client_finished_ns=finished,outcome=out))
                    assert writes[1]["outcome"]["Grant"]["Index"]>writes[0]["outcome"]["DecisionIndex"]
                    report("c6_index_recovery_overlap",client_start_ns=started,release_verified_ns=time.time_ns(),transactions=writes)
                finally:
                    gate.unlink(missing_ok=True)
                ready(*nodes)
                assert index_dir.exists() and list(index_dir.glob("*.index-v1"))
                assert sql(target,"SELECT amount FROM accounts WHERE id=1")==[str(50 if cuts else 49)]
                expected_retirement=retired if cuts else second
                assert command(target,"retention-status")["ActiveArchiveIndex"]==expected_retirement["ActiveArchiveIndex"]
                if leaders:
                    assert all(command(target,"transaction",tx)==out for tx,out in prior.items())
                    before_replay=consistent()
                    for k, global_id in keys.items():
                        status=json.loads(sql(target,f"SELECT mmdb_client.transaction_status('{k}')")[0])
                        assert status["global_id"]==global_id
                        assert sql(target,f"SELECT mmdb_client.register_transaction('{k}','{intent}')")==[global_id]
                    assert consistent()==before_replay
                    records=(root/f"{target}.log").read_text()
                    replays=[json.loads(line) for line in records[:records.rfind("\n")].splitlines()
                             if '"msg":"archive_command_replayed"' in line and line.startswith("{")]
                    assert len({event["command"] for event in replays})>=len(keys)
                    assert all(event["applied"]>event["original_index"] for event in replays)
                    report("c6_index_recovery_archive_consumers",outcomes=len(prior),keys=len(keys),
                           exact_replays=len(replays))
            return
        if target==3:
            latest_cp=cert_pair(*donors)["Manifest"]
            newer=latest_cp["ID"]
            assert latest_cp["Position"]>boundary
            assert command(target,"checkpoint-v2",target,newer)["Manifest"]==latest_cp
            for n in nodes:
                command(n,"retention-baseline",n,newer)
            epoch=command(donors[0],"retention-status")["Epoch"]
            if archive:
                stop(target)
                assert disk(target)[3]["Archive"]["Manifest"]["Digest"] == manifest["Digest"]
            later=command(donors[0],"retention-start",newer,"retire-newer",epoch)
            assert later["Through"]==latest_cp["Position"]
            if archive:
                for n in donors:
                    publication2 = command(n,"archive-stage",n)["Publication"]
                assert publication2["PublishedIndex"] > publication["PublishedIndex"]
                assert publication2["Manifest"]["Digest"] != manifest["Digest"]
                for n in donors:
                    until(lambda:command(n,"compact",n,observe=True),"нет compaction с Archive-2")
                unavailable = [root/f"s{n}"/str(n)/"outcome-archive"/path.name for n in donors]
                hidden = [p.with_suffix(".fixture-hidden") for p in unavailable]
                for src,dst in zip(unavailable,hidden):
                    src.rename(dst)
                path.unlink()
                try:
                    begin(target)
                    ready(*nodes)
                    assert hashlib.sha256(path.read_bytes()).hexdigest()==manifest["Digest"]
                    staged = [json.loads(line) for line in (root/f"{target}.log").read_text().splitlines()
                              if line.startswith("{") and '"msg":"archive_dependency_staged"' in line and manifest["Digest"] in line]
                    assert staged[-1]["route"] == "/v1/outcome-archive-reconstruct"
                    report("historical_archive_reacquired",archive1=manifest["Digest"],
                           archive2=publication2["Manifest"]["Digest"],donor=staged[-1]["donor"])
                finally:
                    for src,dst in zip(hidden,unavailable):
                        src.rename(dst)
            command(donors[0],"retention-prune",cp,"retire-old-checkpoint",epoch)
            def pruned():
                for n in nodes:
                    p=root/f"s{n}"/"checkpoints"
                    if (p/(cp+".s2")).exists() or not (p/(newer+".s2")).exists():
                        return False
                return True
            until(pruned,"checkpoint не освобождён",45)
            for n in nodes:
                stop(n)
            for n in nodes:
                begin(n)
            ready(*nodes)
            assert consistent()==state
            report("p112b_old_checkpoint_reclaimed",old_checkpoint=cp,new_checkpoint=newer,operation=later)
            # Участник с новым baseline при отставании получает retained tail.
            ist_node=donors[0]
            other=donors[1]
            current=command(ist_node,"status")["Members"][ist_node-1]["Recovery"]["Local"]["Generation"]
            stop(ist_node)
            ready(other,target)
            assert sql(other,"UPDATE accounts SET amount=46 WHERE id=1")==["UPDATE 1"]
            ready(other,target)
            begin(ist_node)
            ready(*nodes)
            s=command(ist_node,"status")["Members"][ist_node-1]
            assert s["Recovery"]["Local"]["Generation"]==current and s["Fallback"]["Completed"] is None
            assert sql(ist_node,"SELECT amount FROM accounts WHERE id=1")==["46"]
            report("p112b_retained_ist",member=ist_node,generation=current,watermark=s["Recovery"]["LocalWatermark"])
            # Вторая проверка сохраняет Raft storage и изолирует только PGDATA.
            stop(ist_node)
            data=root/f"s{ist_node}"/str(ist_node)/"data"
            data.rename(data.with_name("lost-data"))
            begin(ist_node)
            ready(*nodes)
            restored=command(ist_node,"status")["Members"][ist_node-1]["Recovery"]
            assert restored["Local"]["Generation"]!=current
            assert sql(ist_node,"SELECT amount FROM accounts WHERE id=1")==["46"]
            report("p112b_lost_pgdata",member=ist_node,generation=restored["Local"]["Generation"],
                   watermark=restored["LocalWatermark"],checkpoint=newer)


    def qualify_summary_baseline(cp, prior, key, k5_outcome):
        nonlocal ctl
        position = cp["Position"]
        checkpoint = cp["ID"]
        assert command(target, "checkpoint-v2", target, checkpoint)["Manifest"] == cp
        marker_sql = ("SELECT sequence,global_id,local_generation,local_xid,origin_commit,"
                      "fingerprint,binding FROM mmdb_apply.applied "
                      f"WHERE sequence <= {position} ORDER BY sequence")
        original = {n: local_query(n, marker_sql) for n in nodes}
        generation = {n: command(n,"status")["Members"][n-1]["Recovery"]["Local"]["Generation"] for n in nodes}
        original_system = {n: local_query(n,"SELECT system_identifier FROM pg_control_system()") for n in nodes}
        for n in nodes:
            adopted = command(n, "checkpoint-baseline-v2", n, checkpoint)
            assert adopted == {"checkpoint":checkpoint, "position":position}, adopted
        ready(*nodes)

        def snapshot(n):
            raft = root/f"s{n}"/str(n)/"raft"
            chain = json.loads((raft/"CURRENT").read_bytes()[32:])
            active = (raft/chain[0]).read_bytes()
            assert hashlib.sha256(active[32:]).digest()==active[:32]
            raw = base64.b64decode(json.loads(active[32:])["Base"]["Snapshot"]["data"])
            assert hashlib.sha256(raw[32:]).digest()==raw[:32]
            data = json.loads(raw[32:])
            commands = [(r, json.loads(r["Command"]["Value"])) for r in data["Records"] if r["Command"]["Type"]=="transaction-v1"]
            return data["Version"], len(raw), commands, data["Index"]

        # Сохраняем один обязательный COMMIT после baseline на диске вместе с summaries.
        assert sql(donors[0],"UPDATE accounts SET amount=43 WHERE id=1")==["UPDATE 1"]
        ready(*nodes)
        for n in nodes:
            command(n,"compact",n)
        before = {n:snapshot(n) for n in nodes}
        assert all(v[0]==3 for v in before.values())
        accounting = command(donors[0],"status")["Global"]
        summary_boundary.write_text(checkpoint)
        try:
            for n in nodes:
                command(n,"compact",n)
        finally:
            summary_boundary.unlink()
        for n in nodes:
            version, size, records, _ = snapshot(n)
            summaries = [(r,q) for r,q in records if r.get("Summary")]
            material = sum(len(base64.b64decode(q["Material"])) for _,q in records if q.get("Material"))
            assert version==4 and len(summaries)==2 and material>0
            assert all(not q["Material"] and r["Summary"]["Checkpoint"]==checkpoint for r,q in summaries)
            assert all((root/f"s{n}"/str(n)/"raft"/p).exists()
                       for p in json.loads((root/f"s{n}"/str(n)/"raft"/"CURRENT").read_bytes()[32:]))
            report("p112a_physical_snapshot", node=n, checkpoint=checkpoint, position=position,
                   v3_bytes=before[n][1], v4_bytes=size, summaries=len(summaries), retained_mws_bytes=material,
                   measurement=memory())
        for n in nodes:
            stop(n)
        for n in nodes:
            raft = root/f"s{n}"/str(n)/"raft"
            active = set(json.loads((raft/"CURRENT").read_bytes()[32:]))
            segments = list(raft.glob("segment-*"))
            assert {p.name for p in segments}==active
            old_payloads = [q["Material"].encode() for r,q in before[n][2] if q.get("Material")
                            and r["Result"]["Transaction"]["Sequence"]<=position]
            assert len(old_payloads)==2
            assert not any(payload in segment.read_bytes() for segment in segments for payload in old_payloads)
        restart_started = time.monotonic()
        ctl = summary_runtime
        for n in nodes:
            begin(n)
        ready(*nodes)
        restart_ready_ms = (time.monotonic()-restart_started)*1000
        for n in nodes:
            current = command(n,"status")["Members"][n-1]["Recovery"]["Local"]
            assert current["Generation"]==generation[n]
            assert local_query(n,marker_sql)==original[n]
            assert local_query(n,"SELECT system_identifier FROM pg_control_system()")==original_system[n]
        after = command(donors[0],"status")["Global"]
        assert after["Registered"]==accounting["Registered"] and after["RequiredWatermark"]==position+1
        assert all(command(target,"transaction",tx)==out for tx,out in prior.items())
        lookup = json.loads(sql(target,f"SELECT mmdb_client.transaction_status('{key}')")[0])
        assert lookup["global_id"]==k5_outcome and lookup["completion"]=="RELEASED", lookup
        assert sql(target,"SELECT amount FROM accounts WHERE id=1")==["43"]

        stale_index = snapshot(target)[3]
        stop(target)
        ready(*donors)
        assert sql(donors[0],"UPDATE accounts SET amount=44 WHERE id=1")==["UPDATE 1"]
        ready(*donors)
        assert sql(donors[1],"SELECT amount FROM accounts WHERE id=1")==["44"]
        # Ни один из оставшихся voters не может послать старый Raft suffix.
        for n in donors:
            command(n,"compact",n)
            assert snapshot(n)[3]>stale_index
        if material_fixture:
            cut_material(position+2, checkpoint, unpinned=True)
        begin(target)
        if material_fixture:
            def blocked_suffix():
                s = command(target,"status",observe=True)
                if not s or not s["Quorum"]:
                    return False
                m = s["Members"][target-1]
                return m if m["Recovery"]["Phase"]=="FAILED" and not m["Eligible"] and snapshot(target)[3]>stale_index else False
            until(blocked_suffix,"нет отказа проверки baseline suffix",60)
            refuse_sql()
            assert int(local_query(target,"SELECT watermark FROM mmdb_apply.prefix"))==position+1
            report("p112a_suffix_rejected", checkpoint=checkpoint, missing_position=position+2,
                   watermark=position+1, sqlstate="57P03")
            cut_file.unlink()
        ready(*nodes)
        assert snapshot(target)[0]==4 and snapshot(target)[3]>stale_index
        report("p112a_received_snapshot", node=target, stale_index=stale_index, new_index=snapshot(target)[3])
        assert local_query(target,marker_sql)==original[target]
        assert sql(target,"SELECT amount FROM accounts WHERE id=1")==["44"]
        assert sql(target,"UPDATE accounts SET amount=45 WHERE id=1")==["UPDATE 1"]
        ready(*nodes)
        end = consistent()
        assert end["watermark"]==position+3
        latest=command(donors[0],"transaction",end["bindings"][-1])
        assert latest["Decision"]=="COMMIT" and latest["Released"] and latest["ReceiptCount"]>=2
        for n in nodes:
            command(n,"compact",n)
            assert snapshot(n)[0]==4
        report("p112a_baseline_restart", checkpoint=checkpoint, position=position, watermark=end["watermark"],
               generations=generation, original_outcomes=prior, last_outcome=latest, preserved_local_xids=True,
               restart_to_ready_ms=restart_ready_ms,
               baseline_state_bytes=[(root/f"s{n}"/str(n)/"recovery"/"recovery.json").stat().st_size for n in nodes])

    def measure_retention_workload(profile):
        latencies = []
        started = time.monotonic()
        proof = cert_pair(*donors)
        assert proof["AvailableIndex"]
        for i in range(1000):
            node = nodes[i % len(nodes)]
            ready(node)
            update = "UPDATE accounts SET amount=amount+1 WHERE id=1"
            statements = [update]
            if profile == "mixed":
                statements = ["BEGIN", "SELECT amount FROM accounts WHERE id=1", update,
                              "INSERT INTO accounts (id,shard,amount) VALUES (2,1,1)",
                              "DELETE FROM accounts WHERE id=2", "COMMIT"]
            args = client(node)+["-v","VERBOSITY=verbose"]
            for statement in statements:
                args.extend(("-c",statement))
            begin_tx = time.monotonic()
            result = execute(args,
                             env=dict(env,PGPASSFILE=str(root/f"s{node}"/"client.pgpass")))
            if result.returncode:
                assert "55P03" in result.stderr, result.stderr
                report("history_capacity_rejection", profile=profile, attempted=i+1,
                       committed=i, sqlstate="55P03", message=result.stderr.strip(),
                       status=command(node,"status")["Global"],
                       history=command(node,"retention-status"))
                break
            assert result.stdout.splitlines()[-1] == ("COMMIT" if profile == "mixed" else "UPDATE 1")
            latencies.append((time.monotonic()-begin_tx)*1000)
            if i+1 in (1, 50, 100, 150, 200, 250, 1000):
                checked = sorted(latencies)
                elapsed = time.monotonic()-started
                assert sql(node,"SELECT amount FROM accounts WHERE id=1")==[str(43+i)]
                report("retention_workload_sample", profile=profile, committed=i+1,
                       seconds=elapsed,tps=(i+1)/elapsed,median_ms=statistics.median(checked),
                       p95_ms=checked[(len(checked)*95+99)//100-1],
                       p99_ms=checked[(len(checked)*99+99)//100-1],
                       history=command(node,"retention-status"),
                       state_bytes=[bytes_under(root/f"s{n}") for n in nodes],**memory())

    def replace_donor(cp):
        nonlocal nodes, donors
        old,survivor=donors
        stop(old)
        (root/f"s{old}").rename(root/f"s{old}-lost")
        until(lambda:command(survivor,"replacement-start",old,4,"replace-copy",observe=True),"replacement не авторизован",45)
        command(4,"bootstrap")
        begin(4)
        nodes=tuple(4 if n==old else n for n in nodes)
        donors=[4,survivor]
        ready(*nodes)
        replacement=until(lambda:command(survivor,"replacement-status",observe=True),"нет replacement status")
        assert replacement["Membership"]["Epoch"]>cp["Epoch"] and old in replacement["Membership"]["Retired"]
        report("checkpoint_epoch_changed", historical=cp["Epoch"], current=replacement["Membership"]["Epoch"], retired=old)
        return old

    def fallback_trial():
        # Сначала возврат с полным tail, затем сохранённый PGDATA за границей выдачи.
        old = command(target,"status")["Members"][target-1]["Recovery"]["Local"]
        stop(target)
        ready(*donors)
        if fallback_baseline:
            latencies=[]
            baseline=time.monotonic()
            for i in range(paired_commits):
                start=time.monotonic()
                amount=44-paired_commits+i
                assert sql(donors[i%2],f"UPDATE accounts SET amount={amount} WHERE id=1")==["UPDATE 1"]
                latencies.append((time.monotonic()-start)*1000)
                ready(*donors)
            elapsed=time.monotonic()-baseline
            report("healthy_pair_before_sst",latencies_ms=latencies,tps=paired_commits/elapsed)
        else:
            assert sql(donors[0],"UPDATE accounts SET amount=43 WHERE id=1")==["UPDATE 1"]
        if fallback_controls:
            for donor in donors:
                stop(donor)
            begin(target)
            def waiting_for_authority():
                state=command(target,"status",observe=True)
                if state and not state["Quorum"]:
                    member=state["Members"][target-1]
                    if member["Fallback"]["Assessment"]["Availability"]=="NO_QUORUM":
                        return member
            blocked=until(waiting_for_authority,"нет статуса NO_QUORUM до IST")
            assert not blocked["Eligible"] and blocked["Recovery"]["Local"]==old
            home=root/f"s{target}"/str(target)
            assert not (home/"fallback.json").exists()
            assert json.loads((home/"recovery/recovery.json").read_text())["Pending"] is None
            report("authority_missing_before_ist",generation=old,assessment=blocked["Fallback"])
            for donor in donors:
                begin(donor)
        elif material_fixture:
            ready(*donors)
            position=command(donors[0],"status")["Global"]["RequiredWatermark"]
            cut_material(position)
            begin(target)
            def unknown():
                s=command(target,"status",observe=True)
                m=s["Members"][target-1] if s and s["Quorum"] else None
                return m if m and m["Fallback"]["Assessment"]["Availability"]=="TAIL_AVAILABILITY_UNKNOWN" else None
            before=until(unknown,"нет UNKNOWN при доступном quorum")
            refuse_sql()
            home=root/f"s{target}"/str(target)
            assert not before["Eligible"]
            assert not (home/"fallback.json").exists()
            durable_path=home/"recovery/recovery.json"
            original=json.loads(durable_path.read_text())
            assert original["Current"]["Generation"]==old["Generation"] and original["Pending"] is None
            stop(target)
            begin(target)
            assert not until(unknown,"UNKNOWN не воспроизведён после restart")["Eligible"]
            assert json.loads(durable_path.read_text())["Current"]==original["Current"]
            report("unknown_with_quorum",origin=old, assessment=before["Fallback"], recovery=before["Recovery"], sequence=position)
            cut_file.unlink()
        else:
            begin(target)
        ready(*nodes)
        status=command(target,"status")["Members"][target-1]
        assert status["Recovery"]["Local"]==old and status["Fallback"]["Path"]=="IST"
        assert sql(target,"SELECT amount FROM accounts WHERE id=1")==["43"]
        report("ist_preserves_generation", origin=old, recovery=status["Recovery"])
        if material_fixture:
            assert sql(target,"UPDATE accounts SET amount=43 WHERE id=1")==["UPDATE 1"]
            ready(*nodes)
            assert sql(donors[0],"SELECT amount FROM accounts WHERE id=1")==["43"]
        older=cert_pair(*donors)["Manifest"] if fallback_controls or replace_owner else None
        if replace_owner:
            replace_donor(older)
            old=command(target,"status")["Members"][target-1]["Recovery"]["Local"]
            assert old["Epoch"]>older["Epoch"]
        initial=consistent()
        stop(target)
        ready(*donors)
        assert sql(donors[1],"INSERT INTO accounts(id,shard,amount) VALUES(2,1,2)")==["INSERT 0 1"]
        ready(*donors)
        for i in range(0,extra_rows,50):
            rows=[f"({100+j},1,42)" for j in range(i,min(extra_rows,i+50))]
            assert sql(donors[0],"INSERT INTO accounts(id,shard,amount) VALUES "+",".join(rows))==[f"INSERT 0 {len(rows)}"]
            ready(*donors)
        ready(*donors)
        if fallback_controls:
            assert sql(donors[0],"UPDATE accounts SET amount=42 WHERE id=1")==["UPDATE 1"]
            ready(*donors)
            floor=command(donors[0],"status")["Global"]["RequiredWatermark"]
            scope=until(lambda:command(donors[0],"recovery-limit-delivery",target,floor,"isolated-delivery",observe=True),
                        "не согласована потеря выдачи")
            begin(target)
            def no_checkpoint():
                s=command(target,"status",observe=True)
                return s and s["Members"][target-1]["Fallback"]["Assessment"]["Checkpoint"]=="CHECKPOINT_UNAVAILABLE"
            until(no_checkpoint,"не подтверждено отсутствие допустимого checkpoint")
            assert not (root/f"s{target}"/str(target)/"fallback.json").exists()
            assert (root/f"s{target}"/str(target)/"data/PG_VERSION").exists()
            blocked=command(target,"status")
            assert not blocked["Members"][target-1]["Eligible"]
            for stmt in ("SELECT amount FROM accounts WHERE id=1","UPDATE accounts SET amount=999 WHERE id=1"):
                refusal=execute(client(target)+["-v","VERBOSITY=verbose","-c",stmt],
                                env=dict(env,PGPASSFILE=str(root/f"s{target}"/"client.pgpass")))
                assert refusal.returncode and "57P03" in refusal.stderr,refusal.stderr
            assert sql(donors[1],"UPDATE accounts SET amount=42 WHERE id=1")==["UPDATE 1"]
            ready(*donors)
            healthy=command(donors[1],"rows",donors[1])
            outcome=command(donors[1],"transaction",healthy["bindings"][-1])
            assert outcome["Released"] and outcome["ReceiptCount"]==2
            stop(target)
            assert older["Position"]<scope["Through"]
            report("no_suitable_checkpoint",scope=scope,older=older["ID"])
            for donor in donors:
                stop(donor)
            begin(target)
            def no_quorum():
                s=command(target,"status",observe=True)
                return s and not s["Quorum"] and s["Members"][target-1]["Fallback"]["Assessment"]["Availability"]=="NO_QUORUM"
            until(no_quorum,"отсутствие quorum не классифицировано")
            assert not (root/f"s{target}"/str(target)/"fallback.json").exists()
            assert (root/f"s{target}"/str(target)/"data/PG_VERSION").exists()
            stop(target)
            for donor in donors:
                begin(donor)
            ready(*donors)
            report("no_quorum_preserves_pgdata",scope=scope)
        cp=cert_pair(*donors)["Manifest"]
        if fallback_controls:
            for donor in donors:
                copy=root/f"s{donor}"/"checkpoints"/(cp["ID"]+".s2")
                copy.rename(copy.with_suffix(".preserved"))
                copy.write_bytes((root/f"s{donor}"/"checkpoints"/(older["ID"]+".s2")).read_bytes())
            begin(target)
            def waiting():
                s=command(target,"status",observe=True)
                return s and s["Members"][target-1]["Fallback"]["Phase"]=="DONOR_TEMPORARILY_UNAVAILABLE"
            until(waiting,"не подтверждён отказ передачи повреждённого material")
            assert not (root/f"s{target}"/str(target)/"fallback.json").exists()
            assert (root/f"s{target}"/str(target)/"data/PG_VERSION").exists()
            status=command(target,"status")
            member=status["Members"][target-1]
            assert not member["Eligible"] and member["Recovery"]["Local"]==old
            assert not status["Global"]["Lifecycle"]["Pins"]
            marker=root/f"s{target}"/str(target)/"recovery/recovery.json"
            assert json.loads(marker.read_text())["Pending"] is None
            prefix=local_query(target,"SELECT watermark FROM mmdb_apply.prefix")
            assert int(prefix)==initial["watermark"]
            for stmt in ("SELECT amount FROM accounts WHERE id=1","UPDATE accounts SET amount=999 WHERE id=1"):
                refusal=execute(client(target)+["-v","VERBOSITY=verbose","-c",stmt],
                                env=dict(env,PGPASSFILE=str(root/f"s{target}"/"client.pgpass")))
                assert refusal.returncode and "57P03" in refusal.stderr,refusal.stderr
            assert any("checkpoint.v2.digest: FAILED" in (root/f"{donor}.log").read_text() for donor in donors)
            stop(target)
            copy=root/f"s{donors[1]}"/"checkpoints"/(cp["ID"]+".s2")
            copy.with_suffix(".preserved").replace(copy)
            report("incompatible_checkpoint_binding",checkpoint=cp["ID"],supplied=older["ID"],assessment=member["Fallback"],watermark=int(prefix),generation=old,sqlstate="57P03")
        assert sql(donors[0],"UPDATE accounts SET amount=44 WHERE id=1")==["UPDATE 1"]
        ready(*donors)
        if fallback_cut=="replay":
            for value in range(3,15):
                assert sql(donors[0],f"UPDATE accounts SET amount={value} WHERE id=2")==["UPDATE 1"]
                ready(*donors)
        if material_fixture:
            assert sql(donors[1],"UPDATE accounts SET amount=43 WHERE id=1")==["UPDATE 1"]
            ready(*donors)
            assert sql(donors[0],"UPDATE accounts SET amount=44 WHERE id=1")==["UPDATE 1"]
            ready(*donors)
            cut_material(cp["Position"]+2,cp["ID"])
        expected=command(donors[0],"rows",donors[0])
        prior={key:command(donors[0],"transaction",key) for key in expected["bindings"]}
        if not fallback_controls:
            scope=until(lambda:command(donors[0],"recovery-limit-delivery",target,cp["Position"],"isolated-delivery",observe=True),
                        "не согласована потеря выдачи")
        assert scope["Through"]>initial["watermark"] and scope["Target"]==old
        before=time.monotonic()
        if fallback_donor_stop:
            processes[donors[0]].send_signal(signal.SIGSTOP)
        if relay:
            relay.armed.set()
        begin(target)
        home=root/f"s{target}"/str(target)
        pending=home/"recovery/recovery.json"
        plan_file=home/"fallback.json"
        def staged():
            if plan_file.exists():
                return json.loads(plan_file.read_text())
        def read_state():
            try:
                return json.loads(pending.read_text())
            except (FileNotFoundError, json.JSONDecodeError):
                return {}
        def durable():
            return read_state().get("Pending")
        def precise(check):
            deadline=time.monotonic()+45
            while time.monotonic()<deadline:
                value=check()
                if value:
                    return value
                time.sleep(.002)
            raise AssertionError("граница прерывания не достигнута")
        if material_fixture:
            def blocked_suffix():
                s=command(target,"status",observe=True)
                if not s or not s["Quorum"]:
                    return None
                m=s["Members"][target-1]
                pins=s["Global"]["Lifecycle"]["Pins"] or {}
                return (m,next(iter(pins.values()))) if len(pins)==1 and m["Fallback"]["LastError"] else None
            blocked,pin=until(blocked_suffix,"не обнаружен отказ чтения pinned suffix",45)
            assert not blocked["Eligible"] and blocked["Recovery"]["Local"]==old
            assert "gcs.recovery.view.material" in blocked["Fallback"]["LastError"], blocked
            assert pin["Checkpoint"]==cp["ID"] and pin["TailStart"]==cp["Position"]+1
            assert int(local_query(target,"SELECT watermark FROM mmdb_apply.prefix"))==initial["watermark"]
            refuse_sql()
            assert sql(donors[1],"SELECT amount FROM accounts WHERE id=1")==["44"]
            assert sql(donors[1],"UPDATE accounts SET amount=44 WHERE id=1")==["UPDATE 1"]
            ready(*donors)
            expected=command(donors[0],"rows",donors[0])
            latest=command(donors[0],"transaction",expected["bindings"][-1])
            assert latest["Released"] and latest["ReceiptCount"]==2
            assert blocked_suffix()[1]==pin
            assert json.loads(pending.read_text())["Pending"] is None
            marker_sql=("SELECT sequence, global_id, encode(fingerprint,'hex') "
                        "FROM mmdb_apply.applied WHERE sequence="+str(cp["Position"]+2))
            missing_marker=local_query(donors[0],marker_sql)
            missing_id=missing_marker.split("|")[1]
            missing_outcome=command(donors[0],"transaction",missing_id)
            assert missing_outcome["Decision"]=="COMMIT" and missing_outcome["Released"]
            report("pinned_suffix_gap",pin=pin,position=cp["Position"]+2,observed=latest,blocked=blocked,
                   watermark=initial["watermark"], marker=missing_marker, outcome=missing_outcome)
            cut_file.unlink()
        plan=precise(staged)
        if material_fixture:
            assert plan["Pin"]==pin
        assert plan["Manifest"]==cp and plan["Pin"]["Receiver"]==old
        op=plan["Pin"]["ID"]
        if fallback_controls or fallback_donor_stop:
            assert plan["Pin"]["Donor"]["Member"]==donors[1]
        if fallback_donor_stop:
            processes[donors[0]].send_signal(signal.SIGCONT)
            ready(*donors)
            assert "fallback_donor_error" in (root/f"{target}.log").read_text()
            report("transfer_timeout_reselected_donor",operation=op,
                   paused=donors[0],selected=plan["Pin"]["Donor"]["Member"])
        if relay:
            assert relay.cut.is_set(),"передача не была прервана после начала body"
            assert plan["Pin"]["Donor"]["Member"]==donors[0]
            assert "fallback_donor_error" in (root/f"{target}.log").read_text()
            report("transfer_cut_resumed_same_pin",operation=op,donor=donors[0],bytes_before_cut=32768)
        if fallback_cut:
            if fallback_cut=="intent":
                intent=precise(durable)
                assert intent["Target"]["Generation"]==plan["Generation"]
            elif fallback_cut=="replay":
                def partial():
                    state=read_state()
                    if not state.get("Pending") or not state.get("Current") or state["Current"]["Generation"]!=plan["Generation"]:
                        return None
                    try:
                        prefix=int(local_query(target,"SELECT watermark FROM mmdb_apply.prefix"))
                    except (AssertionError, ValueError):
                        return None
                    return prefix if cp["Position"]<prefix<expected["watermark"] else None
                report("partial_replay",before=precise(partial),required=expected["watermark"],operation=op)
            else:
                assert durable() is None,"разрез до durable intent не достигнут"
            processes[target].kill()
            assert processes.pop(target).wait(timeout=10)<0
            time.sleep(.5)
            assert command(donors[0],"status")["Global"]["Lifecycle"]["Pins"][op]==plan["Pin"]
            begin(target)
            report("fallback_restarted",cut=fallback_cut,operation=op,generation=plan["Generation"])
        assert sql(donors[1],"SELECT amount FROM accounts WHERE id=1")==["44"]
        latencies=[]
        pair_started=time.monotonic()
        still_restoring=0
        for i in range(paired_commits):
            if not (home/("fallback.json-"+op)).exists():
                still_restoring+=1
            t=time.monotonic()
            donor=donors[i%2]
            assert sql(donor,f"UPDATE accounts SET amount={45+i} WHERE id=1")==["UPDATE 1"]
            latencies.append((time.monotonic()-t)*1000)
            ready(*donors)
            observed=command(donor,"rows",donor)
            committed=command(donor,"transaction",observed["bindings"][-1])
            assert committed["Decision"]=="COMMIT" and committed["Released"] and committed["ReceiptCount"]>=2
        assert still_restoring>=1 or fallback_donor_stop or material_fixture
        assert command(donors[0],"transaction",command(donors[0],"rows",donors[0])["bindings"][-1])["Released"]
        pair_elapsed=time.monotonic()-pair_started
        report("fallback_pair",elapsed_ms=pair_elapsed*1000,tps=paired_commits/pair_elapsed,
               latencies_ms=latencies,commits_started_during_sst=still_restoring,operation=op)
        ready(*nodes)
        until(lambda:"COMPLETED"==command(target,"status")["Members"][target-1]["Fallback"]["Phase"],
              "fallback pin не освобождён")
        elapsed=(time.monotonic()-before)*1000
        state=consistent()
        assert state["watermark"]==expected["watermark"]+paired_commits
        assert state["bindings"][:len(expected["bindings"])]==expected["bindings"]
        assert all(command(target,"transaction",key)==out for key,out in prior.items())
        if material_fixture:
            assert all(local_query(n,marker_sql)==missing_marker for n in nodes)
            assert command(target,"transaction",missing_id)==missing_outcome
        assert sql(target,"SELECT amount FROM accounts WHERE id=1")==[str(44+paired_commits)]
        assert sql(target,"UPDATE accounts SET amount=100 WHERE id=2")==["UPDATE 1"]
        ready(*nodes)
        assert sql(donors[0],"SELECT amount FROM accounts WHERE id=2")==["100"]
        assert (home/("pgdata-before-"+op)/"PG_VERSION").exists()
        assert json.loads(pending.read_text())["Current"]["Baseline"]==cp["ID"]
        runtime=[json.loads(line) for line in (root/f"{target}.log").read_text().splitlines()
                 if '"msg":"participant_ready"' in line]
        installation=[entry for entry in runtime if entry["generation"]==plan["Generation"] and entry["install"]>0]
        assert installation or fallback_cut=="replay"
        report("automatic_fallback",member=target,scope=scope,plan=plan,elapsed_ms=elapsed,install=installation[0] if installation else None,
               checkpoint_bytes=cp["Size"],watermark=state["watermark"],tail=state["watermark"]-cp["Position"],
               storage=[bytes_under(root/f"s{n}") for n in nodes],**memory())

    try:
        if resume:
            assert sustained >= 300 and resume % 50 == 0 and resume < sustained
            password=(root/"s1"/"client.pgpass").read_text().strip().split(":")[-1]
            env["MMDB_BOOTSTRAP_PASSWORD"]=password
            for n in nodes:
                begin(n)
            ready(*nodes)
            current=command(donors[0],"retention-status")
            digest=current["ActiveArchiveDigest"]
            material=(root/f"s{donors[0]}"/str(donors[0])/"outcome-archive"/(digest+".v1")).read_bytes()
            assert hashlib.sha256(material).hexdigest()==digest
            transactions=json.loads(material)["Transactions"]
            intent=hashlib.sha256(b"checkpoint-fixture").hexdigest()
            keys={r["Key"]["Key"]:r["ID"] for r in transactions if bytes(r["Intent"]).hex()==intent}
            assert len(keys)==2
            prior={r["ID"]:command(donors[0],"transaction",r["ID"]) for r in transactions
                   if r["ID"] in keys.values() or r["Decision"]=="ABORT" or r["Sequence"] in (50,100,150,200)}
            sustained_workload(prior,keys,intent,sustained)
            return
        for n in range(1,count+1):
            peers=[dict(spec) for spec in schemes[:3]]
            if relay and n==target:
                peers[donors[0]-1]["peer"]=f"127.0.0.1:{ports[-1]}"
            cfg={"profile":"p10-local","dynamic_membership":True,"cluster_id":cluster,"database":"probe",
                "state_dir":str(root/f"s{n}"),"ipc_dir":str(root/f"i{n}"),"postgres_prefix":str(prefix),
                "members":peers,"replacement_peers":schemes[3:],"tick_ms":45,"operation_ms":4000,"log_level":"info","read_trial":True,"long_history":True,"recovery_delivery_trial":fallback,
                "node":{"member":n,"ca":str(root/"ca.pem"),"certificate":str(root/f"{n}.pem"),"key":str(root/f"{n}.key"),
                        "principal":principal,"auto_sst":retirement}}
            (root/f"{n}.json").write_text(json.dumps(cfg))
            if n<4:
                command(n,"bootstrap")
        for n in nodes:
            begin(n)
        ready(*nodes)
        assert sql(target,"INSERT INTO accounts(id,shard,amount,note) VALUES(1,1,42,'"+"m"*1400+"')")==["INSERT 0 1"]
        ready(*nodes)
        if retention_workload:
            measure_retention_workload(retention_workload)
            return
        if fallback:
            fallback_trial()
            return
        key=secrets.token_hex(16)
        intent=hashlib.sha256(b"checkpoint-fixture").hexdigest()
        extra_columns,extra_values="",""
        if fault_outcomes:
            extra_columns=",note,body"
            extra_values=",'"+secrets.token_hex(850)+"','\\x"+secrets.token_hex(1100)+"'"
        null_values=",NULL,NULL" if fault_outcomes else ""
        aux=(f"INSERT INTO accounts_aux(id,shard,amount{extra_columns}) VALUES"
             f"(7,1,NULL{extra_values}),(7,2,17{null_values})")
        k5=sql(donors[0],f"SELECT mmdb_client.register_transaction('{key}','{intent}')",
               f"/*mmdb:key={key}*/ BEGIN",aux,"COMMIT")
        assert len(k5[0])==64 and k5[1:]==["BEGIN","INSERT 0 2","COMMIT"]
        k5_outcome=k5[0]
        retained_keys={key:k5_outcome}
        if retirement:
            ready(*nodes)
            another=secrets.token_hex(16)
            got=sql(donors[0],f"SELECT mmdb_client.register_transaction('{another}','{intent}')",
                    f"/*mmdb:key={another}*/ BEGIN","UPDATE accounts SET amount=42 WHERE id=1","COMMIT")
            assert got[1:]==["BEGIN","UPDATE 1","COMMIT"]
            retained_keys[another]=got[0]
        ready(*nodes)
        for i in range(0,extra_rows,50):
            rows=[f"({100+j},1,42)" for j in range(i,min(extra_rows,i+50))]
            assert sql(donors[0],"INSERT INTO accounts(id,shard,amount) VALUES "+",".join(rows))==[f"INSERT 0 {len(rows)}"]
            ready(*nodes)
        state=consistent()
        report("baseline", rows=3+extra_rows, watermark=state["watermark"], **memory())
        prior={key:command(donors[0],"transaction",key) for key in state["bindings"]}
        if fault_outcomes:
            old=terminal_abort(donors[0],False)
            prior[old[0]]=old[1]
            revoked=terminal_abort(target,True)
            prior[revoked[0]]=revoked[1]
            if sustained:
                sustained_workload(prior,retained_keys,intent,sustained)
                return
            system_ids=[local_query(n,"SELECT system_identifier FROM pg_control_system()") for n in nodes]
            assert len(set(system_ids))==3
            toast=[int(local_query(n,"SELECT pg_relation_size(reltoastrelid) FROM pg_class WHERE oid='public.accounts_aux'::regclass")) for n in nodes]
            assert all(size>0 for size in toast),toast
            report("physical_values", system_id_count=len(set(system_ids)), toast_bytes=toast)
        else:
            assert sql(donors[0],"BEGIN","UPDATE accounts SET amount=0 WHERE id=1","ROLLBACK")==["BEGIN","UPDATE 1","ROLLBACK"]
            ready(*nodes)
        if retirement:
            assert fault_outcomes and not summary_runtime and not fallback
            qualify_retirement(prior, retained_keys)
            return
        captured=cert_pair(*donors)
        cp=captured["Manifest"]
        assert cp["Position"]==state["watermark"] and cp["Version"]==2
        if summary_runtime:
            qualify_summary_baseline(cp, prior, key, k5_outcome)
            return
        if receiver_restart:
            stop(donors[1])
            begin(donors[1])
            ready(*nodes)
            report("donor_restarted_before_transfer", donor=donors[1], checkpoint=cp["ID"])
        if replace_owner:
            old=replace_donor(cp)
        assert sql(donors[1],"UPDATE accounts SET amount=43 WHERE id=1")==["UPDATE 1"]
        ready(*nodes)
        assert sql(donors[0],"INSERT INTO accounts(id,shard,amount) VALUES(2,1,44)")==["INSERT 0 1"]
        ready(*nodes)
        expected=consistent()
        command(target,"postgres-stop",target)
        data=root/f"s{target}"/str(target)/"data"
        data.rename(data.with_name("lost-data"))
        copy=root/f"s{donors[0]}"/"checkpoints"/(cp["ID"]+".s2")
        if not replace_owner:
            copy.rename(copy.with_suffix(".lost"))
            copy.write_bytes(b"truncated")
            result=execute([ctl,"cluster","sst-v2",root/f"{target}.json",str(target),str(donors[0]),"restore-v2",cp["ID"]],env=env)
            assert result.returncode and not data.exists(),result.stderr
            copy.rename(copy.with_suffix(".bad"))
            report("incomplete_copy_refused", donor=donors[0],checkpoint=cp["ID"])
        before=time.monotonic()
        def receive():
            deadline=time.monotonic()+45
            while True:
                admin=[ctl,"cluster","sst-v2",root/f"{target}.json",str(target),"0","restore-v2",cp["ID"]]
                result=execute(admin,env=env)
                if not result.returncode:
                    return json.loads(result.stdout)
                if data.exists() or time.monotonic()>deadline:
                    raise AssertionError(result.stderr)
                time.sleep(.1)

        with ThreadPoolExecutor(max_workers=1) as pool:
            transfer=pool.submit(receive)
            def staging():
                if transfer.done():
                    transfer.result()
                return "sst_staged" in (root/f"{target}.log").read_text()
            until(staging,"S1 v2 не staged",45)
            chosen=donors[1]
            pinned=command(chosen,"status")["Global"]["Lifecycle"]["Pins"]["restore-v2"]
            assert pinned["Certified"] and pinned["Checkpoint"]==cp["ID"] and pinned["TailStart"]==cp["TailStart"]
            compact=until(lambda:command(chosen,"compact",chosen,observe=True),"compaction при pin недоступна")
            assert command(chosen,"status")["Global"]["Lifecycle"]["Pins"]["restore-v2"]==pinned
            report("compaction_with_pin", index=compact["index"], pin=pinned)
            start_pair=time.monotonic()
            latencies=[]
            for i in range(paired_commits):
                if i and transfer.done():
                    break
                origin=donors[i%len(donors)]
                t=time.monotonic()
                assert sql(origin,f"INSERT INTO accounts(id,shard,amount) VALUES({3+i},1,46)")==["INSERT 0 1"]
                latencies.append((time.monotonic()-t)*1000)
                ready(*donors)
                expected=command(origin,"rows",origin)
                outcome=command(origin,"transaction",expected["bindings"][-1])
                assert outcome["Released"] and outcome["ReceiptCount"]==2
            elapsed_pair=time.monotonic()-start_pair
            assert paired_commits==1 or len(latencies)>1
            report("healthy_pair_while_sst",client_commit_ms=latencies[0],latencies_ms=latencies,
                   receipts=2,committed=len(latencies),elapsed_s=elapsed_pair,tps=len(latencies)/elapsed_pair)
            if receiver_restart:
                local=root/f"s{target}"/str(target)/"recovery/recovery.json"
                deadline=time.monotonic()+15
                pending=None
                while not pending and time.monotonic()<deadline:
                    pending=json.loads(local.read_text())["Pending"]
                    if not pending:
                        time.sleep(.002)
                assert pending and pending["Checkpoint"]==cp["ID"],"разрез после durable restore intent не достигнут"
                stop(target)
                try:
                    staged=transfer.result(timeout=10)
                except AssertionError:
                    runtime=[json.loads(line) for line in (root/f"{target}.log").read_text().splitlines()
                             if '"msg":"sst_staged"' in line]
                    assert runtime[-1]["checkpoint"]==cp["ID"]
                    staged=runtime[-1]
                assert command(chosen,"status")["Global"]["Lifecycle"]["Pins"]["restore-v2"]==pinned
                begin(target)
                report("receiver_resumed_after_durable_intent", checkpoint=cp["ID"], generation=pending["Target"]["Generation"])
            else:
                staged=transfer.result(timeout=70)
        ready(*nodes)
        until(lambda:"restore-v2" not in (command(donors[1],"status")["Global"]["Lifecycle"]["Pins"] or {}),
              "certified pin не освобождён после READY")
        assert staged["checkpoint"]==cp["ID"] and staged["bytes"]==cp["Size"]
        assert consistent()==expected
        assert sql(target,"SELECT amount FROM accounts WHERE id=1")==["43"]
        k5_after=json.loads(sql(target,f"SELECT mmdb_client.transaction_status('{key}')")[0])
        assert k5_after["global_id"]==k5_outcome and k5_after["completion"]=="RELEASED"
        report("k5_outcome_preserved", global_id=k5_outcome)
        assert sql(target,"UPDATE accounts SET amount=45 WHERE id=2")==["UPDATE 1"]
        ready(*nodes)
        assert all(command(target,"transaction",key)==value for key,value in prior.items())
        local=root/f"s{target}"/str(target)/"recovery/recovery.json"
        assert json.loads(local.read_text())["Current"]["Baseline"]==cp["ID"]
        report("restored_v2", member=target, prefix=cp["Position"], tail=expected["watermark"]-cp["Position"],
               checkpoint=cp["ID"], elapsed_ms=(time.monotonic()-before)*1000, transfer=staged)
        current_copy=command(target,"checkpoint-copy-v2",target,cp["ID"])
        assert current_copy["Manifest"]==cp and any(x["Member"]==target for x in current_copy["Copies"])
        if replace_owner:
            assert all(x["Member"]!=old for x in current_copy["Copies"])
            assert any(x["Member"]==old for x in current_copy["Attesters"])
        next_cp=cert_pair(target,donors[1])
        assert next_cp["Manifest"]["ID"]!=cp["ID"] and next_cp["Manifest"]["Position"]>cp["Position"]
        end=consistent()
        for n in nodes:
            until(lambda:command(n,"compact",n,observe=True),"compaction не выполнена")
        for n in nodes:
            stop(n)
        for n in nodes:
            begin(n)
        ready(*nodes)
        assert consistent()==end
        assert all(command(target,"transaction",key)==value for key,value in prior.items())
        report("restart_verified",member=target, watermark=end["watermark"],bindings=len(end["bindings"]),
               checkpoint_storage=[bytes_under(root/f"s{n}"/"checkpoints") for n in nodes],**memory())
    finally:
        for n in list(processes):
            if processes[n].poll() is None:
                if fallback_donor_stop:
                    processes[n].send_signal(signal.SIGCONT)
                stop(n)
        if relay:
            relay.listener.close()


if __name__=="__main__":
    p=argparse.ArgumentParser()
    for field in ("ctl","prefix","certs","root"):
        p.add_argument(field,type=lambda s:Path(s).resolve())
    p.add_argument("--target",type=int,choices=(1,2,3),default=3)
    p.add_argument("--extra-rows",type=int,choices=(0,1000,10000),default=0)
    p.add_argument("--replace-copy-owner",action="store_true")
    p.add_argument("--fault-outcomes",action="store_true")
    p.add_argument("--receiver-restart",action="store_true")
    p.add_argument("--paired-commits",type=int,choices=(1,5),default=1)
    p.add_argument("--fallback",action="store_true")
    p.add_argument("--fallback-cut",choices=("prepared","intent","replay"),default="")
    p.add_argument("--fallback-controls",action="store_true")
    p.add_argument("--fallback-donor-stop",action="store_true")
    p.add_argument("--fallback-transfer-cut",action="store_true")
    p.add_argument("--fallback-baseline",action="store_true")
    p.add_argument("--material-fixture",action="store_true")
    p.add_argument("--retention-workload",choices=("update","mixed"),default="")
    p.add_argument("--summary-runtime",type=lambda s:Path(s).resolve())
    p.add_argument("--retirement",action="store_true")
    p.add_argument("--archive",action="store_true")
    p.add_argument("--sustained",type=int,default=0)
    p.add_argument("--resume",type=int,default=0)
    a=p.parse_args()
    test(a.ctl,a.prefix,a.certs,a.root,a.target,a.extra_rows,a.replace_copy_owner,a.fault_outcomes,a.receiver_restart,a.paired_commits,a.fallback,a.fallback_cut,a.fallback_controls,a.fallback_donor_stop,a.fallback_transfer_cut,a.fallback_baseline,a.material_fixture,a.retention_workload,a.summary_runtime,a.retirement,a.archive,a.sustained,a.resume)
