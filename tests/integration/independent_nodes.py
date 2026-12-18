#!/usr/bin/env python3
"""Три независимых процесса P11 с отдельными каталогами и mTLS."""

from pathlib import Path
import argparse
import base64
import json
import http.client
import ssl
import os
import secrets
import socket
import subprocess
import time

from local_cluster import bytes_under, execute, report, require, rss


def endpoints(count=6):
    listeners = [socket.socket() for _ in range(count)]
    try:
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in listeners]
    finally:
        for listener in listeners:
            listener.close()


def test(ctl, prefix, certs, root):
    root.mkdir(mode=0o700)
    require(execute([certs, root, "p11-lab"]))
    numbered = endpoints()
    members = [{"id":i,"port":numbered[i-1],"peer":f"127.0.0.1:{numbered[i+2]}"} for i in (1,2,3)]
    principal = secrets.token_hex(16)
    password = base64.b32encode(secrets.token_bytes(20)).decode()
    env = dict(os.environ,TMPDIR=str(root),MMDB_BOOTSTRAP_PASSWORD=password)
    processes = {}
    started = {}

    def args(node, verb, *rest):
        return [ctl,"cluster",verb,root/f"{node}.json",*map(str,rest)]

    def command(node, verb, *rest):
        return json.loads(require(execute(args(node,verb,*rest),env=env)) or "null")

    def refused(node, verb, *rest):
        out = execute(args(node,verb,*rest),env=env)
        assert out.returncode, out.stdout
        report("refused",node=node,verb=verb,error=out.stderr.strip())
        return out.stderr

    def retries(fn):
        deadline=time.monotonic()+8
        while True:
            try:
                return fn()
            except AssertionError as err:
                report("retry",detail=str(err))
                if time.monotonic()>=deadline:
                    raise
                time.sleep(.1)


    def begin(node):
        started[node] = time.monotonic()
        with (root/f"{node}-runtime.log").open("a") as log:
            processes[node] = subprocess.Popen(args(node,"run"),env=env,stdout=log,stderr=log)

    def stop(node):
        command(node,"stop")
        assert processes.pop(node).wait(timeout=22)==0

    def wait(*nodes):
        deadline = time.monotonic()+25
        while time.monotonic()<deadline:
            if all(eligible(node) for node in nodes):
                return
            time.sleep(.1)
        raise RuntimeError(f"READY не достигнут на {nodes}")

    def eligible(node):
        out = execute(args(node,"status"),env=env)
        if out.returncode:
            return False
        status = json.loads(out.stdout)
        return status["Quorum"] and status["Members"][node-1]["Eligible"]

    def sql_args(node):
        return [prefix/"bin/psql","-XAt","-v","ON_ERROR_STOP=1","-v","VERBOSITY=verbose","-h","127.0.0.1",
                  "-p",str(members[node-1]["port"]),"-U","mmdb_user","-d","probe"]

    def sql_env(node):
        return dict(env,PGPASSFILE=str(root/f"s{node}"/"client.pgpass"))

    def sql(node, *statements, failed=False):
        client=sql_args(node)
        for stmt in statements:
            client.extend(("-c",stmt))
        tick=time.monotonic()
        result=execute(client,env=sql_env(node))
        if failed:
            assert result.returncode and not result.stdout, (result.stdout,result.stderr)
            report("sql_refused",node=node,error=result.stderr.strip())
            return []
        rows=require(result).splitlines()
        report("sql",node=node,result=rows,ms=(time.monotonic()-tick)*1000)
        return rows

    def sample():
        return {"state_bytes":[bytes_under(root/f"s{n}") for n in (1,2,3)],
                "runtime_rss_kib":[rss(processes[n].pid) for n in (1,2,3)],
                "postgres_rss_kib":[rss(int((root/f"s{n}"/str(n)/"data/postmaster.pid").read_text().splitlines()[0]))
                                    for n in (1,2,3)]}

    try:
        for node in (1,2,3):
            cfg = {"profile":"p10-local","cluster_id":"p11-lab","database":"probe",
                   "state_dir":str(root/f"s{node}"),"ipc_dir":str(root/f"i{node}"),
                   "postgres_prefix":str(prefix),"members":members,"tick_ms":45,
                   "operation_ms":4000,"log_level":"info","read_trial":True,"long_history":True,
                   "node":{"member":node,"ca":str(root/"ca.pem"),"certificate":str(root/f"{node}.pem"),
                           "key":str(root/f"{node}.key"),"principal":principal,"auto_sst":node==2}}
            (root/f"{node}.json").write_text(json.dumps(cfg))
            command(node,"bootstrap")
        for node in (1,2,3):
            begin(node)
        wait(1,2,3)
        report("independent_ready",elapsed_ms={i:(time.monotonic()-started[i])*1000 for i in started},
               pids={i:p.pid for i,p in processes.items()},resources=sample())
        for node in (1,2,3):
            sql(node,f"INSERT INTO accounts(id,shard,amount) VALUES({node},1,100)")
            assert sql(node%3+1,f"SELECT amount FROM accounts WHERE id={node}") == ["100"]
            wait(1,2,3)
        with subprocess.Popen(sql_args(1), env=sql_env(1), text=True, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as active:
            active.stdin.write("BEGIN;\nUPDATE accounts SET amount=amount+1 WHERE id=1;\n")
            active.stdin.flush()
            assert [active.stdout.readline().strip(),active.stdout.readline().strip()]==["BEGIN","UPDATE 1"]
            assert "operation_pending" in refused(2,"replacement-assess",1)
            t=time.monotonic()
            lease=retries(lambda:command(1,"drain",1,"stop-A"))
            assert lease["Maintenance"]["Phase"]=="DRAINING"
            report("drain",lease=lease,ms=(time.monotonic()-t)*1000)
            assert "operation_pending" in refused(1,"stop-check",1,"stop-A")
            assert "maintenance_occupied" in refused(2,"drain",2,"stop-B")
            assert "maintenance_occupied" in refused(2,"replacement-assess",1)
            sql(1,"SELECT amount FROM accounts WHERE id=1",failed=True)
            sql(1,"UPDATE accounts SET amount=amount+1 WHERE id=1",failed=True)
            active.stdin.write("COMMIT;\n")
            active.stdin.flush()
            assert active.stdout.readline().strip()=="COMMIT"
            active.stdin.close()
            assert active.wait(timeout=10)==0,active.stderr.read()
        wait(2,3)
        t=time.monotonic()
        stop_lease=retries(lambda:command(1,"stop-check",1,"stop-A"))
        assert stop_lease["Maintenance"]["Phase"]=="STOP_ALLOWED"
        assert "устаревший" in refused(1,"stop-execute",1,"old-token")
        report("stop_allowed",lease=stop_lease,ms=(time.monotonic()-t)*1000)
        retries(lambda:command(1,"stop-execute",1,"stop-A"))
        stop(1)
        wait(2,3)
        refused(2,"drain",2,"stop-second")
        for node in (2,3):
            sql(node,"UPDATE accounts SET amount=amount+1 WHERE id=1")
            wait(2,3)
        begin(1)
        for _ in range(40):
            result=execute(args(1,"maintenance",1),env=env)
            if result.returncode==0:
                assert json.loads(result.stdout)["Maintenance"]["ID"]=="stop-A"
                break
            time.sleep(.1)
        else:
            raise RuntimeError("maintenance lease не виден после restart")
        command(1,"stop-cancel",1,"stop-A")
        wait(1,2,3)
        assert sql(1,"SELECT amount FROM accounts WHERE id=1")==["103"]
        sql(1,"UPDATE accounts SET amount=amount+1 WHERE id=1")
        wait(1,2,3)
        report("ist",node=1,positions=2,milliseconds=(time.monotonic()-started[1])*1000)

        # Отрицательный контроль mTLS без клиентского сертификата.
        client=ssl.create_default_context(cafile=str(root/"ca.pem"))
        host,port=members[0]["peer"].split(":")
        link=http.client.HTTPSConnection(host,int(port),context=client,timeout=4)
        try:
            link.request("POST","/v1/health",headers={"X-MMDB-Protocol":"1","X-MMDB-Development":"true"})
            unauthorized=link.getresponse()
            assert unauthorized.status==403
        except ssl.SSLError as err:
            assert "CERTIFICATE_REQUIRED" in str(err),err
        except ConnectionResetError:
            pass
        finally:
            link.close()
        report("tls_rejected",control="no-client-certificate")
        with subprocess.Popen(sql_args(3), env=sql_env(3), text=True, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as lost:
            lost.stdin.write("BEGIN;\nUPDATE accounts SET amount=amount+8 WHERE id=3;\n")
            lost.stdin.flush()
            assert [lost.stdout.readline().strip(),lost.stdout.readline().strip()]==["BEGIN","UPDATE 1"]
            active_id=command(3,"status")["Global"]["Active"]
            assert active_id
            stop(3)
            lost.stdin.close()
            lost.wait(timeout=10)
        wait(1,2)
        deadline=time.monotonic()+10
        while True:
            result=execute(args(1,"transaction",active_id),env=env)
            if result.returncode==0:
                revoked=json.loads(result.stdout)
                assert revoked["Reason"]=="REVOKED" and revoked["Released"]
                break
            assert time.monotonic()<deadline,result.stderr
            time.sleep(.1)
        report("unexpected_resolved",outcome=revoked)
        wait(1,2)
        sql(2,"UPDATE accounts SET amount=amount+1 WHERE id=3")
        begin(3)
        wait(1,2,3)
        assert sql(3,"SELECT amount FROM accounts WHERE id=3")==["101"]
        report("ist",node=3,positions=1,milliseconds=(time.monotonic()-started[3])*1000)


        for receiver in (3,2,1):
            donors=[n for n in (1,2,3) if n!=receiver]
            donor=donors[0]
            wait(1,2,3)
            if receiver==2:
                stop(receiver)
            else:
                command(receiver,"postgres-stop",receiver)
            (root/f"s{receiver}"/str(receiver)/"data").rename(root/f"s{receiver}"/str(receiver)/"test-prior-data")
            wait(*donors)
            operation=f"sst-{receiver}"
            if receiver==3:
                # Читаем только часть аутентифицированного S1 и прерываем ответ.
                def interrupt():
                    ctx=ssl.create_default_context(cafile=str(root/"ca.pem"))
                    ctx.load_cert_chain(root/"3.pem",root/"3.key")
                    host,port=members[donor-1]["peer"].split(":")
                    link=http.client.HTTPSConnection(host,int(port),context=ctx,timeout=4)
                    try:
                        link.request("POST","/v1/checkpoint",body=json.dumps(operation),
                                     headers={"X-MMDB-Protocol":"1","X-MMDB-Development":"true"})
                        response=link.getresponse()
                        assert response.status==200
                        assert len(response.read(15))==15
                        return response.getheader("X-MMDB-Checkpoint")
                    finally:
                        link.close()
                interrupted=retries(interrupt)
                pins=command(receiver,"maintenance",receiver)["Pins"]
                assert pins[operation]["Checkpoint"]==interrupted
                assert "sst.pin.binding" in refused(receiver,"sst",receiver,donors[1],operation)
                assert "recovery_dependency" in refused(donors[1],"replacement-assess",donor)
                assert "recovery_dependency" in refused(donor,"drain",donor,"donor-stop")
                retries(lambda:command(donor,"compact",donor))
                stop(donor)
                assert "нет подтверждённого донора" in refused(receiver,"sst",receiver,donor,operation)
                begin(donor)
                wait(*donors)
                stop(receiver)
                begin(receiver)
                pins=retries(lambda:command(receiver,"maintenance",receiver))["Pins"]
                assert pins[operation]["Checkpoint"]==interrupted
                report("transfer_interrupted",receiver=receiver,donor=donor,digest=interrupted)
            before=int(sql(donors[1],f"SELECT amount FROM accounts WHERE id={receiver}")[0])
            sql(donors[1],f"UPDATE accounts SET amount=amount+1 WHERE id={receiver}")
            wait(*donors)
            tick=time.monotonic()
            if receiver==2:
                begin(receiver)
                wait(1,2,3)
                details=[json.loads(line) for line in (root/"2-runtime.log").read_text().splitlines()
                         if line.startswith("{") and '"msg":"sst_staged"' in line]
                data=details[-1]
                operation=data["operation"]
                assert operation.startswith("auto-sst-")
            else:
                data=retries(lambda:command(receiver,"sst",receiver,donor,operation))
                wait(1,2,3)
            assert sql(receiver,f"SELECT amount FROM accounts WHERE id={receiver}")==[str(before+1)]
            if receiver==3:
                assert data["checkpoint"]==interrupted
            deadline=time.monotonic()+5
            while operation in command(receiver,"maintenance",receiver)["Pins"]:
                assert time.monotonic()<deadline
                time.sleep(.08)
            report("sst",node=receiver,checkpoint=data,milliseconds=(time.monotonic()-tick)*1000)
            sql(receiver,f"UPDATE accounts SET amount=amount+1 WHERE id={receiver}")
            wait(1,2,3)
            assert sql(donor,f"SELECT amount FROM accounts WHERE id={receiver}")==[str(before+2)]

        # Перезапуск с утраченной Raft-историей не является bootstrap.
        stop(3)
        raft = root/"s3"/"3"/"raft"
        prior = raft.with_name("test-prior-raft")
        raft.rename(prior)
        try:
            begin(3)
            state = retries(lambda: command(3,"status"))["Members"][2]
            assert state["GCS"] is None and not state["Eligible"]
            assert not raft.exists()
            wait(1,2)
            assessment=retries(lambda:command(1,"replacement-assess",3))
            assert assessment["Target"]["Member"]==3 and assessment["Target"]["Epoch"]==1
            assert [proof["Origin"]["Member"] for proof in assessment["Survivors"]]==[1,2]
            assert assessment["Floor"]==14
            report("replacement_assessment",assessment=assessment)
            assert sql(2,"SELECT amount FROM accounts WHERE id=1")==["106"]
            report("missing_raft_rejected",node=3,eligible=state["Eligible"])
            stop(3)
        finally:
            prior.rename(raft)
        begin(3)
        wait(1,2,3)

        stop(2)
        stop(3)
        refused(1,"drain",1,"no-quorum-stop")
        sql(1,"SELECT amount FROM accounts WHERE id=1",failed=True)
        sql(1,"UPDATE accounts SET amount=amount+1000 WHERE id=1",failed=True)
        begin(2)
        begin(3)
        wait(1,2,3)
        results=[command(n,"rows",n) for n in (1,2,3)]
        assert results[0]==results[1]==results[2]
        assert results[0]["watermark"]==len(results[0]["bindings"])==14
        report("identical_final_state",watermark=results[0]["watermark"],
               bindings=len(results[0]["bindings"]),resources=sample())
    finally:
        for node, process in list(processes.items()):
            stop_result=execute(args(node,"stop"),env=env)
            if stop_result.returncode:
                process.terminate()
            process.wait(timeout=24)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("ctl","prefix","certs","root"):
        parser.add_argument(name,type=lambda value:Path(value).resolve())
    args=parser.parse_args()
    test(args.ctl,args.prefix,args.certs,args.root)
