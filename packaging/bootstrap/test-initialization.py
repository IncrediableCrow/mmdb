#!/usr/bin/env python3
"""Изолированная проверка пользовательского init через реальные SSH и PostgreSQL."""
import argparse
import importlib.util
import base64
import hashlib
import struct
import sys
import uuid
from types import SimpleNamespace
import json
import os
from pathlib import Path
import shutil
import subprocess as sp
import time
import tempfile

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--port", type=int, default=59100)
    parser.add_argument("--profile", default="multimaster")
    parser.add_argument("--initiator",type=int,choices=(1,2,3),default=1)
    parser.add_argument("--direct", action="store_true", help="Отдельные реальные agent processes без сетевого SSH")
    parser.add_argument("--interrupt", action="store_true", help="Потеря ответа bootstrap и archive-retire через тестовый транспорт")
    parser.add_argument("--existing-certs", action="store_true", help="Предварительно предоставленная infrastructure PKI")
    parser.add_argument("--recovery", action="store_true", help="Потеря PGDATA после инициализации в отдельном fixture")
    parser.add_argument("--retention", action="store_true", help="Ограниченный ordinary workload до automatic retention")
    args = parser.parse_args()
    prefix = args.prefix.resolve()
    root = args.work.resolve()
    root.mkdir(mode=0o755)
    ctl = prefix / "bin/mmdbctl"
    user = "nobody"
    nodes = [f"127.0.0.{i}" for i in (11, 12, 13)]
    if args.existing_certs:
        helper = Path(__file__).resolve().parents[1] / "rpm/prepare-three-nodes.py"
        sp.run([sys.executable, helper, root / "infra-pki", "mmdb-infra-test", *nodes], check=True)
    private = root / "ssh"
    private.mkdir(mode=0o700)
    key = private / "operator"
    sp.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
    os.chmod(key, 0o600)
    known = private / "known_hosts"
    sshconf = private / "ssh_config"
    conf = []
    workers = []
    configs = []
    processes = []
    Path("/run/sshd").mkdir(exist_ok=True)
    # IPC и bootstrap flock размещаются на локальной FS, как в systemd.
    runtime = Path(tempfile.mkdtemp(prefix="mmdb-init-test-", dir="/run"))
    os.chmod(runtime, 0o755)
    try:
        for i, node in enumerate(nodes, 1):
            work = root / str(i)
            work.mkdir(mode=0o755)
            for path in (work / "state", runtime / str(i)):
                path.mkdir(mode=0o700)
                shutil.chown(path, user=user, group=user)
                os.chmod(path, 0o700)
            if args.existing_certs:
                pki = work / "pki"
                pki.mkdir(mode=0o700)
                shutil.chown(pki,user=user,group=user)
                source = root / "infra-pki" / f"node-{i}"
                for old,new in (("ca.pem","ca.crt"),("node.pem","node.crt"),("node.key","node.key")):
                    dest=pki/new
                    shutil.copyfile(source/old,dest)
                    shutil.chown(dest,user=user,group=user)
                    os.chmod(dest,0o600)
            config = work / "mmdb.conf"
            config.write_text(json.dumps(dict(state_root=str(work / "state"), runtime_root=str(runtime / str(i)),
                legacy_config=str(work / "legacy.json"), pki_root=str(work / "pki"), advertised_address=node,
                peer_port=args.port, postgres_port=args.port+10, ssh_config=str(sshconf))))
            os.chmod(config, 0o644)
            configs.append(config)
            hostkey = private / f"host-{i}"
            sp.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", hostkey], check=True)
            os.chmod(hostkey, 0o600)
            port = args.port + 20 + i
            with known.open("a") as out:
                out.write(f"[{node}]:{port} " + hostkey.with_suffix(".pub").read_text())
            conf.append(f"Host {node}\n HostName {node}\n Port {port}\n User root\n IdentityFile {key}\n UserKnownHostsFile {known}\n IdentitiesOnly yes\n")
            forced = private / f"agent-{i}"
            forced.write_text(f'#!/bin/sh\ncase "$SSH_ORIGINAL_COMMAND" in\n *"init-agent --lock") exec runuser -u {user} -- {ctl} init-agent --config {config} --lock;;\n *"init-agent") exec runuser -u {user} -- {ctl} init-agent --config {config};;\n *) exit 1;;\nesac\n')
            os.chmod(forced, 0o700)
            auth = private / f"authorized-{i}"
            auth.write_text(f'command="{forced}",restrict ' + key.with_suffix(".pub").read_text())
            os.chmod(auth, 0o600)
            server = private / f"sshd-{i}.conf"
            server.write_text(f"Port {port}\nListenAddress {node}\nHostKey {hostkey}\nAuthorizedKeysFile {auth}\nPidFile {private}/pid-{i}\nPermitRootLogin forced-commands-only\nPasswordAuthentication no\nKbdInteractiveAuthentication no\nUsePAM no\nStrictModes no\n")
            if not args.direct:
                with (work / "sshd.log").open("w") as log:
                    processes.append(sp.Popen(["/usr/sbin/sshd", "-D", "-e", "-f", server], stdout=log, stderr=log))
            with (work / "runtime.log").open("a") as log:
                workers.append(sp.Popen(["runuser", "-u", user, "--", ctl, "operate", config], stdout=log, stderr=log))
        sshconf.write_text("".join(conf))
        os.chmod(sshconf, 0o600)
        for config in configs:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                result = sp.run([ctl, "status", "--config", config, "--json"], capture_output=True, text=True, timeout=10)
                if result.returncode == 2 and json.loads(result.stdout)["state"] == "WAITING_FOR_INIT":
                    break
                time.sleep(.25)
            else:
                raise RuntimeError(f"WAITING_FOR_INIT недоступен: {config}")
        print("I02 WAITING_FOR_INIT PASS", flush=True)
        started = time.monotonic()
        selection = [] if args.existing_certs else ["--generate-certs"]
        if args.profile != "sequential":
            selection += ["--profile", args.profile]
        command = [ctl, "init", *nodes, *selection, "--config", configs[args.initiator-1]]
        if args.direct:
            spec = importlib.util.spec_from_file_location("initialization", prefix / "libexec/initialize.py")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            faults = ["bootstrap", "archive-retire"] if args.interrupt else []
            overrides = {}
            class Direct(module.SSH):
                def call(self, host, request):
                    result = super().call(host, request)
                    operation = request.get("operation", request["action"])
                    if faults and operation == faults[0]:
                        faults.pop(0)
                        raise RuntimeError("Тестовая потеря ответа после " + operation)
                    return result

                def args(self, host, lock=False):
                    return ["runuser", "-u", user, "--", str(overrides.get(host,ctl)), "init-agent",
                            "--config", str(configs[nodes.index(host)])] + (["--lock"] if lock else [])
            module.SSH = Direct
            def direct_init(hosts, config):
                result = module.initialize(SimpleNamespace(hosts=hosts, config=config, profile=None if args.profile == "sequential" else args.profile,
                                                          generate_certs=not args.existing_certs, dry_run=False))
                print(json.dumps(result), flush=True)
            try:
                direct_init([nodes[0], nodes[0], nodes[2]], configs[0])
            except RuntimeError as err:
                assert "различных адреса" in str(err)
                print("I14 duplicate address PASS", flush=True)
            else:
                raise RuntimeError("допущены повторяющиеся адреса")
            # Отдельный процесс удерживает реальный lock на локальной FS.
            transport = Direct(json.loads(configs[0].read_text()))
            with transport.lock(nodes[0]):
                try:
                    direct_init(nodes, configs[1])
                except RuntimeError as err:
                    assert "координатор" in str(err), err
                    print("I12 concurrent initialization guard PASS", flush=True)
                else:
                    raise RuntimeError("второй init получил coordinator lock")
            assert not any((c.parent / "state/initialization/plan.json").exists() for c in configs)
            if args.existing_certs:
                bad = root / "bad-version"
                (bad / "bin").mkdir(parents=True)
                (bad / "libexec").mkdir()
                shutil.copy2(ctl,bad/"bin/mmdbctl")
                shutil.copy2(prefix/"libexec/initialize.py",bad/"libexec/initialize.py")
                stamp=json.loads((prefix/"postgres-build.json").read_text())
                stamp["patch"]["hook_abi"]=99
                (bad/"postgres-build.json").write_text(json.dumps(stamp))
                overrides[nodes[2]]=bad/"bin/mmdbctl"
                try:
                    direct_init(nodes,configs[0])
                except RuntimeError as err:
                    assert "ABI 5" in str(err), err
                    print("I16 incompatible ABI PASS",flush=True)
                else:
                    raise RuntimeError("допущен несовместимый ABI")
                finally:
                    overrides.clear()
                unrelated=configs[1].parent/"state/unrelated"
                sp.run(["runuser","-u",user,"--",prefix/"pg/bin/initdb","-D",unrelated,
                        "-A","trust","--no-locale","-c","dynamic_shared_memory_type=mmap","-c","huge_pages=off"],check=True,
                       stdout=sp.DEVNULL,stderr=sp.DEVNULL,timeout=120)
                try:
                    direct_init(nodes,configs[0])
                except RuntimeError as err:
                    assert "существующие данные" in str(err),err
                    print("I18 unrelated PGDATA rejection PASS",flush=True)
                else:
                    raise RuntimeError("допущен посторонний PGDATA")
                finally:
                    assert (unrelated/"PG_VERSION").read_text().strip()=="18"
                    shutil.move(unrelated,root/"unrelated-preserved")
                invalid = configs[2].parent / "pki/node.crt"
                original = invalid.read_bytes()
                invalid.write_text("invalid fixture certificate")
                try:
                    direct_init(nodes, configs[0])
                except RuntimeError as err:
                    assert "openssl" in str(err), err
                    print("I17 invalid certificate PASS", flush=True)
                else:
                    raise RuntimeError("принят повреждённый certificate")
                finally:
                    invalid.write_bytes(original)
            dry = module.initialize(SimpleNamespace(hosts=nodes, config=configs[0], profile=args.profile,
                                                   generate_certs=not args.existing_certs, dry_run=True))
            assert dry["state"] == "VALIDATED"
            assert not any((c.parent / "state/initialization/plan.json").exists() for c in configs)
            print("Dry-run PASS: durable plan отсутствует", flush=True)
            if args.interrupt:
                for i, stage in enumerate(("bootstrap", "archive-retire")):
                    try:
                        direct_init(nodes, configs[(args.initiator-1+i)%3])
                    except RuntimeError as err:
                        assert "Тестовая потеря ответа после " + stage in str(err), err
                        print(f"Потерян ответ {stage}; повтор с другого узла", flush=True)
                        if stage=="archive-retire":
                            # Реальный restart подготовительного runtime до anchor.
                            runtime_config=configs[2].parent/"state/initialization/config.json"
                            sp.run(["runuser","-u",user,"--",ctl,"cluster","stop",runtime_config],
                                   check=True,timeout=40,capture_output=True)
                            assert workers[2].wait(timeout=45)==0
                            with (configs[2].parent/"runtime.log").open("a") as log:
                                workers[2]=sp.Popen(["runuser","-u",user,"--",ctl,"operate",configs[2]],stdout=log,stderr=log)
                            print("I23 restart подготовительного runtime",flush=True)
                    else:
                        raise RuntimeError("не достигнут fault boundary")
                direct_init(nodes, configs[(args.initiator+1)%3])
                print("I21/I22/I23/I37 exact resume PASS", flush=True)
            else:
                direct_init(nodes, configs[args.initiator-1])
        else:
            sp.run(command, check=True, timeout=1200)
        print(f"I{args.initiator+2:02d}/I06/{'I08' if args.existing_certs else 'I09'} initialization {time.monotonic()-started:.3f}s PASS", flush=True)
        for i, config in enumerate(configs):
            deadline=time.monotonic()+70
            while time.monotonic()<deadline:
                result=sp.run(["runuser","-u",user,"--",ctl,"status","--config",config,"--json"],
                              capture_output=True,text=True,timeout=20)
                if result.returncode==0:
                    print(result.stdout,flush=True)
                    break
                print(f"Status voter {i+1}: {result.stdout.strip()}",flush=True)
                time.sleep(.25)
            else:
                raise RuntimeError(f"status voter {i+1} не достиг READY")
        if args.direct:
            direct_init(list(reversed(nodes)), configs[1])
        else:
            sp.run([ctl, "init", *reversed(nodes), *selection, "--config", configs[1]], check=True, timeout=60)
        print("I10/I11 repeat PASS", flush=True)
        if args.direct:
            try:
                module.initialize(SimpleNamespace(hosts=nodes, config=configs[1], profile="sequential" if args.profile == "multimaster" else "multimaster",
                                                  generate_certs=not args.existing_certs, dry_run=False))
            except RuntimeError as err:
                assert "конфликт" in str(err), err
                print("I13 conflicting profile PASS", flush=True)
                try:
                    direct_init([nodes[0],nodes[1],"127.0.0.14"],configs[0])
                except RuntimeError as conflict:
                    assert "конфликт состава" in str(conflict),conflict
                    print("I13 conflicting membership PASS",flush=True)
                else:
                    raise RuntimeError("конфликтующий состав допущен")
            else:
                raise RuntimeError("конфликтующий init допущен")
        if args.profile == "multimaster":
            repo = Path(__file__).resolve().parents[2]
            helper = repo / "tests/integration/reconcile.py"
            if not helper.exists():
                helper = repo / "tests/integration/reconcile.py"
            spec = importlib.util.spec_from_file_location("reconcile", helper)
            reconcile = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(reconcile)
            configs_runtime = [Path(c.parent / "state/initialization/config.json") for c in configs]
            internal = [json.loads(c.read_text()) for c in configs_runtime]
            def admin(i, action, *values):
                return json.loads(sp.check_output(["runuser", "-u", user, "--", ctl, "cluster", action,
                                                  configs_runtime[i-1], *map(str, values)], text=True, timeout=40))
            def wait_all():
                deadline = time.monotonic() + 150
                while time.monotonic() < deadline:
                    statuses = [sp.run(["runuser", "-u", user, "--", ctl, "cluster", "readiness", c],
                                       capture_output=True, timeout=5) for c in configs_runtime]
                    if all(status.returncode == 0 for status in statuses):
                        return
                    time.sleep(.25)
                raise RuntimeError("READY не достигнута")
            def sql(i, text, physical=False):
                cfg = internal[i-1]
                state = Path(cfg["state_dir"])
                host = str(Path(cfg["ipc_dir"]) / str(i)) if physical else "127.0.0.1"
                role = "mmdb_apply_worker" if physical else "mmdb_user"
                return sp.check_output(["runuser", "-u", user, "--", "env", f"PGPASSFILE={state}/client.pgpass",
                                        "PGSSLMODE=require" if not physical else "PGSSLMODE=disable",
                                        prefix / "pg/bin/psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                                        "-h", host, "-p", str(cfg["members"][i-1]["port"]),
                                        "-U", role, "-d", "probe", "-f", "-"], input=text + "\n", text=True, timeout=60).strip()
            wait_all()
            old = admin(1, "status")["Global"]["RequiredWatermark"]
            assert all(sql(i, "SELECT id,amount,token FROM accounts ORDER BY id", True) == "" for i in (1,2,3))
            expected = {}
            def ordinary(i, key):
                wait_all()
                token = str(uuid.uuid4())
                amount = i
                out = sql(i, f"BEGIN;\nINSERT INTO accounts(id,shard,amount,token) VALUES({key},1,{amount},'{token}');\nCOMMIT;")
                assert out.splitlines()[-1] == "COMMIT", out
                expected[key] = (amount,token,i)
            for i in (1,2,3):
                ordinary(i, 100+i)
            # Штатный restart всех runtime; повторный init не выполняется.
            for i, worker in enumerate(workers, 1):
                admin(i, "stop")
                assert worker.wait(timeout=45) == 0
            workers.clear()
            def start_member(i):
                config=configs[i-1]
                with (config.parent/"runtime.log").open("a") as log:
                    return sp.Popen(["runuser","-u",user,"--",ctl,"operate",config],stdout=log,stderr=log)
            workers.append(start_member(1))
            deadline=time.monotonic()+70
            while time.monotonic()<deadline:
                result=sp.run(["runuser","-u",user,"--",ctl,"cluster","readiness",configs_runtime[0]],
                              capture_output=True,text=True,timeout=5)
                if result.returncode==2:
                    evidence=json.loads(result.stdout)
                    if evidence["runtime_initialized"] and not evidence["quorum"] and evidence["members"]:
                        print("I26 no quorum:",json.dumps(evidence),flush=True)
                        break
                assert workers[0].poll() is None
                time.sleep(.25)
            else:
                raise RuntimeError("не достигнута граница no quorum")
            workers.extend([start_member(2),start_member(3)])
            wait_all()
            assert workers[0].poll() is None
            print("I25/I26/I27 sequential restart and quorum restoration PASS",flush=True)
            ordinary(2, 104)
            def verify_effects(label):
                wait_all()
                actual = "\n".join(f"{key}|{v[0]}|{v[1]}" for key,v in sorted(expected.items()))
                for i in (1,2,3):
                    assert sql(i, "SELECT id,amount,token FROM accounts ORDER BY id", True) == actual
                deadline=time.monotonic()+35
                while True:
                    try:
                        admin(1,"compact-state",1)
                        break
                    except sp.SubprocessError:
                        if time.monotonic()>=deadline:
                            raise
                        time.sleep(.25)
                state = Path(internal[0]["state_dir"]) / "1"
                image = reconcile.snapshot(lambda name: (state/name).read_bytes())
                records, archived = reconcile.ordered_records(image, old, lambda name: (state/name).read_bytes())
                assert len(records) == len(expected)
                seen = set()
                for row in records.values():
                    assert row["Decision"] == "COMMIT" and row["FullTransactionID"] > 2
                    origin = row["Grant"]["Origin"]
                    binding = row["SplitFloor"]
                    generation = origin["Generation"].encode()
                    header = b"MWS\x01" + row["ID"].encode() + struct.pack(">5Q", binding["CaptureGrant"],
                        origin["Member"], origin["Epoch"], row["FullTransactionID"], binding["ExecutionFloor"]) + bytes([len(generation)]) + generation + struct.pack(">H", 1)
                    matches = []
                    for key, (amount, token, member) in expected.items():
                        candidate = header + b"\x01" + reconcile.SCHEMA + b"\x01" + reconcile.row_bytes(key, amount, token)
                        if member == origin["Member"] and hashlib.sha256(candidate).digest() == bytes(row["Fingerprint"]):
                            if row.get("Material") is not None:
                                assert base64.b64decode(row["Material"]) == candidate
                            else:
                                assert row.get("RetiredMaterial") and row["Sequence"] in archived
                            matches.append(key)
                    assert len(matches) == 1 and matches[0] not in seen
                    seen.add(matches[0])
                    print(json.dumps({"position": row["Sequence"], "decision_index": row["DecisionIndex"],
                                      "original_xid": row["FullTransactionID"], "member": origin["Member"],
                                      "digest": bytes(row["Fingerprint"]).hex()}), flush=True)
                assert seen == set(expected)
                print(f"{label}: {len(expected)} ordinary COMMIT и exact canonical MWS", flush=True)
            verify_effects("I24/I30/I31/I33/I36 PASS")
            if args.recovery:
                wait_all()
                before=next(m["Recovery"]["Local"]["Generation"] for m in admin(3,"status")["Members"]
                            if m["Member"]["id"]==3)
                admin(3,"stop")
                assert workers[2].wait(timeout=45)==0
                data=Path(internal[2]["state_dir"])/"3/data"
                data.rename(data.with_name("data-lost-preserved"))
                workers[2]=start_member(3)
                wait_all()
                after=next(m["Recovery"]["Local"]["Generation"] for m in admin(3,"status")["Members"]
                           if m["Member"]["id"]==3)
                assert before!=after,(before,after)
                ordinary(3,105)
                print("I28 recovered PGDATA:",before,after,flush=True)
            if args.retention:
                initial_archive=admin(1,"retention-status")["ArchiveThrough"]
                for key in range(1000,1066):
                    ordinary(1+(key%3),key)
                deadline=time.monotonic()+100
                while time.monotonic()<deadline:
                    archive=admin(1,"retention-status")
                    if archive["ArchiveThrough"]>initial_archive:
                        print("I32 automatic retention:",archive["ArchiveThrough"],flush=True)
                        break
                    time.sleep(.25)
                else:
                    raise RuntimeError("automatic retention не достигнута")
                ordinary(2,106)
            if args.recovery or args.retention:
                verify_effects("Дополнительная exact reconciliation PASS")

    finally:
        for process in workers + processes:
            if process.poll() is None:
                process.terminate()
        for process in workers + processes:
            try:
                process.wait(timeout=45)
            except sp.TimeoutExpired:
                process.kill()
                process.wait()
        shutil.rmtree(runtime)

if __name__ == "__main__":
    main()
