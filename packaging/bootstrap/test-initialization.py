#!/usr/bin/env python3
"""Изолированная проверка пользовательского init через реальные SSH и PostgreSQL."""
import urllib.request
import argparse
import concurrent.futures
import importlib.util
import base64
import hashlib
import struct
import socket
import ssl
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

def issue_infrastructure_fixture(root, nodes, suffix, rsa=False):
    """Тестовая root/intermediate PKI без URI, с общим DNS alias."""
    root.mkdir(mode=0o700)

    def openssl(*argv):
        sp.run(["openssl", *argv], cwd=root, check=True, stdout=sp.DEVNULL)

    openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:secp384r1",
            "-sha384", "-noenc", "-days", "30", "-keyout", "ca.key", "-out", "ca.pem",
            "-subj", "/CN=MMDB test root", "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    openssl("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:secp384r1",
            "-noenc", "-keyout", "intermediate.key", "-out", "intermediate.csr",
            "-subj", "/CN=MMDB test intermediate")
    (root/"intermediate.cnf").write_text("basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,keyCertSign,cRLSign\n")
    openssl("x509", "-req", "-sha384", "-in", "intermediate.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-set_serial", "100", "-days", "30", "-extfile", "intermediate.cnf", "-out", "intermediate.pem")
    for i, ip in enumerate([*nodes, "127.0.0.14", "127.0.0.99"], 1):
        node = root/f"node-{i}"
        node.mkdir()
        dns = f"{ip}.{suffix}" if suffix else f"node-{i}.example.test"
        ext = f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment,keyAgreement\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:{dns},DNS:service.example.test,DNS:alias-{i}.example.test,IP:{ip}\n"
        (node/"extensions.cnf").write_text(ext)
        key = ["rsa:3072"] if rsa else ["ec","-pkeyopt","ec_paramgen_curve:secp384r1"]
        openssl("req","-new","-newkey",*key,"-noenc","-keyout",node/"node.key","-out",node/"node.csr","-subj",f"/CN={dns}")
        openssl("x509","-req","-sha384","-in",node/"node.csr","-CA","intermediate.pem","-CAkey","intermediate.key",
                "-set_serial",str(i),"-days","14","-extfile",node/"extensions.cnf","-out",node/"leaf.pem")
        (node/"node.pem").write_bytes((node/"leaf.pem").read_bytes()+(root/"intermediate.pem").read_bytes())
        shutil.copyfile(root/"ca.pem",node/"ca.pem")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--port", type=int, default=59100)
    parser.add_argument("--profile", default="multimaster")
    parser.add_argument("--fqdn-suffix", help="DNS suffix, реально разрешающий IP каждого fixture узла")
    parser.add_argument("--initiator",type=int,choices=(1,2,3),default=1)
    parser.add_argument("--no-ssh-path", action="store_true", help="Изолированный PATH без SSH executables для native fixture")
    parser.add_argument("--native", action="store_true", help="Реальный native mTLS, предоставленная PKI, без SSH")
    parser.add_argument("--direct", action="store_true", help="Отдельные реальные agent processes без сетевого SSH")
    parser.add_argument("--interrupt", action="store_true", help="Потеря ответа bootstrap и archive-retire через тестовый транспорт")
    parser.add_argument("--existing-certs", action="store_true", help="Предварительно предоставленная infrastructure PKI")
    parser.add_argument("--replacement", action="store_true", help="Native replacement с заранее выданной identity")
    parser.add_argument("--replacement-unavailable", action="store_true", help="Потеря PGDATA и GCS старого voter в отдельном fixture")
    parser.add_argument("--replacement-interrupt", action="store_true", help="Restart surviving voters при действующем replacement lease")
    parser.add_argument("--recovery", action="store_true", help="Потеря PGDATA после инициализации в отдельном fixture")
    parser.add_argument("--observability", action="store_true", help="Проверка локальных метрик на реальном кластере")
    parser.add_argument("--retention", action="store_true", help="Ограниченный ordinary workload до automatic retention")
    parser.add_argument("--prestop-order", choices=["1,3,2"], help="Порядок трёх остановок перед восстановлением и заменой")
    parser.add_argument("--prestop", action="store_true", help="Конкурентные согласованные остановки и возврат")
    parser.add_argument("--prestop-recovery", action="store_true", help="S1 после согласованной остановки с сохранением прежнего PGDATA")
    parser.add_argument("--upgrade-prefix", type=Path, help="Действительный второй RPM prefix")
    parser.add_argument("--upgrade-manager-prefix", type=Path, help="Установленный управляющий CLI для обоих направлений")
    parser.add_argument("--upgrade-rollback", action="store_true")
    parser.add_argument("--upgrade-extended", action="store_true", help="Дополнительные process-level checkpoints")
    parser.add_argument("--qualify-upgrade-pair", action="store_true", help="Диагностический контроль точной пары RPM")
    parser.add_argument("--qualify-candidate-controller", help="SHA256 фактически собранного controller 0.10")
    parser.add_argument("--closure-recovery", action="store_true")
    parser.add_argument("--closure-commits", type=int, default=64)
    parser.add_argument("--closure-interrupt", action="store_true", help="Сохранение exceptional lease после остановки PostgreSQL и exact retry")
    parser.add_argument("--closure-boundaries", action="store_true", help="Actual active backend и потеря ответа closure")
    parser.add_argument("--closure-wait-timeout", action="store_true", help="Прерванное ожидание после service stop, затем штатный startup")
    parser.add_argument("--ordinary-commits", type=int, default=0, help="Серия без fault injection на одном кластере")
    parser.add_argument("--closure-prewarm", type=int, default=59)
    parser.add_argument("--infrastructure-pki", choices=("p384", "rsa"))
    parser.add_argument("--admission-cancel",action="store_true",help="Проверить statement_timeout при двух занятых доменах")
    args = parser.parse_args()
    if args.infrastructure_pki:
        assert args.native and args.existing_certs
    if args.prestop_order:
        assert args.prestop_recovery and args.recovery and args.replacement
    if args.prestop_recovery:
        assert args.prestop, "planned S1 требует pre-stop fixture"
    if args.replacement_unavailable or args.replacement_interrupt:
        assert args.replacement, "fault control требует replacement"
    if args.native:
        assert not args.direct and args.existing_certs, "native fixture требует supplied PKI"
    prefix = args.prefix.resolve()
    root = args.work.resolve()
    root.mkdir(mode=0o755)
    if args.closure_recovery:
        fault = root / "closure-fault"
        fault.mkdir(mode=0o755)
        shutil.chown(fault, user="nobody", group="nobody")
        os.environ["MMDB_TEST_RESTART_CLOSE_REPLY_DROP"] = str(fault)
        if args.closure_boundaries:
            closure_fault=root/"closure-response-fault";closure_fault.mkdir(mode=0o755)
            shutil.chown(closure_fault,user="nobody",group="nobody")
            os.environ["MMDB_TEST_CLOSURE_REPLY_DROP"]=str(closure_fault)
    if args.no_ssh_path:
        assert args.native
        tools = root / "native-path"
        tools.mkdir(mode=0o755)
        for name in ("openssl", "ip", "runuser", "ps", "readlink", "id", "sh", "bash", "env", "cat", "stat", "cp", "mkdir", "chmod", "rm", "ls", "basename", "dirname"):
            target = shutil.which(name)
            if target:
                (tools/name).symlink_to(target)
        os.environ["PATH"] = str(tools)
        assert not any(shutil.which(name) for name in ("ssh","sshd","scp","sftp","ssh-keygen"))
        assert sp.run(["runuser","-u","nobody","--","sh","-c","command -v ssh"],capture_output=True).returncode != 0
        print("T01/T02 diagnostic PATH без SSH executables",flush=True)
    ctl = prefix / "bin/mmdbctl"
    user = "nobody"
    nodes = [f"127.0.0.{i}" for i in (11, 12, 13)]
    if args.infrastructure_pki:
        issue_infrastructure_fixture(root/"infra-pki", nodes, args.fqdn_suffix, args.infrastructure_pki == "rsa")
    elif args.existing_certs:
        helper = Path(__file__).resolve().parents[1] / "rpm/prepare-three-nodes.py"
        sp.run([sys.executable, helper, root / "infra-pki", "mmdb-infra-test", *nodes], check=True)
    private = root / "ssh"
    private.mkdir(mode=0o700)
    key = private / "operator"
    if not args.native:
        sp.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
        os.chmod(key, 0o600)
    known = private / "known_hosts"
    sshconf = private / "ssh_config"
    conf = []
    workers = []
    configs = []
    processes = []
    if not args.native:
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
                peer_port=args.port, postgres_port=args.port+10, management_port=args.port+30, ssh_config=str(sshconf))))
            if args.infrastructure_pki:
                value = json.loads(config.read_text())
                value["bootstrap_peers"] = {ip: f"{ip}.{args.fqdn_suffix}" if args.fqdn_suffix else ip for ip in nodes}
                value["replacement_addresses"] = ["127.0.0.14"]
                config.write_text(json.dumps(value))
            if args.observability:
                value = json.loads(config.read_text())
                value["metrics"] = {"enabled": True, "listen_address": node, "port": args.port+40}
                config.write_text(json.dumps(value))
            os.chmod(config, 0o644)
            configs.append(config)
            if not args.native:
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
        if not args.native:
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
        local_http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        def scrape(i, path="diagnostics"):
            with local_http.open(f"http://{nodes[i-1]}:{args.port+40}/{path}", timeout=4) as response:
                return json.load(response)["values"] if path == "diagnostics" else response.read().decode()
        if args.observability:
            for i in (1, 2, 3):
                state = scrape(i)
                assert state["mmdb_runtime_up"] == 1 and state["mmdb_postgres_up"] == 0
                assert "mmdb_release_position" not in state and "mmdb_cluster_quorum" not in state
            print("O01/O05/O24 WAITING_FOR_INIT local metrics PASS", flush=True)
        if args.native:
            # Реальные TLS сессии, отрицательные запросы до любого durable plan.
            def native_request(pki, address, payload):
                ctx=ssl.create_default_context(cafile=str(pki/"ca.crt"))
                ctx.load_cert_chain(str(pki/"node.crt"),str(pki/"node.key"))
                with socket.create_connection((address,args.port+30),timeout=10) as raw:
                    with ctx.wrap_socket(raw,server_hostname=address) as conn:
                        conn.sendall(json.dumps(payload).encode()+b"\n")
                        return json.loads(conn.makefile("rb").readline())
            pki=configs[0].parent/"pki"
            wrong=dict(nodes=nodes,request=dict(action="create",nodes=nodes,cluster="other-cluster",generated=False))
            assert "error" in native_request(pki,nodes[0],wrong)
            print("T11 foreign cluster identity rejected PASS",flush=True)
            wrong=dict(nodes=[nodes[0],nodes[1],"127.0.0.99"],request=dict(action="probe",nodes=nodes,generated=False))
            assert "error" in native_request(configs[2].parent/"pki",nodes[0],wrong)
            print("T10 incorrect peer SAN rejected PASS",flush=True)
            missing=root/"missing-pki.json"
            bad=json.loads(configs[0].read_text())
            bad["pki_root"]=str(root/"missing")
            missing.write_text(json.dumps(bad))
            result=sp.run([ctl,"init",*nodes,"--config",missing,"--json"],capture_output=True,text=True,timeout=20)
            assert result.returncode!=0 and "PKI" in result.stdout
            assert not any((c.parent/"state/initialization/plan.json").exists() for c in configs)
            print("T12 missing PKI rejected before reservation PASS",flush=True)
            if args.no_ssh_path:
                result=sp.run([ctl,"init",*nodes,"--generate-certs","--dry-run","--config",configs[0],"--json"],capture_output=True,text=True,timeout=20)
                assert result.returncode!=0 and "openssh-clients" in result.stdout
                print("T15 optional SSH dependency diagnostic PASS",flush=True)
            badpki=root/"bad-pki"
            badpki.mkdir()
            for item in pki.iterdir():
                shutil.copyfile(item,badpki/item.name)
            (badpki/"node.crt").write_text("invalid certificate")
            try:
                native_request(badpki,nodes[0],wrong)
            except ssl.SSLError:
                print("T07 invalid certificate rejected PASS",flush=True)
            else:
                raise RuntimeError("принят повреждённый certificate")
            shutil.copyfile(pki/"node.crt",badpki/"node.crt")
            sp.run(["openssl","req","-x509","-newkey","ed25519","-noenc","-days","1","-keyout",badpki/"other.key","-out",badpki/"ca.crt","-subj","/CN=Unrelated CA"],check=True,stdout=sp.DEVNULL,stderr=sp.DEVNULL)
            try:
                native_request(badpki,nodes[0],wrong)
            except ssl.SSLError:
                print("T09 incorrect CA rejected PASS",flush=True)
            else:
                raise RuntimeError("принят неверный CA")
            shutil.copyfile(pki/"ca.crt",badpki/"ca.crt")
            ca=root/"infra-pki"
            sp.run(["openssl","x509","-req","-in",ca/"node-1/node.csr","-CA",ca/"ca.pem","-CAkey",ca/"ca.key","-set_serial","999","-days","0","-extfile",ca/"node-1/extensions.cnf","-out",badpki/"node.crt"],check=True,stdout=sp.DEVNULL,stderr=sp.DEVNULL)
            if sp.run(["openssl","x509","-in",badpki/"node.crt","-checkend","0","-noout"],capture_output=True).returncode != 0:
                try:
                    native_request(badpki,nodes[0],dict(nodes=nodes,request=dict(action="probe",nodes=nodes,generated=False)))
                except (ssl.SSLError, ValueError, OSError):
                    print("T08 expired client rejected PASS",flush=True)
                else:
                    raise RuntimeError("принят просроченный client certificate")
            ctx=ssl.create_default_context(cafile=str(pki/"ca.crt"))
            ctx.load_cert_chain(str(pki/"node.crt"),str(pki/"node.key"))
            with socket.create_connection((nodes[0],args.port+30),timeout=10) as raw:
                with ctx.wrap_socket(raw,server_hostname=nodes[0]) as conn:
                    conn.sendall(b'{"nodes":')
            print("T13 partial management request disconnected",flush=True)
            if args.infrastructure_pki:
                outsider = root/"outside-policy"
                outsider.mkdir(mode=0o700)
                for src,dst in (("ca.pem","ca.crt"),("node.pem","node.crt"),("node.key","node.key")):
                    shutil.copyfile(root/"infra-pki"/"node-5"/src, outsider/dst)
                forbidden = native_request(outsider,nodes[0],dict(nodes=nodes,request=dict(action="probe",nodes=nodes,generated=False)))
                assert "PEER_NOT_AUTHORIZED" in forbidden.get("error",""),forbidden
                assert not any((c.parent/"state/initialization/plan.json").exists() for c in configs)
                print("TLS19/TLS20 same CA outside the configured policy rejected",flush=True)


        started = time.monotonic()
        selection = [] if args.existing_certs else ["--generate-certs"]
        if args.profile != "sequential":
            selection += ["--profile", args.profile]
        hosts = [f"{node}.{args.fqdn_suffix}" for node in nodes] if args.fqdn_suffix else nodes
        if args.fqdn_suffix:
            assert all({x[4][0] for x in socket.getaddrinfo(host,None,socket.AF_INET)} == {node} for host,node in zip(hosts,nodes))
        command = [ctl, "init", *hosts, *selection, "--config", configs[args.initiator-1]]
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
            class DirectNative(Direct):
                def __init__(self, config, generated=False):
                    super().__init__(config)
            module.SSH = Direct
            module.Native = DirectNative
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
        if args.fqdn_suffix:
            print("T05 FQDN actual DNS resolution PASS",flush=True)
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
            active_members = [1,2,3]
            def wait_all(members=None):
                deadline = time.monotonic() + 150
                while time.monotonic() < deadline:
                    statuses = [sp.run(["runuser", "-u", user, "--", ctl, "cluster", "readiness", c],
                                       capture_output=True, timeout=5) for c in [configs_runtime[i-1] for i in (members or active_members)]]
                    if all(status.returncode == 0 for status in statuses):
                        return
                    time.sleep(.25)
                raise RuntimeError("READY не достигнута")
            def sql_argv(i, physical=False):
                cfg = internal[i-1]
                state = Path(cfg["state_dir"])
                host = str(Path(cfg["ipc_dir"]) / str(i)) if physical else "127.0.0.1"
                role = "mmdb_apply_worker" if physical else "mmdb_user"
                return ["runuser", "-u", user, "--", "env", f"PGPASSFILE={state}/client.pgpass",
                        "PGSSLMODE=require" if not physical else "PGSSLMODE=disable",
                        prefix / "pg/bin/psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", host,
                        "-p", str(cfg["node"].get("learner_port") or cfg["members"][i-1]["port"]),
                        "-U", role, "-d", "probe", "-f", "-"]
            def sql(i, text, physical=False):
                return sp.check_output(sql_argv(i,physical),input=text+"\n",text=True,timeout=60).strip()
            wait_all()
            old = admin(1, "status")["Global"]["RequiredWatermark"]
            assert all(sql(i, "SELECT id,amount,token FROM accounts ORDER BY id", True) == "" for i in (1,2,3))
            expected = {}
            confirmed = set()
            unknown = set()
            refused = set()
            def ordinary(i, key, members=None):
                wait_all(members)
                token = str(uuid.uuid4())
                amount = i
                reading = "SELECT amount FROM accounts WHERE id=101;\n" if args.ordinary_commits and key % 5 == 0 else ""
                statement = f"BEGIN;\n{reading}INSERT INTO accounts(id,shard,amount,token) VALUES({key},1,{amount},'{token}');\nCOMMIT;"
                if args.closure_recovery or args.ordinary_commits or args.qualify_upgrade_pair or args.infrastructure_pki:
                    started = time.monotonic()
                    attempt = sp.run(sql_argv(i)+["-v", "VERBOSITY=verbose"], input=statement+"\n",
                                     text=True, capture_output=True, timeout=60)
                    if attempt.returncode != 0:
                        # Единственная попытка SQL. Для UNKNOWN продолжаем
                        # измерение только после сверки точного эффекта на
                        # всех доступных участниках. Итоговый MWS lookup ниже.
                        print("ordinary unexpected outcome",json.dumps({"key":key,"member":i,
                              "token":token,"seconds":time.monotonic()-started,"completed_monotonic":time.monotonic(),"stderr":attempt.stderr,"stdout":attempt.stdout}),flush=True)
                        if "40003:" not in attempt.stderr:
                            if args.ordinary_commits and any(code+":" in attempt.stderr for code in ("57P03","40001","23505")):
                                wait_all(members)
                                assert all(sql(v,f"SELECT id FROM accounts WHERE id={key}",True)=="" for v in (members or active_members))
                                refused.add(key)
                                print("ordinary refused, physical effect absent",key,flush=True)
                                return False
                            raise RuntimeError(f"ordinary COMMIT failed at key {key}")
                        deadline = time.monotonic() + 90
                        while time.monotonic() < deadline:
                            try:
                                if all(sql(v, f"SELECT amount,token FROM accounts WHERE id={key}", True) == f"{amount}|{token}"
                                       for v in (members or active_members)):
                                    break
                            except sp.SubprocessError:
                                pass
                            time.sleep(.5)
                        else:
                            raise RuntimeError(f"UNKNOWN без полного применённого эффекта: {key}")
                        unknown.add(key)
                        expected[key] = (amount,token,i)
                        print("ordinary UNKNOWN reconciled physical effect",key,flush=True)
                        return False
                    out = attempt.stdout.strip()
                    print("ordinary confirmed",json.dumps({"key":key,"member":i,"token":token,"seconds":time.monotonic()-started,"completed_monotonic":time.monotonic()}),flush=True)
                else:
                    out = sql(i, statement)
                assert out.splitlines()[-1] == "COMMIT", out
                confirmed.add(key)
                expected[key] = (amount,token,i)
                return True
            if args.observability:
                def counter(i, expression):
                    return float(next(line.split()[-1] for line in scrape(i,"metrics").splitlines()
                                      if line.startswith(expression+" ")))
                before = [counter(i,'mmdb_transaction_decisions_total{decision="commit"}') for i in (1,2,3)]
                certification_before = [counter(i,'mmdb_certification_attempts_total{result="pass"}') for i in (1,2,3)]
                ack_before = [counter(i,'mmdb_transaction_completion_total{result="written"}') for i in (1,2,3)]
            for i in (1,2,3):
                ordinary(i, 100+i)
            if args.admission_cancel:
                wait_all()
                holders = []
                try:
                    for key in (101,102):
                        held = sp.Popen(sql_argv(1),stdin=sp.PIPE,stdout=sp.PIPE,text=True,bufsize=1)
                        holders.append(held)
                        held.stdin.write(f"BEGIN;\nUPDATE accounts SET amount=amount+1 WHERE id={key};\n")
                        held.stdin.flush()
                        assert [held.stdout.readline().strip(),held.stdout.readline().strip()]==["BEGIN","UPDATE 1"]
                    argv = sql_argv(1)
                    argv.insert(argv.index("env")+1,"PGOPTIONS=-c statement_timeout=650")
                    result = sp.run(argv+["-v","VERBOSITY=verbose"],text=True,capture_output=True,
                                    input="BEGIN;\nUPDATE accounts SET amount=amount+1 WHERE id=103;\nCOMMIT;\n",timeout=10)
                    assert result.returncode and "57014" in result.stderr, result.stderr
                finally:
                    for held in holders:
                        held.communicate("ROLLBACK;\n",timeout=10)
                        assert held.returncode==0
                wait_all()
                assert admin(1,"status")["Global"]["RequiredWatermark"] == old+3
                print("Admission statement_timeout before execution PASS",flush=True)
            if args.observability:
                wait_all()
                target = admin(1,"status")["Global"]["RequiredWatermark"]
                deadline = time.monotonic()+15
                while time.monotonic()<deadline:
                    snapshots = [scrape(i) for i in (1,2,3)]
                    if all(m.get("mmdb_release_position")==target and m.get("mmdb_cluster_quorum")==1 for m in snapshots):
                        break
                    time.sleep(.25)
                else:
                    raise RuntimeError("metrics RELEASE или quorum не совпали с authoritative наблюдением")
                for i in (1,2,3):
                    assert counter(i,'mmdb_transaction_decisions_total{decision="commit"}')-before[i-1] == 3
                    assert counter(i,'mmdb_certification_attempts_total{result="pass"}')-certification_before[i-1] == 3
                    assert counter(i,'mmdb_transaction_completion_total{result="written"}')-ack_before[i-1] == int(100+i in confirmed)
                    assert "pgpass" not in scrape(i,"metrics") and "BEGIN PRIVATE KEY" not in scrape(i,"metrics")
                (root/"observability.json").write_text(json.dumps({"release":target,"nodes":snapshots},indent=2))
                print("O09/O28/O29 exact metrics and authoritative RELEASE PASS",target,flush=True)

            # Штатный restart всех runtime; повторный init не выполняется.
            for i, worker in enumerate(workers, 1):
                admin(i, "stop")
                assert worker.wait(timeout=45) == 0
            workers.clear()
            def start_member(i):
                config=configs[i-1]
                with (config.parent/f"runtime-{time.time_ns()}.log").open("x") as log:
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
                        if args.observability:
                            q_deadline = time.monotonic()+3
                            while time.monotonic() < q_deadline:
                                sample = scrape(1)
                                if sample.get("mmdb_cluster_quorum") == 0:
                                    break
                                time.sleep(.1)
                            else:
                                raise RuntimeError("экспортёр не отразил authoritative отказ quorum")
                            assert sample["mmdb_runtime_up"]==1
                            assert counter(1,'mmdb_transaction_completion_total{result="written"}')==0
                            print("O06/O21/O22 process restart, no quorum and reset PASS",flush=True)
                        if args.prestop:
                            denied = sp.run([ctl,"prepare-stop","--config",configs[0],"--json"],capture_output=True,text=True,timeout=30)
                            assert denied.returncode != 0 and not json.loads(denied.stdout)["allowed"], denied.stdout
                            print("P04 no quorum refusal:",denied.stdout,flush=True)
                        if args.native:
                            observed=native_request(configs[0].parent/"pki",nodes[0],dict(nodes=[],request=dict(action="observe")))
                            assert observed["result"] == {"process_running":True,"authoritative":False}
                            print("T17 management liveness without quorum PASS",flush=True)
                        break
                assert workers[0].poll() is None
                time.sleep(.25)
            else:
                raise RuntimeError("не достигнута граница no quorum")
            workers.extend([start_member(2),start_member(3)])
            wait_all()
            assert workers[0].poll() is None
            print("I25/I26/I27 sequential restart and quorum restoration PASS",flush=True)
            if args.infrastructure_pki:
                i = 3
                pki = configs[i-1].parent/"pki"
                ca = root/"infra-pki"
                spec = ca/f"node-{i}"/"extensions.cnf"
                with tempfile.TemporaryDirectory(dir=root, prefix="rotation-") as temp:
                    tmp = Path(temp)
                    for new_key in (False, True):
                        before = hashlib.sha256((pki/"node.key").read_bytes()).digest()
                        admin(i,"stop")
                        assert workers[i-1].wait(timeout=45)==0
                        key = tmp/"new.key" if new_key else pki/"node.key"
                        if new_key:
                            sp.run(["openssl","genpkey","-algorithm","EC","-pkeyopt","ec_paramgen_curve:secp384r1","-out",key],check=True)
                        csr, leaf = tmp/"node.csr", tmp/"leaf.pem"
                        sp.run(["openssl","req","-new","-key",key,"-subj","/CN=rotated.example.test","-out",csr],check=True)
                        sp.run(["openssl","x509","-req","-sha384","-in",csr,"-CA",ca/"intermediate.pem","-CAkey",ca/"intermediate.key",
                                "-set_serial","102" if new_key else "101","-days","14","-extfile",spec,"-out",leaf],check=True)
                        staged = tmp/"node.crt"
                        staged.write_bytes(leaf.read_bytes()+(ca/"intermediate.pem").read_bytes())
                        for path,name in ([(staged,"node.crt"),(key,"node.key")] if new_key else [(staged,"node.crt")]):
                            shutil.chown(path,user=user,group=user)
                            path.chmod(0o600)
                            os.replace(path,pki/name)
                        assert (hashlib.sha256((pki/"node.key").read_bytes()).digest()!=before) == new_key
                        workers[i-1]=start_member(i)
                        wait_all()
                        ordinary(i, 141 if new_key else 140)
                        print("TLS13 key rotation PASS" if new_key else "TLS12 certificate rotation PASS",flush=True)
            ordinary(2, 104)
            def verify_effects(label):
                wait_all()
                actual = "\n".join(f"{key}|{v[0]}|{v[1]}" for key,v in sorted(expected.items()))
                for i in active_members:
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
                commits = [row for row in records.values() if row["Decision"] == "COMMIT"]
                aborts = [row for row in records.values() if row["Decision"] == "ABORT"]
                assert len(records) == len(commits)+len(aborts) and len(commits)==len(expected)
                assert all(not row.get("Material") for row in aborts)
                if not args.ordinary_commits: assert not aborts
                seen = set()
                for row in commits:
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
                print(f"{label}: {len(expected)} agreed COMMIT и exact canonical MWS", flush=True)
                if args.closure_recovery or args.ordinary_commits or args.qualify_upgrade_pair or args.infrastructure_pki:
                    print("closure workload accounting",json.dumps({"agreed":len(expected),
                          "confirmed":len(confirmed),"unknown":len(unknown),"refused":len(refused),"ordered_aborts":len(aborts)}),flush=True)
            verify_effects("I24/I30/I31/I33/I36 PASS")
            if args.closure_recovery:
                sys.path.insert(0,str(prefix / "libexec"))
                import initialize as init_module
                import managed_recovery
                initial_archive=admin(1,"retention-status")["ArchiveThrough"]
                for key in range(1000,1000+args.closure_prewarm):
                    ordinary(1+(key%3),key)
                target=2
                if args.closure_boundaries:
                    with sp.Popen(sql_argv(target),stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE,text=True,bufsize=1) as active:
                        active.stdin.write(f"BEGIN;\nINSERT INTO accounts(id,shard,amount,token) VALUES(99998,1,2,'{uuid.uuid4()}');\n")
                        active.stdin.flush()
                        assert [active.stdout.readline().strip(),active.stdout.readline().strip()]==["BEGIN","INSERT 0 1"]
                        try:
                            evidence=admin(target,"recovery-status",target)
                            assert evidence["Allocations"] and evidence["ClientActive"] and not evidence["SafeToRecover"],evidence
                            denied=admin(target,"recovery-repair",target)
                            assert denied["Allocations"] and not denied["SafeToRecover"] and not denied["Lease"],denied
                            print("C18 original backend holds locks: recovery refusal",json.dumps(denied),flush=True)
                        finally:
                            active.stdin.write("ROLLBACK;\n");active.stdin.flush();active.stdin.close()
                            assert active.wait(timeout=20)==0,active.stderr.read()
                    wait_all()
                    (closure_fault/str(target)).touch()
                    ordinary(target,1999)
                    deadline=time.monotonic()+60
                    while time.monotonic()<deadline:
                        if not (closure_fault/str(target)).exists():
                            status=admin(target,"recovery-status",target)
                            traces=[json.loads(line) for logfile in configs[target-1].parent.glob("runtime*.log") for line in logfile.read_text().splitlines() if "closure_reply_dropped" in line]
                            if status["State"]=="NONE" and traces:break
                        time.sleep(.5)
                    else:raise RuntimeError("closure exact retry not observed")
                    closed=[json.loads(line) for logfile in configs[target-1].parent.glob("runtime*.log") for line in logfile.read_text().splitlines() if "execution_closed_after_abort" in line]
                    assert any(c["allocation"]==traces[-1]["allocation"] for c in closed),traces
                    print("C03 exact retry after lost closure response",json.dumps(traces),flush=True)
                token=str(uuid.uuid4())
                key=2000
                (fault / str(target)).touch()
                damaged=sp.run(sql_argv(target)+["-v","VERBOSITY=verbose"],
                    input=f"BEGIN;\nINSERT INTO accounts(id,shard,amount,token) VALUES({key},1,{target},'{token}');\nCOMMIT;\n",
                    text=True,capture_output=True,timeout=60)
                assert damaged.returncode!=0 and not (fault / str(target)).exists(), damaged
                print("C05/C07 lost applied Decide response:",damaged.stderr,flush=True)
                expected[key]=(target,token,target)
                unknown.add(key)
                deadline=time.monotonic()+120
                while time.monotonic()<deadline:
                    try:
                        observed=admin(target,"recovery-status",target)
                        if observed["SafeToRecover"]: break
                    except sp.SubprocessError: pass
                    time.sleep(.5)
                else: raise RuntimeError("restart-close applicable evidence не достигнуто")
                assert len(observed["Allocations"])==1
                allocation=observed["Allocations"][0]
                assert allocation["Outcome"]["Decision"]=="COMMIT" and allocation["Outcome"]["Released"]
                assert allocation["State"]=="RELEASED_CLOSURE_PENDING"
                before=admin(1,"retention-status")
                assert before["ActiveTransaction"], before
                print("C05/C07/C21 unresolved allocation",json.dumps(observed),flush=True)
                if args.closure_boundaries:
                    # Изолированный fault: потеря quorum при exact open allocation.
                    for i in (1,3):
                        admin(i,"stop")
                        assert workers[i-1].wait(timeout=45)==0
                    blocked=sp.run([ctl,"recovery","repair","--config",configs[target-1],"--json"],capture_output=True,text=True,timeout=45)
                    assert blocked.returncode!=0 and not json.loads(blocked.stdout).get("safe_to_recover",False),blocked
                    print("C19 outstanding allocation without quorum",blocked.stdout,flush=True)
                    for i in (1,3):workers[i-1]=start_member(i)
                    wait_all()
                    deadline=time.monotonic()+120
                    while time.monotonic()<deadline:
                        restored=admin(target,"recovery-status",target)
                        if restored["SafeToRecover"]:break
                        time.sleep(.5)
                    else:raise RuntimeError("recovery authority not restored")
                    assert restored["Allocations"][0]["Token"]==allocation["Token"]
                    print("C20 quorum restored with exact outstanding allocation",json.dumps(restored),flush=True)
                denied=admin(target,"can-stop",target)
                assert not denied["allowed"], denied
                print("P17 normal pre-stop assessment blocked",denied,flush=True)
                stop_id="stop-closure-"+uuid.uuid4().hex
                denied=sp.run([ctl,"prepare-stop","--config",configs[target-1],"--operation-id",stop_id,"--json"],
                              capture_output=True,text=True,timeout=60)
                assert denied.returncode!=0 and not json.loads(denied.stdout)["allowed"],denied
                stop_state=admin(target,"maintenance",target)["Maintenance"]
                if stop_state:
                    assert stop_state["ID"]==stop_id and stop_state["Phase"]=="DRAINING",stop_state
                    cancelled=sp.run([ctl,"cancel-stop","--config",configs[target-1],"--operation-id",stop_id,"--json"],
                                     capture_output=True,text=True,timeout=30)
                    assert cancelled.returncode==0,cancelled
                print("P17 actual prepare-stop refused open allocation",denied.stdout,flush=True)
                wait_all()
                real=init_module.command
                def service_command(argv,**kwargs):
                    if str(argv[0])!="systemctl": return real(argv,**kwargs)
                    if argv[1]=="show": return "LoadState=loaded"
                    assert argv[1]=="restart",argv
                    # Реальные процессы; systemd manager в этом fixture отсутствует.
                    if args.closure_interrupt:
                        active_lease=admin(target,"maintenance",target)["Maintenance"]
                        assert active_lease["RestartClose"] and active_lease["Phase"]=="STOP_EXECUTING",active_lease
                        if args.observability:
                            end=time.monotonic()+10
                            while time.monotonic()<end:
                                value=scrape(1)
                                if value.get("mmdb_managed_recovery_active")==1:
                                    assert counter(1,"mmdb_managed_recovery_total")>=1
                                    print("O20 exceptional recovery lease and counter visible",flush=True)
                                    break
                                time.sleep(.25)
                            else:
                                raise RuntimeError("exceptional recovery lease не появилась в метриках")
                        denied=sp.run([ctl,"prepare-stop","--config",configs[0],"--json"],capture_output=True,text=True,timeout=30)
                        assert denied.returncode!=0 and not json.loads(denied.stdout)["allowed"],denied
                        print("C24 actual concurrent pre-stop refused",denied.stdout,flush=True)
                        admin(target,"compact-state",target)
                        state=Path(internal[target-1]["state_dir"])/str(target)
                        snap=reconcile.snapshot(lambda f:(state/f).read_bytes())
                        assert snap["Transactions"]["Maintenance"]==active_lease
                        print("C30 active exceptional lease in durable snapshot",snap["Index"],flush=True)
                    admin(target,"stop")
                    assert workers[target-1].wait(timeout=45)==0
                    assert ordinary(1,2001,[1,3]), "healthy pair ACK не получен"
                    print("C22 healthy pair COMMIT",flush=True)
                    if not args.closure_wait_timeout:
                        workers[target-1]=start_member(target)
                    return ""
                init_module.command=service_command
                started=time.monotonic()
                try:
                    if args.closure_interrupt:
                        # Первый запрос завершился до systemctl: повтор читает exact lease.
                        interrupted=admin(target,"recovery-repair",target)
                        assert interrupted["State"]=="POSTGRES_STOPPED" and interrupted["Lease"]["RestartClose"]
                        print("C31/C32 interrupted repair before service restart",interrupted["Lease"]["ID"],flush=True)
                    result,code=managed_recovery.manage(SimpleNamespace(config=configs[target-1],recovery_action="repair",wait=args.closure_interrupt,timeout=1 if args.closure_wait_timeout else 120))
                    if args.closure_wait_timeout:
                        assert code==5 and result["state"]=="WAIT_TIMEOUT" and result["operation_id"]==interrupted["Lease"]["ID"],result
                        assert workers[target-1].poll() is not None
                        print("C32 wait timeout preserves reservation",json.dumps(result),flush=True)
                        workers[target-1]=start_member(target)
                        wait_all()
                        result,code=managed_recovery.manage(SimpleNamespace(config=configs[target-1],recovery_action="repair",wait=True,timeout=120))
                    assert code==0 and result["state"]==("COMPLETED" if args.closure_interrupt else "RESTART_REQUESTED"),result
                    if args.closure_interrupt:
                        print("C33 authoritative repair wait completed",json.dumps(result),flush=True)
                finally:
                    init_module.command=real
                wait_all()
                deadline=time.monotonic()+120
                while time.monotonic()<deadline:
                    try:
                        recovered=admin(target,"recovery-status",target)
                        if recovered["State"]=="NONE" and not recovered["Lease"]: break
                    except sp.SubprocessError: pass
                    time.sleep(.5)
                else: raise RuntimeError("restart-close не завершён")
                assert recovered["Authority"]["Postmaster"]!=observed["Authority"]["Postmaster"]
                assert recovered["Authority"]["Runtime"]>observed["Authority"]["Runtime"]
                closure_traces=[]
                for logfile in configs[target-1].parent.glob("runtime*.log"):
                    for line in logfile.read_text().splitlines():
                        if "execution_closed_after_postgres_restart" in line:
                            event=json.loads(line)
                            if event.get("allocation")==allocation["Token"]["Allocation"]: closure_traces.append(event)
                assert closure_traces,allocation
                print("C12/C13/C34 exact restart-close",json.dumps(recovered),"seconds",time.monotonic()-started,flush=True)
                print("C13 exact applied trace",json.dumps(closure_traces),flush=True)
                repeat,code=managed_recovery.manage(SimpleNamespace(config=configs[target-1],recovery_action="repair"))
                assert code==0 and repeat["state"]=="NONE",repeat
                # Три независимые транзакции с новыми ключами, без повторов
                # SQL. Для C38 нужен хотя бы один настоящий клиентский ACK.
                origin_acks = [ordinary(target,key) for key in (2002,2003,2004)]
                assert any(origin_acks), "ordinary ACK восстановленного origin не получен"
                print("C38 recovered origin ACKs",sum(origin_acks),flush=True)
                for key in range(3000,3000+max(0,args.closure_commits-len(expected))):
                    ordinary(1+(key%3),key)
                if args.closure_commits>=64:
                    deadline=time.monotonic()+120
                    while time.monotonic()<deadline:
                        archive=admin(1,"retention-status")
                        if archive["ArchiveThrough"]>initial_archive: break
                        time.sleep(.5)
                    else: raise RuntimeError("automatic retention after restart-close не достигнут")
                    print("C37 archive",archive["ArchiveThrough"],flush=True)
                else:
                    print("C37 NOT_RUN: focused fault schedule without retention workload",flush=True)
                verify_effects("C38/C39 restart-close recovery PASS")
                for i in active_members:
                    admin(i,"stop")
                    assert workers[i-1].wait(timeout=45)==0
                for i in active_members: workers[i-1]=start_member(i)
                verify_effects("C40 full restart PASS")
                for i in active_members:
                    historical_key=hashlib.sha256((internal[0]["cluster_id"] + ":baseline:1").encode()).hexdigest()[:32]
                    historical=json.loads(sql(i,f"SELECT mmdb_client.transaction_status('{historical_key}');"))
                    assert historical["decision"]=="COMMIT" and historical["completion"]=="RELEASED",historical
                print("C40 historical lookup PASS",flush=True)
            if args.ordinary_commits:
                initial_archive=admin(1,"retention-status")["ArchiveThrough"]
                print("integrated phase",json.dumps(dict(phase="steady",event="start",monotonic=time.monotonic())),flush=True)
                # Реальный конкурентный INSERT одного PK с двух voters.
                contested=99997
                def compete(i):
                    token=str(uuid.uuid4());started=time.monotonic()
                    result=sp.run(sql_argv(i)+["-v","VERBOSITY=verbose"],input=f"BEGIN;\nINSERT INTO accounts(id,shard,amount,token) VALUES({contested},1,{i},'{token}');\nCOMMIT;\n",text=True,capture_output=True,timeout=60)
                    return dict(member=i,token=token,ack=result.returncode==0 and result.stdout.strip().endswith("COMMIT"),stderr=result.stderr,seconds=time.monotonic()-started,completed_monotonic=time.monotonic())
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    attempts=list(pool.map(compete,(1,2)))
                assert sum(a["ack"] for a in attempts)<=1,attempts
                wait_all()
                values=[sql(i,f"SELECT amount,token FROM accounts WHERE id={contested}",True) for i in active_members]
                assert len(set(values))==1 and values[0],values
                winner=[a for a in attempts if values[0]==f'{a["member"]}|{a["token"]}']
                assert len(winner)==1 and (winner[0]["ack"] or "40003:" in winner[0]["stderr"]),attempts
                assert all(not a["ack"] for a in attempts if a!=winner[0]),attempts
                a=winner[0];expected[contested]=(a["member"],a["token"],a["member"])
                (confirmed if a["ack"] else unknown).add(contested)
                print("F09 conflicting attempts",json.dumps(attempts),flush=True)
                def storage_sample():
                    result=[]
                    for i in active_members:
                        directory=Path(internal[i-1]["state_dir"])/str(i)
                        def size(path):
                            total=0
                            for rootdir,_,files in os.walk(path):
                                for filename in files:
                                    try:total+=(Path(rootdir)/filename).stat().st_size
                                    except FileNotFoundError:pass
                            return total
                        def index_size(path):
                            try:return path.stat().st_size
                            except FileNotFoundError:return 0
                        archive=directory/"outcome-archive"
                        result.append(dict(member=i,wal_bytes=size(directory/"raft"),archive_bytes=size(archive),postgres_bytes=size(directory/"data"),derived_index_bytes=sum(index_size(f) for f in archive.glob("*.index-v1"))))
                    sampled = dict(agreed=len(expected),members=result,free_bytes=shutil.disk_usage(root).free)
                    try:
                        retention=admin(1,"retention-status")
                        sampled.update(epoch=retention["Epoch"],release=retention["Released"],sequence=retention["GlobalSequence"],archive_through=retention["ArchiveThrough"],active_registrations=retention["ActiveRegistrations"])
                        sampled["execution_allocations"] = sum(len(admin(i,"recovery-status",i).get("Allocations") or []) for i in active_members)
                    except sp.SubprocessError as err:
                        sampled["observation_error"]=str(err)
                    print("integrated resource sample",json.dumps(sampled),flush=True)
                storage_sample()
                # Несколько независимых клиентов, каждый ключ используется
                # единственный раз. Отказы учитываются отдельно; число попыток ограничено.
                next_key=10000
                limit=next_key+2*args.ordinary_commits
                next_sample=len(expected)+64
                with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                    while len(expected)<args.ordinary_commits and next_key<limit:
                        count=min(3,args.ordinary_commits-len(expected))
                        keys=list(range(next_key,next_key+count));next_key+=count
                        futures=[pool.submit(ordinary,1+(key%3),key) for key in keys]
                        for future in futures:future.result()
                        if len(expected)>=next_sample:
                            storage_sample();next_sample=len(expected)+64
                storage_sample()
                verify_effects("Integrated ordinary workload exact reconciliation")
                assert len(expected)>=args.ordinary_commits,(len(expected),args.ordinary_commits)
                print("integrated phase",json.dumps(dict(phase="steady",event="end",monotonic=time.monotonic(),agreed=len(expected))),flush=True)
                print("integrated phase",json.dumps(dict(phase="runtime-fault",event="start",monotonic=time.monotonic())),flush=True)
                # Аварийный runtime loss при сохранённом PGDATA; supervisor
                # fixture не использует systemd/cgroups.
                child=sp.check_output(["ps","-o","pid=","--ppid",str(workers[1].pid)],text=True).split()
                assert len(child)==1,child
                os.kill(int(child[0]),9)
                workers[1].wait(timeout=45)
                workers[1]=start_member(2);wait_all();ordinary(2,99996)
                print("F18/F19 abrupt runtime restart with retained PGDATA PASS",flush=True)
                print("integrated phase",json.dumps(dict(phase="runtime-fault",event="end",monotonic=time.monotonic(),agreed=len(expected))),flush=True)
                print("ordinary workload archive",admin(1,"retention-status")["ArchiveThrough"],"baseline",initial_archive,flush=True)
            if args.upgrade_prefix:
                # Только process-level fixture: service mask и native systemd
                # проверяются отдельно. Команды Raft, PGDATA, подпись, WAL,
                # installation record и config publication настоящие.
                target_prefix = args.upgrade_prefix.resolve()
                manager_prefix = args.upgrade_manager_prefix.resolve() if args.upgrade_manager_prefix else target_prefix
                assert manager_prefix in (prefix, target_prefix)
                sys.path.insert(0, str(manager_prefix / "libexec"))
                from initialize import Agent, digest, save
                import offline_upgrade as upgrade
                from versions import compare, inventory, installation_status, inspect, COMPATIBILITY
                original_prefix = prefix

                def change_version(target, label, key_base):
                    nonlocal ctl, prefix, internal
                    before = [sql(i, "SELECT system_identifier FROM pg_control_system()", True)
                              for i in active_members]
                    release_before = admin(1, "status")["Global"]["RequiredWatermark"]
                    identity_before = admin(1, "replacement-status")["Membership"]
                    protected = {}
                    for i in active_members:
                        a = Agent(configs[i-1])
                        original = json.loads(a.config.read_text())
                        protected[i] = (original, hashlib.sha256((a.ctrl / "launch.json").read_bytes()).digest(),
                            {key: hashlib.sha256(Path(original["node"][key]).read_bytes()).digest()
                             for key in ("ca", "certificate", "key")})
                    if args.qualify_upgrade_pair:
                        # Только отдельная qualification fixture: production guard
                        # по-прежнему должен отвергать не принятую пару.
                        try:
                            compare(prefix, target)
                        except RuntimeError as err:
                            assert "UNQUALIFIED_RUNTIME_PAIR" in str(err), err
                        else:
                            raise AssertionError("неожиданное разрешение непроверенной пары")
                        p, n = inspect(prefix), inspect(target)
                        pins = {"0.1.0-0.8.p13.el10": "7160a56ac75dace92342ef7df6a5abd9a87553871f56d4bf3025cdb572e4ed1b",
                                "0.1.0-0.9.p13.el10": "845cae0b7c9d43d7700a2f0040fe529bb4b1b1c9cff168cb3a7073d50da312ac"}
                        if args.qualify_candidate_controller:
                            pins.pop("0.1.0-0.8.p13.el10")
                            assert len(args.qualify_candidate_controller)==64
                            pins["0.1.0-0.10.p13.el10"]=args.qualify_candidate_controller
                        assert {prefix.name,target.name} == set(pins)
                        assert p["controller_sha256"] == pins[prefix.name] and n["controller_sha256"] == pins[target.name]
                        assert all(p[k] == n[k] for k in COMPATIBILITY)
                        artifacts = dict(source_controller_sha256=p["controller_sha256"], target_controller_sha256=n["controller_sha256"],
                                         server_sha256=p["server_sha256"], extension_sha256=p["extension_sha256"])
                        print("qualification only: pinned artifacts and production guard refusal verified", flush=True)
                    else:
                        artifacts = compare(prefix, target)
                    active_link = root / (label + "-active")
                    active_link.symlink_to(prefix)
                    listed = inventory(prefix.parent, active_link)
                    assert any(v["version"] == prefix.name and v["status"] == "ACTIVE" for v in listed)
                    assert any(v["version"] == target.name and v["status"] == "INSTALLED" for v in listed)
                    active_link.unlink()
                    print("U01/U02 installed inventory PASS", flush=True)
                    # Реальный открытый SQL удерживает execution permission.
                    with sp.Popen(sql_argv(1), stdin=sp.PIPE, stdout=sp.PIPE,
                                  stderr=sp.PIPE, text=True, bufsize=1) as active:
                        active.stdin.write(f"BEGIN;\nINSERT INTO accounts(id,shard,amount,token) VALUES(99999,1,1,'{uuid.uuid4()}');\n")
                        active.stdin.flush()
                        assert [active.stdout.readline().strip(), active.stdout.readline().strip()] == ["BEGIN", "INSERT 0 1"]
                        try:
                            first = Agent(configs[0])
                            cfg = json.loads(first.config.read_text())
                            try:
                                upgrade.preflight(first, cfg, prefix, target, artifacts)
                            except RuntimeError as err:
                                assert "operation_pending" in str(err) or "CLUSTER_NOT_READY" in str(err), str(err)
                            else:
                                raise AssertionError("upgrade preflight разрешён при открытом SQL")
                        finally:
                            active.stdin.write("ROLLBACK;\n")
                            active.stdin.flush()
                            active.stdin.close()
                            assert active.wait(timeout=20) == 0, active.stderr.read()
                    print("U11 active SQL refused PASS", flush=True)
                    wait_all()
                    if args.upgrade_extended and label=="U18-upgrade":
                        # Изолированные process faults, без изменения membership.
                        first=Agent(configs[0]);cfg=json.loads(first.config.read_text())
                        for absent,control in (((3,),"U14"),((2,3),"U15")):
                            for i in absent:
                                admin(i,"stop");assert workers[i-1].wait(timeout=45)==0
                            try:
                                upgrade.preflight(first,cfg,prefix,target,artifacts)
                            except RuntimeError as err:
                                assert any(reason in str(err) for reason in ("INSUFFICIENT_QUORUM","ALL_VOTERS_READY_REQUIRED","insufficient_healthy_participants","SURVIVOR_NOT_READY","CLUSTER_NOT_READY","quorum_unavailable","нет лидера","temporary_unavailability")),err
                                print(control,"upgrade preflight refusal",str(err),flush=True)
                            else:raise AssertionError(control+" incompatible preflight accepted")
                            assert not (first.ctrl/"offline-upgrade.json").exists()
                            for i in absent:workers[i-1]=start_member(i)
                            wait_all()
                        print("U14/U15 actual unavailable voter/quorum refusal PASS",flush=True)
                    checked = []
                    for i in active_members:
                        a = Agent(configs[i-1])
                        checked.append(upgrade.preflight(a, json.loads(a.config.read_text()), prefix, target, artifacts))
                    checked_bundle = root / (label + "-checked.json")
                    save(checked_bundle, checked)
                    common_checked = checked[0]["payload"]["common"]
                    upgrade.validate_bundle(checked_bundle, json.loads(Agent(configs[0]).config.read_text()), common_checked, "CHECKED")
                    invalid = root / (label + "-invalid.json")
                    save(invalid, checked[:2] + [checked[0]])
                    try:
                        upgrade.validate_bundle(invalid, json.loads(Agent(configs[0]).config.read_text()), common_checked, "CHECKED")
                    except RuntimeError:
                        pass
                    else:
                        raise AssertionError("принят duplicate voter")
                    if args.upgrade_extended:
                        altered = json.loads(checked_bundle.read_text())
                        data = bytearray(base64.b64decode(altered[0]["signature"]))
                        data[0] ^= 1
                        altered[0]["signature"] = base64.b64encode(data).decode()
                        tampered = root / (label + "-tampered.json")
                        save(tampered, altered)
                        try:
                            upgrade.validate_bundle(tampered, json.loads(Agent(configs[0]).config.read_text()), common_checked, "CHECKED")
                        except RuntimeError:
                            pass
                        else:
                            raise AssertionError("принята изменённая подпись")
                    print("U05 signed preflight and duplicate proof refusal PASS", flush=True)
                    # Только вызовы systemctl адаптированы к реальным
                    # supervisor processes стенда. Все стадии продукта,
                    # подписи, RSM, storage и installation record настоящие.
                    real_command = upgrade.command
                    selected = 1

                    def service_command(argv, **kwargs):
                        if str(argv[0]) != "systemctl":
                            return real_command(argv, **kwargs)
                        action = argv[1]
                        if action == "show":
                            return "LoadState=loaded"
                        if action == "mask":
                            upgrade.MASK.symlink_to("/dev/null")
                        elif action == "unmask":
                            upgrade.MASK.unlink()
                        elif action == "stop":
                            if workers[selected-1].poll() is None:
                                admin(selected, "stop")
                                assert workers[selected-1].wait(timeout=45) == 0
                        elif action == "start":
                            if workers[selected-1].poll() is not None:
                                workers[selected-1] = start_member(selected)
                        elif action != "daemon-reload":
                            raise AssertionError(action)
                        return ""

                    def stage(i, proofs, *, operation=None, prepare=False, stop=False, activate=False, cancel=False):
                        nonlocal selected
                        selected = i
                        agent = Agent(configs[i-1])
                        upgrade.ACTIVE = configs[i-1].parent / "active-fixture"
                        upgrade.MASK = configs[i-1].parent / "mask-fixture"
                        if not upgrade.ACTIVE.is_symlink():
                            upgrade.ACTIVE.symlink_to(prefix)
                        conf = json.loads(agent.config.read_text())
                        args_stage = SimpleNamespace(config=configs[i-1], prepare=prepare, stop=stop,
                                                     activate=activate, cancel=cancel, operation_id=operation,
                                                     proofs=proofs)
                        result, code = upgrade.run(args_stage, agent, conf, source_version, target, artifacts)
                        assert code == 0, result
                        return result

                    source_version = prefix
                    upgrade.command = service_command
                    try:
                        if args.upgrade_extended:
                            first_reservation = stage(1, checked_bundle, prepare=True)
                            cancelled = stage(1, checked_bundle, operation=first_reservation["operation_id"], cancel=True)
                            assert cancelled["state"] == "CANCELLED"
                            wait_all()
                            print("Upgrade cancellation before stop PASS", flush=True)
                        prepared = []
                        operation = None
                        for i in active_members:
                            if args.upgrade_extended and i == 2:
                                try:
                                    stage(i, checked_bundle, prepare=True)
                                except RuntimeError as err:
                                    assert "CONFLICTING_UPGRADE_INTENT" in str(err), str(err)
                                else:
                                    raise AssertionError("конкурирующий upgrade получил окно")
                                loser = Agent(configs[i-1])
                                assert json.loads((loser.ctrl / "offline-upgrade.json").read_text())["phase"] == "CANCELLED"
                            result = stage(i, checked_bundle, operation=operation, prepare=True)
                            operation = result["operation_id"]
                            prepared.append(result["proof"])
                        bundle = root / (label + "-prepared.json")
                        save(bundle, prepared)
                        repeated = stage(1, checked_bundle, operation=operation, prepare=True)
                        assert repeated["operation_id"] == operation
                        denied = sp.run([ctl, "prepare-stop", "--config", configs[1], "--json"],
                                        capture_output=True, text=True, timeout=30)
                        assert denied.returncode != 0 and not json.loads(denied.stdout)["allowed"]
                        first = Agent(configs[0])
                        journal = json.loads((first.ctrl / "offline-upgrade.json").read_text())
                        try:
                            upgrade.offline_command(first, journal, "upgrade-offline-window")
                        except RuntimeError:
                            pass
                        else:
                            raise AssertionError("offline проверка разрешена для работающего runtime")
                        print("U17/U20 conflicting operation and runtime lock PASS", flush=True)
                        record_paths = [Path(protected[i][0]["state_dir"]) / "installation.json" for i in active_members]
                        before_records = [hashlib.sha256(p.read_bytes()).digest() for p in record_paths]
                        stopped = [stage(i, bundle, stop=True)["proof"] for i in active_members]
                        assert [hashlib.sha256(p.read_bytes()).digest() for p in record_paths] == before_records
                        print("U21 offline validation preserves installation record PASS", flush=True)
                        stopped_bundle = root / (label + "-stopped.json")
                        save(stopped_bundle, stopped)
                        # Потеря ответа сразу после durable publication.
                        first = Agent(configs[0])
                        journal = json.loads((first.ctrl / "offline-upgrade.json").read_text())
                        if args.upgrade_extended:
                            upgrade.ACTIVE = configs[0].parent / "active-fixture"
                            upgrade.ACTIVE.unlink()
                            upgrade.ACTIVE.symlink_to(root / "unrelated-prefix")
                            try:
                                upgrade.transition(first, journal, first.ctrl / "offline-upgrade.json")
                            except RuntimeError as err:
                                assert "ACTIVE_VERSION_MISMATCH" in str(err), str(err)
                            else:
                                raise AssertionError("неизвестный active prefix перезаписан")
                            assert hashlib.sha256(record_paths[0].read_bytes()).digest() == before_records[0]
                            upgrade.ACTIVE.unlink()
                            upgrade.ACTIVE.symlink_to(source_version)
                        upgrade.offline_command(first, journal, "upgrade-offline")
                        if args.upgrade_extended:
                            active_path = configs[0].parent / "active-fixture"
                            observed = installation_status(first, json.loads(first.config.read_text()), active_path, journal)
                            assert not observed["installation_consistent"] and observed["active"] == source_version.name
                            assert observed["recorded"] == target.name and observed["configured"] == source_version.name
                            print("U23 interrupted record/config/active reporting PASS", flush=True)
                        installed = [stage(i, stopped_bundle)["proof"] for i in active_members]
                        repeated = stage(1, stopped_bundle)
                        assert repeated["state"] == "INSTALLED", repeated
                        print("U19/U22 exact installation publication retry PASS", flush=True)
                        installed_bundle = root / (label + "-installed.json")
                        save(installed_bundle, installed)
                        if args.upgrade_extended and not target.name.endswith("0.7.p13.el10"):
                            result = sp.run(["runuser", "-u", user, "--", target / "bin/mmdbctl", "operate", configs[0]],
                                            text=True, capture_output=True, timeout=15)
                            assert result.returncode == 78 and "offline upgrade" in result.stderr, result.stderr
                            print("U25 startup before all installed proof refused PASS", flush=True)
                        prefix, ctl = target, target / "bin/mmdbctl"
                        internal = [json.loads(c.read_text()) for c in configs_runtime]
                        for i in active_members:
                            result = stage(i, installed_bundle, activate=True)
                            assert result["state"] == "START_REQUESTED"
                    finally:
                        upgrade.command = real_command
                        for i in active_members:
                            agent = Agent(configs[i-1])
                            (Path("/run") / ("mmdb-upgrade-lock-" + digest(str(agent.root))[:24])).unlink(missing_ok=True)
                    wait_all()
                    assert [sql(i, "SELECT system_identifier FROM pg_control_system()", True)
                            for i in active_members] == before
                    assert admin(1, "status")["Global"]["RequiredWatermark"] == release_before
                    assert admin(1, "replacement-status")["Membership"] == identity_before
                    for i in active_members:
                        a = Agent(configs[i-1])
                        original, launch_digest, certificates = protected[i]
                        assert json.loads(a.config.read_text()) == dict(original, postgres_prefix=str(target / "pg"))
                        assert hashlib.sha256((a.ctrl / "launch.json").read_bytes()).digest() == launch_digest
                        assert all(hashlib.sha256(Path(original["node"][key]).read_bytes()).digest() == value
                                   for key, value in certificates.items())
                    print("U38 config, TLS and profile preserved PASS", flush=True)
                    for i in active_members:
                        ordinary(i, key_base+i)
                    verify_effects(label + " exact reconciliation")
                    for i in active_members:
                        historical_key = hashlib.sha256((internal[0]["cluster_id"] + ":baseline:1").encode()).hexdigest()[:32]
                        historical = json.loads(sql(i, f"SELECT mmdb_client.transaction_status('{historical_key}');"))
                        assert historical["decision"] == "COMMIT" and historical["completion"] == "RELEASED"
                    print(label, "PASS process-level offline transition; systemd NOT_RUN", flush=True)

                change_version(target_prefix, "U18-upgrade", 80000)
                if args.upgrade_extended:
                    for i in active_members:
                        admin(i, "stop")
                        assert workers[i-1].wait(timeout=45) == 0
                    for i in active_members:
                        workers[i-1] = start_member(i)
                    wait_all()
                    verify_effects("U35 full restart after upgrade PASS")
                if args.upgrade_rollback and not args.upgrade_extended:
                    change_version(original_prefix, "U30-rollback-after-commit", 81000)

            if args.prestop:
                def stop_cli(i, action, operation=None):
                    argv = [ctl, action, "--config", configs[i-1], "--json"]
                    if operation:
                        argv += ["--operation-id", operation]
                    started = time.monotonic()
                    got = sp.run(argv, text=True, capture_output=True, timeout=60)
                    value = json.loads(got.stdout)
                    print(json.dumps(dict(control=action, voter=i, seconds=time.monotonic()-started,
                                          code=got.returncode, result=value)), flush=True)
                    return got.returncode, value

                def compete(members):
                    with concurrent.futures.ThreadPoolExecutor(max_workers=len(members)) as pool:
                        results = list(pool.map(lambda i: stop_cli(i, "prepare-stop"), members))
                    winners = [(i, v["operation_id"]) for i,(code,v) in zip(members,results) if code == 0 and v["allowed"]]
                    assert len(winners) == 1, results
                    return winners[0]

                def wait_reservation_clear(i):
                    deadline = time.monotonic()+120
                    while time.monotonic()<deadline:
                        try:
                            if admin(i,"maintenance",i)["Maintenance"] is None:
                                return
                        except sp.SubprocessError:
                            pass
                        time.sleep(.25)
                    raise RuntimeError("stop reservation не завершена")

                deadline=time.monotonic()+15
                while stop_cli(1,"can-stop")[0] != 0:
                    if time.monotonic()>=deadline: raise RuntimeError("can-stop initial health evidence unavailable")
                    time.sleep(.25)
                # Actual открытый PostgreSQL transaction держит execution domain.
                # До ROLLBACK подготовка не получает право исполнения.
                held_token=str(uuid.uuid4())
                operation="stop-"+uuid.uuid4().hex
                with sp.Popen(sql_argv(1),stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE,text=True,bufsize=1) as active:
                    active.stdin.write(f"BEGIN;\nINSERT INTO accounts(id,shard,amount,token) VALUES(99999,1,1,'{held_token}');\n")
                    active.stdin.flush()
                    assert [active.stdout.readline().strip(),active.stdout.readline().strip()]==["BEGIN","INSERT 0 1"]
                    argv=[ctl,"prepare-stop","--config",configs[0],"--json","--operation-id",operation]
                    with (root/"lost-prepare-response.log").open("x") as lost:
                        request=sp.Popen(argv,stdout=lost,stderr=lost)
                        try:
                            deadline=time.monotonic()+12
                            while time.monotonic()<deadline:
                                lease=admin(1,"maintenance",1)["Maintenance"]
                                if lease:
                                    assert lease["Phase"]=="DRAINING" and lease["ID"]==operation,lease
                                    break
                                assert request.poll() is None,"prepare завершён до согласованного drain"
                                time.sleep(.25)
                            else: raise RuntimeError("DRAINING с открытым SQL не достигнут")
                            # Теряем исходный CLI после applied reservation.
                            request.kill(); request.wait(timeout=10)
                            assert stop_cli(1,"stop-status",operation)[1]["state"]=="DRAINING"
                        finally:
                            if request.poll() is None: request.kill(); request.wait(timeout=10)
                            active.stdin.write("ROLLBACK;\n"); active.stdin.flush()
                            active.stdin.close()
                            assert active.wait(timeout=20)==0,active.stderr.read()
                code,value=stop_cli(1,"prepare-stop",operation)
                assert code==0 and value["operation_id"]==operation,value
                assert stop_cli(1,"cancel-stop",operation)[0]==0
                print("P21/P36 lost CLI response and exact resume PASS",flush=True)
                wait_all()
                assert sql(1,"SELECT count(*) FROM accounts WHERE id=99999",True)=="0"
                print("P12/P13 explicit SQL drain and exact closure PASS",flush=True)
                winner, operation = compete([1,2])
                assert stop_cli(winner,"prepare-stop",operation)[0] == 0
                assert stop_cli(winner,"stop-status",operation)[1]["state"] == "PREPARED"
                assert stop_cli(winner,"cancel-stop",operation)[0] == 0
                assert stop_cli(winner,"stop-status",operation)[1]["state"] == "INACTIVE"
                assert stop_cli(winner,"execute-stop",operation)[0] != 0
                print("P18/P20/P23/P24 PASS",flush=True)
                wait_all()
                # Несогласованная остановка одного узла не выдаёт другому разрешение.
                admin(3,"stop")
                assert workers[2].wait(timeout=45)==0
                assert stop_cli(1,"prepare-stop")[0] != 0
                workers[2]=start_member(3)
                wait_all()
                print("P03 one unavailable voter refusal PASS",flush=True)
                # Повторные остановки разных voters с ordinary записью пары.
                selected = []
                for cycle in range(3):
                    if cycle == 0:
                        target, operation = compete([1,2,3])
                        print("P19 PASS",flush=True)
                    else:
                        if args.prestop_order:
                            target = int(args.prestop_order.split(",")[cycle])
                        else:
                            leader = admin(1,"status")["Leader"]
                            target = leader if leader and leader not in selected else next(i for i in active_members if i not in selected)
                        code, value = stop_cli(target,"prepare-stop")
                        assert code == 0,value
                        operation = value["operation_id"]
                    if cycle == 0 and args.prestop_order and target != 1:
                        assert stop_cli(target, "cancel-stop", operation)[0] == 0
                        wait_reservation_clear(1)
                        wait_all()
                        target = 1
                        code, value = stop_cli(target, "prepare-stop")
                        assert code == 0, value
                        operation = value["operation_id"]
                    selected.append(target)
                    prior_generation = next(m["Recovery"]["Local"]["Generation"] for m in admin(target,"status")["Members"] if m["Member"]["id"]==target)
                    pair = [i for i in active_members if i != target]
                    if cycle == 0:
                        # Snapshot с PREPARED lease, затем agreed execution в WAL.
                        deadline=time.monotonic()+35
                        while True:
                            try:
                                admin(target,"compact-state",target)
                                break
                            except sp.SubprocessError:
                                if time.monotonic()>=deadline: raise
                                time.sleep(.25)
                        state=Path(internal[target-1]["state_dir"])/str(target)
                        image=reconcile.snapshot(lambda name:(state/name).read_bytes())
                        assert image["Transactions"]["Maintenance"]["ID"]==operation
                        print("P28 snapshot prepared:",image["Index"],flush=True)
                        # Persisted lease не истекает после budget клиентского drain.
                        time.sleep(16)
                        assert stop_cli(pair[0],"prepare-stop")[0] != 0
                        print("P22 reservation remains active PASS",flush=True)
                    assert stop_cli(target,"execute-stop",operation)[0] == 0
                    assert stop_cli(target,"cancel-stop",operation)[0] != 0
                    assert stop_cli(pair[0],"prepare-stop")[0] != 0
                    admin(target,"stop")
                    assert workers[target-1].wait(timeout=45)==0
                    planned_s1 = args.prestop_recovery and cycle == 2
                    if planned_s1:
                        data=Path(internal[target-1]["state_dir"])/str(target)/"data"
                        data.rename(data.with_name("data-planned-stop-preserved"))
                        print("P35 preserved PGDATA for planned S1:",prior_generation,flush=True)
                    for i in pair:
                        ordinary(i, 200+cycle*3+i, pair)
                    workers[target-1]=start_member(target)
                    wait_all()
                    wait_reservation_clear(pair[0])
                    if planned_s1:
                        restored=next(m["Recovery"]["Local"]["Generation"] for m in admin(target,"status")["Members"] if m["Member"]["id"]==target)
                        assert restored != prior_generation
                        assert not admin(pair[0],"maintenance",pair[0])["Pins"]
                        print("P35 planned S1 new generation and pin release:",prior_generation,restored,flush=True)
                    assert stop_cli(target,"stop-status",operation)[1]["state"] == "INACTIVE"
                    ordinary(target, 300+cycle)
                    assert stop_cli(target,"execute-stop",operation)[0] != 0
                    print(f"Planned stop cycle {cycle+1} target={target}: P25/P31/P32/P33 PASS",flush=True)
                last_stop_id=operation
                verify_effects("P39/P40 user data and canonical MWS PASS")
                for i in active_members:
                    historical_key=hashlib.sha256((internal[0]["cluster_id"] + ":baseline:1").encode()).hexdigest()[:32]
                    historical=json.loads(sql(i,f"SELECT mmdb_client.transaction_status('{historical_key}');"))
                    assert historical["decision"]=="COMMIT" and historical["completion"]=="RELEASED",historical
                print("P40 historical lookup PASS",flush=True)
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
            if args.upgrade_prefix and args.upgrade_extended and args.upgrade_rollback:
                change_version(original_prefix, "U30-rollback-after-commit", 81000)
            if args.replacement:
                assert args.native and args.existing_certs
                work = root / "4"
                work.mkdir()
                for path in (work/"state", work/"pki", runtime/"4"):
                    path.mkdir(mode=0o700)
                    shutil.chown(path,user=user,group=user)
                pki = work/"pki"
                ca = root/"infra-pki"
                shutil.copyfile(ca/"ca.pem",pki/"ca.crt")
                ext = ca/"replacement.cnf"
                ext.write_text("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=IP:127.0.0.14,URI:urn:mmdb:mmdb-infra-test:4\n")
                if args.infrastructure_pki:
                    for src,dst in (("node.pem","node.crt"),("node.key","node.key")):
                        shutil.copyfile(ca/"node-4"/src,pki/dst)
                else:
                    sp.run(["openssl","req","-new","-newkey","ed25519","-noenc","-keyout",pki/"node.key","-out",ca/"replacement.csr","-subj","/CN=MMDB replacement"],check=True)
                    sp.run(["openssl","x509","-req","-in",ca/"replacement.csr","-CA",ca/"ca.pem","-CAkey",ca/"ca.key","-set_serial","4","-days","30","-extfile",ext,"-out",pki/"node.crt"],check=True)
                for path in pki.iterdir():
                    shutil.chown(path,user=user,group=user)
                    path.chmod(0o600)
                config = work/"mmdb.conf"
                value = json.loads(configs[0].read_text())
                value.update(state_root=str(work/"state"),runtime_root=str(runtime/"4"),pki_root=str(pki),legacy_config=str(work/"legacy.json"),advertised_address="127.0.0.14")
                if args.observability:
                    value["metrics"]["listen_address"] = "127.0.0.14"
                config.write_text(json.dumps(value))
                config.chmod(0o644)
                configs.append(config)
                workers.append(start_member(4))
                deadline=time.monotonic()+20
                while time.monotonic()<deadline:
                    result=sp.run([ctl,"status","--config",config,"--json"],capture_output=True,text=True,timeout=10)
                    if result.returncode==2 and json.loads(result.stdout)["state"]=="WAITING_FOR_INIT":
                        break
                    time.sleep(.25)
                else:
                    raise RuntimeError("candidate не запущен")
                for action in ("add","remove"):
                    result=sp.run([ctl,action,"127.0.0.14","--config",configs[0],"--json"],capture_output=True,text=True,timeout=10)
                    assert result.returncode!=0 and "три voters" in result.stdout
                print("M09 minimum voters guard PASS",flush=True)
                if args.replacement_unavailable:
                    admin(3,"stop")
                    assert workers[2].wait(timeout=45)==0
                    target=Path(internal[2]["state_dir"])/"3"
                    for name in ("data","raft"):
                        (target/name).rename(target/(name+"-lost-preserved"))
                    print("Недоступный target: PGDATA и GCS сохранены вне active paths",flush=True)
                cmd=[ctl,"replace",nodes[2],"127.0.0.14","--config",configs[0],"--json"]
                if args.replacement_interrupt:
                    try:
                        leader_before=admin(1,"status")["Leader"]
                    except sp.SubprocessError:
                        leader_before=None
                    operation=sp.Popen(cmd)
                    try:
                        deadline=time.monotonic()+70
                        stale=False
                        while time.monotonic()<deadline and operation.poll() is None:
                            try:
                                observed=admin(1,"replacement-status")
                                if observed.get("Lease") and observed["Membership"]["Operation"]["Phase"]!="promote":
                                    stale=True
                                    print("M15/M18 authoritative interrupted lease:",json.dumps(observed),flush=True)
                                    denied=sp.run([ctl,"prepare-stop","--config",configs[1],"--json"],capture_output=True,text=True,timeout=30)
                                    assert denied.returncode!=0 and not json.loads(denied.stdout)["allowed"],denied
                                    print("P09/P37 concurrent pre-stop during replacement refused",denied.stdout,flush=True)
                                    break
                            except sp.SubprocessError:
                                pass
                            time.sleep(.25)
                        assert stale,"не достигнут применимый lease"
                    finally:
                        if operation.poll() is None:
                            operation.terminate()
                        operation.wait(timeout=45)
                    # Процессы остановлены как fault control, durable state
                    # остаётся на месте, включая согласованный lease.
                    for worker in workers:
                        if worker.poll() is None: worker.terminate()
                    for worker in workers:
                        worker.wait(timeout=45)
                    for i in (1,2,4): workers[i-1]=start_member(i)
                    deadline=time.monotonic()+90
                    while time.monotonic()<deadline:
                        try:
                            observed=admin(1,"replacement-status")
                            if observed.get("Lease") or set(observed["Membership"]["Voters"])=={1,2,4}:
                                break
                        except sp.SubprocessError:
                            pass
                        time.sleep(.5)
                    else:
                        raise RuntimeError("replacement authority недоступна после restart")
                    try:
                        leader_after=admin(1,"status")["Leader"]
                    except sp.SubprocessError:
                        leader_after=None
                    print(f"Replacement leader before={leader_before} after={leader_after}",flush=True)
                    if leader_before and leader_after and leader_before!=leader_after and observed.get("Lease"):
                        print("M16 leader change during outstanding replacement PASS",flush=True)
                    cmd=[ctl,"replace",nodes[2],"127.0.0.14","--config",configs[1],"--json"]
                sp.run(cmd,check=True,timeout=420)
                if args.replacement_interrupt:
                    print("M15/M18 exact resumable replacement PASS",flush=True)
                if args.replacement_unavailable:
                    print("M11/M13 combined state loss replacement PASS",flush=True)
                active_members[:]=[1,2,4]
                configs_runtime.append(work/"state/initialization/config.json")
                internal.append(json.loads(configs_runtime[3].read_text()))
                wait_all()
                print("M10 replacement authoritative:",json.dumps(admin(1,"replacement-status")),flush=True)
                if args.prestop:
                    denied=sp.run([ctl,"execute-stop","--config",configs[0],"--operation-id",last_stop_id,"--json"],capture_output=True,text=True,timeout=30)
                    assert denied.returncode!=0 and not json.loads(denied.stdout)["allowed"],denied
                    print("P30 stale stop operation after membership transition refused",denied.stdout,flush=True)
                sp.run(cmd,check=True,timeout=60)
                observed=json.loads(sp.check_output([ctl,"nodes","--config",configs[0],"--json"],text=True,timeout=30))
                assert {m["id"] for m in observed["members"]}=={1,2,4}
                print("M01 nodes authoritative inventory PASS",flush=True)
                rejected=native_request(configs[2].parent/"pki",nodes[0],dict(nodes=nodes,request=dict(action="probe",nodes=nodes,generated=False)))
                assert "error" in rejected
                print("T18 removed member authority rejected PASS",flush=True)
                ordinary(4,107)
                ordinary(1,108)
                ordinary(2,109)
                if args.ordinary_commits:
                    before_archive=admin(1,"retention-status")["ArchiveThrough"]
                    for key in range(50000,50128):
                        ordinary(active_members[key%3],key)
                        if key%8==7 and admin(1,"retention-status")["ArchiveThrough"]>before_archive:break
                    else:raise RuntimeError("F28 automatic retention after replacement not reached")
                    print("F28 automatic retention after replacement PASS",admin(1,"retention-status")["ArchiveThrough"],flush=True)
                verify_effects("M10/M20/M22/M25 exact reconciliation PASS")
                for i in active_members:
                    admin(i,"stop")
                    assert workers[i-1].wait(timeout=45)==0
                for i in active_members:
                    workers[i-1]=start_member(i)
                wait_all()
                assert {m for m in admin(1,"replacement-status")["Membership"]["Voters"]}==set(active_members)
                ordinary(4,110)
                verify_effects("M24 full restart after replacement PASS")
                for i in active_members:
                    historical_key=hashlib.sha256((internal[0]["cluster_id"] + ":baseline:1").encode()).hexdigest()[:32]
                    historical=json.loads(sql(i,f"SELECT mmdb_client.transaction_status('{historical_key}');"))
                    assert historical["decision"]=="COMMIT" and historical["completion"]=="RELEASED",historical
                print("M23 historical lookup after replacement PASS",flush=True)
            if args.ordinary_commits:
                verify_effects("F35 final user data and canonical MWS")
                evidence=[]
                for i in active_members:
                    admin(i,"compact-state",i)
                    state=Path(internal[i-1]["state_dir"])/str(i)
                    image=reconcile.snapshot(lambda f:(state/f).read_bytes());tx=image["Transactions"]
                    records,_=reconcile.ordered_records(image,old,lambda f:(state/f).read_bytes())
                    assert not tx["Maintenance"] and not tx["Pins"] and not tx["Active"]
                    assert not any(slot["Number"] and not slot["Closed"] for slots in tx.get("ExecutionPermissions",{}).values() for slot in slots)
                    evidence.append({n:{k:row.get(k) for k in ("ID","Decision","DecisionIndex","FullTransactionID","Fingerprint","Grant","SplitFloor")} for n,row in records.items()})
                    print("F35 authoritative member",i,"index",image["Index"],"release",tx["Floor"],"records",len(records),flush=True)
                assert all(item==evidence[0] for item in evidence)
                print("F35 all-voter authoritative reconciliation PASS",flush=True)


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
