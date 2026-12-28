#!/usr/bin/env python3
"""Административная оркестрация через native mTLS и первоначальную подготовку PKI."""
import argparse
import base64
import contextlib
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import pwd
import re
import secrets
import selectors
import socket
import ssl
import shutil
import subprocess
import sys
import tempfile
import threading
import time

PREFIX = Path(__file__).resolve().parents[1]
CTL = PREFIX / "bin/mmdbctl"
DEFAULT = "/etc/mmdb/mmdb.conf"


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def read(path, default=None):
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return default


def sync_directory(path):
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def durable(path, content, exclusive=False):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=".initialization-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        if exclusive:
            # Durable CAS: никакая параллельная попытка не переписывает genesis.
            os.link(temp, path)
        else:
            os.replace(temp, path)
        sync_directory(path.parent)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def save(path, value, exclusive=False):
    durable(path, json.dumps(value, sort_keys=True).encode() + b"\n", exclusive)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def command(args, *, body=None, env=None, timeout=90, allowed=(0,)):
    result = subprocess.run([str(x) for x in args], input=body, text=True,
                            capture_output=True, env=env, timeout=timeout)
    require(result.returncode in allowed, f"{Path(args[0]).name}: {result.stderr.strip()[:1200]} (exit {result.returncode})")
    return result.stdout


def resolve(host):
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*", host), "неверный адрес")
    addresses = {item[4][0] for item in socket.getaddrinfo(host, None, socket.AF_INET)}
    require(len(addresses) == 1, f"{host}: неоднозначный IPv4")
    return addresses.pop()


def local_addresses(config):
    if config.get("advertised_address"):
        addr = resolve(config["advertised_address"])
        with socket.socket() as test:
            test.bind((addr, 0))
        return {addr}
    result = json.loads(command(["ip", "-j", "-4", "addr", "show"]))
    return {entry["local"] for interface in result for entry in interface["addr_info"]}


def openssl(*args, body=None):
    return command(["openssl", *args], body=body)


def certificate_names(path):
    san = openssl("x509", "-in", path, "-noout", "-ext", "subjectAltName")
    return [entry.strip() for line in san.splitlines()[1:] for entry in line.split(",")]


def verification_flag(address):
    return "-verify_ip" if re.fullmatch(r"[0-9.]+", address) else "-verify_hostname"


def verify_certificate(ca, cert, purpose, address):
    # Первый PEM — leaf, следующие PEM предоставляют intermediate chain.
    openssl("verify", "-purpose", purpose, "-CAfile", ca, "-untrusted", cert,
            verification_flag(address), address, cert)


def infrastructure_match(names, policy, endpoint):
    identity = policy.get(endpoint, "")
    require(identity and "*" not in identity, "PEER_NOT_AUTHORIZED: bootstrap identity")
    expected = ("IP Address:" if verification_flag(identity) == "-verify_ip" else "DNS:") + identity
    return expected.lower() in {entry.lower() for entry in names}


class Agent:
    def __init__(self, path):
        self.d = read(Path(path))
        require(isinstance(self.d, dict), "отсутствует конфигурация MMDB")
        self.root = Path(self.d["state_root"])
        self.ctrl = self.root / "initialization"
        self.runtime = Path(self.d["runtime_root"])
        self.config = self.ctrl / "config.json"
        self.planfile = self.ctrl / "plan.json"

    def member(self, nodes):
        common = local_addresses(self.d).intersection(nodes)
        require(len(common) == 1, "невозможно однозначно определить локальный узел")
        return nodes.index(common.pop()) + 1

    def pki(self, generated):
        if generated:
            return self.ctrl / "ca.crt", self.ctrl / "node.crt", self.ctrl / "node.key"
        root = Path(self.d["pki_root"])
        return root / "ca.crt", root / "node.crt", root / "node.key"

    def certificate(self, generated, addr, candidate=False):
        ca, cert, key = self.pki(generated)
        require(key.stat().st_mode & 0o077 == 0, "private key должен быть закрыт от других пользователей")
        policy = self.d.get("bootstrap_peers", {}) if not generated else {}
        names = certificate_names(cert)
        identities = [entry[4:] for entry in names if entry.startswith("URI:")]
        identity = addr
        if not identities:
            require(policy, "BOOTSTRAP_POLICY_REQUIRED")
            if candidate:
                require(addr in self.d.get("replacement_addresses", []), "PEER_NOT_AUTHORIZED: candidate address")
                policy = {**policy, **{ip: ip for ip in self.d["replacement_addresses"]}}
            require([endpoint for endpoint in policy if infrastructure_match(names, policy, endpoint)] == [addr],
                    "PEER_IDENTITY_AMBIGUOUS or PEER_NOT_AUTHORIZED")
            identity = policy[addr]
        for purpose in ("sslclient", "sslserver"):
            verify_certificate(ca, cert, purpose, identity)
        require(openssl("x509", "-in", cert, "-pubkey", "-noout") ==
                openssl("pkey", "-in", key, "-pubout"), "сертификат и ключ различаются")
        if not identities:
            return dict(cluster=None, member=None, ca=ca.read_text(), bootstrap_peers=policy)
        require(len(identities) == 1 and re.fullmatch(r"urn:mmdb:[a-z][a-z0-9_-]{0,47}:[1-9][0-9]*", identities[0]),
                "MEMBERSHIP_IDENTITY_MISMATCH")
        _, _, cluster, member = identities[0].split(":")
        return dict(cluster=cluster, member=int(member), ca=ca.read_text())

    def fresh(self):
        require(not Path(self.d["legacy_config"]).exists(), "существует legacy cluster")
        require(not any(p.name != "initialization" for p in self.root.iterdir()),
                "найдены существующие данные без initialization identity")
        if self.ctrl.exists():
            require(all(p.name in ("agent.lock", "coordinator.lock", "ca.key", "ca.crt")
                        or p.name.startswith(".initialization-") for p in self.ctrl.iterdir()), "утрачена ранее опубликованная bootstrap identity")

    def runtime_config(self, plan, state, ipc, enrollment=None):
        member = enrollment["Member"] if enrollment else self.member(plan["nodes"])
        ca, cert, key = self.pki(plan["generated"] and not enrollment)
        return dict(profile="p10-local", cluster_id=plan["cluster"],
                    dynamic_membership=True, long_history=True, read_trial=True,
                    database="probe", state_dir=str(state), ipc_dir=str(ipc),
                    postgres_prefix=str(PREFIX / "pg"), tick_ms=100, operation_ms=8000,
                    log_level="info", members=[
                        dict(id=i, port=self.d["postgres_port"] + i - 1,
                             peer=f'{addr}:{self.d["peer_port"]}')
                        for i, addr in enumerate(plan["nodes"], 1)],
                    node=dict(member=member, ca=str(ca), certificate=str(cert), key=str(key),
                              principal=plan["principal"], **({"bootstrap_peers": plan["bootstrap_peers"]} if plan.get("bootstrap_peers") else {}), **({"auto_sst": True} if plan.get("auto_sst") else {}),
                              **({"learner_port": self.d["postgres_port"] + 3, "learner_enrollment": enrollment} if enrollment else {})))

    def admin(self, action, *args, allowed=(0,)):
        out = command([CTL, "cluster", action, self.config, *args], allowed=allowed)
        return json.loads(out) if out.strip().startswith("{") else out.strip()

    def probe(self, request):
        nodes = request["nodes"]
        member = self.member(nodes)
        require(os.access(self.root, os.W_OK | os.X_OK), "state directory недоступен для записи")
        for directory in (self.root, self.runtime):
            info = directory.lstat()
            require(directory.is_dir() and not directory.is_symlink() and info.st_uid == os.geteuid()
                    and info.st_mode & 0o077 == 0, "служебный каталог должен принадлежать runtime и иметь mode 0700")
        space = os.statvfs(self.root)
        require(space.f_bavail > 0 and space.f_favail > 0, "storage исчерпан")
        plan = read(self.planfile)
        if plan is None:
            self.fresh()
        else:
            require(plan["nodes"] == nodes, "конфликт состава существующего bootstrap")
        provenance = read(PREFIX / "build-provenance.json")
        stamp = read(PREFIX / "postgres-build.json")
        require(stamp and stamp.get("patch", {}).get("hook_abi") == 5
                and stamp["postgres"]["version"] == "18.4", "требуется PostgreSQL 18.4 / ABI 5")
        for relative, field in (("pg/bin/postgres", "server_sha256"),
                                ("pg/lib/postgresql/mmdb.so", "extension_sha256")):
            require(hashlib.sha256((PREFIX / relative).read_bytes()).hexdigest() == stamp[field],
                    "несовместимый SHA установленного артефакта")
        # Артефакты проверяются до публикации конфигурации bootstrap.
        completion = read(self.ctrl / "complete.json")
        if completion:
            require(plan is not None and completion == {"cluster": plan["cluster"], "profile": plan["profile"],
                                                        "binding": digest(plan)},
                    "повреждена запись completion")
        require(provenance and provenance.get("source_archive_sha256") and
                hashlib.sha256(CTL.read_bytes()).hexdigest() == provenance["controller_sha256"],
                "не совпадает identity установленного controller")
        result = dict(member=member, version=PREFIX.name, stamp=stamp["patch"],
                      source=provenance["source_archive_sha256"],
                      plan=None if plan is None else {k: plan[k] for k in ("nodes", "profile", "cluster", "generated")},
                      binding=digest(plan) if plan else None,
                      phase=(read(self.ctrl / "launch.json") or {}).get("phase"),
                      activation=read(self.ctrl / "activation.json"),
                      complete=completion is not None,
                      ports=[self.d["peer_port"], self.d["postgres_port"]])
        if not (self.ctrl / "launch.json").exists():
            with socket.socket(socket.AF_UNIX) as conn:
                conn.settimeout(3)
                conn.connect(str(self.runtime / "init.sock"))
                require(json.loads(conn.makefile().readline())["state"] in ("WAITING_FOR_INIT", "INITIALIZING"),
                        "ожидание init недоступно")
        if not request["generated"] and plan is None:
            result["certificate"] = self.certificate(False, nodes[member-1])
        return result

    @contextlib.contextmanager
    def lock(self, name):
        self.ctrl.mkdir(mode=0o700, exist_ok=True)
        sync_directory(self.root)
        # На штатной системе /run является локальной файловой системой.
        # Lock не зависит от возможного remote mount долговечного storage.
        fd = os.open(self.runtime / name, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield

    def create(self, request):
        require(not (self.ctrl / "complete.json").exists(), "bootstrap уже завершён")
        existing = read(self.planfile)
        if existing:
            require(all(existing[k] == request[k] for k in ("nodes", "profile", "generated")),
                    "конфликт ранее начатой инициализации")
            return existing
        self.fresh()
        require(self.member(request["nodes"]) == 1, "неверный координатор")
        plan = dict(version=1, nodes=request["nodes"], profile=request["profile"],
                    generated=request["generated"], auto_sst=True, cluster=request.get("cluster") or "mmdb-" + secrets.token_hex(16),
                    principal=secrets.token_hex(16),
                    password=base64.b32encode(secrets.token_bytes(20)).decode())
        if plan["generated"]:
            ca, _, _ = self.pki(True)
            key = self.ctrl / "ca.key"
            if not key.exists():
                durable(key, openssl("genpkey", "-algorithm", "ED25519").encode())
            if not ca.exists():
                durable(ca, openssl("req", "-x509", "-key", key, "-days", "3650",
                        "-subj", "/CN=MMDB cluster CA",
                        "-addext", "basicConstraints=critical,CA:TRUE",
                        "-addext", "keyUsage=critical,keyCertSign,cRLSign").encode())
            plan["ca"] = ca.read_text()
        else:
            plan["ca"] = request["ca"]
            if request.get("bootstrap_peers"):
                require(request["bootstrap_peers"] == self.d.get("bootstrap_peers") and
                        set(request["bootstrap_peers"]) == set(plan["nodes"]), "PEER_NOT_AUTHORIZED")
                plan["bootstrap_peers"] = request["bootstrap_peers"]
        save(self.planfile, plan, exclusive=True)
        return plan

    def reserve(self, plan):
        require(plan["version"] == 1 and plan["profile"] in ("sequential", "multimaster")
                and isinstance(plan.get("auto_sst", False), bool)
                and len(plan["nodes"]) == len(set(plan["nodes"])) == 3
                and plan["nodes"] == sorted(plan["nodes"], key=ipaddress.IPv4Address)
                and re.fullmatch(r"[a-z][a-z0-9_-]{0,47}", plan["cluster"])
                and re.fullmatch(r"[0-9a-f]{32}", plan["principal"])
                and re.fullmatch(r"[A-Z2-7]{32}", plan["password"]),
                "несовместимая bootstrap запись")
        self.member(plan["nodes"])
        if plan.get("bootstrap_peers"):
            require(not plan["generated"] and plan["bootstrap_peers"] == self.d.get("bootstrap_peers")
                    and set(plan["bootstrap_peers"]) == set(plan["nodes"]), "PEER_NOT_AUTHORIZED")
        existing = read(self.planfile)
        if existing:
            require(existing == plan, "несовместимая durable bootstrap identity")
        else:
            self.fresh()
            save(self.planfile, plan, exclusive=True)
        return digest(plan)

    def perform(self, request):
        action = request["action"]
        if action == "probe":
            return self.probe(request)
        if action in ("candidate-info", "enroll"):
            import membership
            with self.lock("agent.lock"):
                return membership.candidate(self, request)
        with self.lock("agent.lock"):
            if action == "create":
                return self.create(request)
            if action == "reserve":
                return self.reserve(request["plan"])
            plan = read(self.planfile)
            require(plan is not None and digest(plan) == request["binding"], "неверный bootstrap binding")
            member = self.member(plan["nodes"])
            if (self.ctrl / "complete.json").exists():
                require(action in ("phase", "admin", "done", "progress"),
                        "bootstrap полномочия завершены")
            if action == "csr":
                _, _, key = self.pki(True)
                if not key.exists():
                    durable(key, openssl("genpkey", "-algorithm", "ED25519").encode())
                return openssl("req", "-new", "-key", key, "-subj", f"/CN=MMDB member {member}")
            if action == "sign":
                require(member == 1 and plan["generated"], "неверный CA owner")
                target = int(request["member"])
                require(1 <= target <= 3, "неверный member")
                csr = self.ctrl / f"request-{target}.csr"
                cert = self.ctrl / f"issued-{target}.crt"
                durable(csr, request["csr"].encode())
                openssl("req", "-in", csr, "-verify", "-noout")
                ext = self.ctrl / f"extensions-{target}.conf"
                durable(ext, (f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                              f"extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=IP:{plan['nodes'][target-1]},URI:urn:mmdb:{plan['cluster']}:{target}\n").encode())
                if not cert.exists():
                    durable(cert, openssl("x509", "-req", "-in", csr, "-CA", self.ctrl / "ca.crt",
                            "-CAkey", self.ctrl / "ca.key", "-set_serial", str(target),
                            "-days", "365", "-extfile", ext).encode())
                require(openssl("req", "-in", csr, "-pubkey", "-noout") ==
                        openssl("x509", "-in", cert, "-pubkey", "-noout"), "конфликт CSR")
                return cert.read_text()
            if action == "cert":
                ca, cert, _ = self.pki(True)
                durable(ca, plan["ca"].encode())
                durable(cert, request["certificate"].encode())
                self.validate_certificate(plan, member)
                return True
            if action == "bootstrap":
                self.validate_certificate(plan, member)
                return self.bootstrap(plan)
            if action == "prepare-final":
                status = self.admin("status")
                global_state = status["Global"]
                require(status["Quorum"] and not global_state["Active"] and not global_state.get("Pending")
                        and global_state["Sequence"] == global_state["RequiredWatermark"], "runtime ещё не quiescent")
                archive = self.admin("retention-status")
                require(archive["ActiveArchiveVersion"] >= 2, "архив не активирован")
                require(not archive["ActiveTransaction"] and not archive["OutstandingRetries"]
                        and not archive["MembershipOrMaintenance"], "нет точной quiescence")
                proof = {"binding": digest(plan), "archive": archive["ActiveArchiveVersion"],
                         "archive_digest": archive["ActiveArchiveDigest"], "archive_index": archive["ActiveArchiveIndex"],
                         "released": archive["Released"], "epoch": archive["Epoch"]}
                require(proof["archive_digest"] and proof["archive_index"] and
                        proof["released"] == global_state["RequiredWatermark"], "не совпадает archive authority")
                save(self.ctrl / "activation.json", proof)
                return proof
            if action == "launch":
                phase = request["phase"]
                old = read(self.ctrl / "launch.json")
                self.admin("installation-check")
                if old and old["phase"] == phase:
                    return True
                if phase == "prepare":
                    require(old is None, "нельзя вернуться к прежнему профилю")
                else:
                    activation = read(self.ctrl / "activation.json")
                    require(activation and activation["binding"] == digest(plan), "отсутствует durable activation proof")
                    if phase == "hold":
                        require(old and old["phase"] == "prepare", "неверный переход к остановке")
                    else:
                        require(phase == plan["profile"] and old and old["phase"] == "hold",
                                "неверный переход к активации")
                        observed = read(self.runtime / "phase.json")
                        require(observed and observed["phase"] == "hold", "старый runtime ещё не остановлен")
                save(self.ctrl / "launch.json", dict(version=1, config=str(self.config), phase=phase))
                return True
            if action == "phase":
                return read(self.runtime / "phase.json")
            if action == "admin":
                operation = request["operation"]
                reads = ("status", "readiness", "retention-status")
                allowed = reads if (self.ctrl / "complete.json").exists() else reads + (
                    "checkpoint-v3", "retention-baseline", "retention-start", "archive-stage",
                    "archive-retire", "archive-anchor", "archive-delta-stage", "archive-delta-ack", "compact-state")
                require(operation in allowed, "операция вне init contract")
                return self.admin(operation, *request.get("args", []), allowed=tuple(request.get("allowed", [0])))
            if action == "seed":
                return self.seed(plan, request["stage"])
            if action == "progress":
                path = self.ctrl / "progress.json"
                if "value" in request:
                    require(member == 1 and not (self.ctrl / "complete.json").exists(), "неверный координатор или bootstrap завершён")
                    save(path, request["value"])
                return read(path, {})
            if action == "done":
                completion = {"cluster": plan["cluster"], "profile": plan["profile"], "binding": digest(plan)}
                old = read(self.ctrl / "complete.json")
                if old is not None:
                    require(old == completion, "конфликт completion")
                    return True
                phase = read(self.runtime / "phase.json")
                require(phase and phase["phase"] == plan["profile"], "профиль ещё не активен")
                self.admin("readiness")
                save(self.ctrl / "complete.json", completion, exclusive=True)
                return True
            raise RuntimeError("неизвестная административная операция")

    def validate_certificate(self, plan, member):
        cert = self.certificate(plan["generated"], plan["nodes"][member-1])
        expected = (dict(cluster=None, member=None, ca=plan["ca"], bootstrap_peers=plan["bootstrap_peers"])
                    if plan.get("bootstrap_peers") else dict(cluster=plan["cluster"], member=member, ca=plan["ca"]))
        require(cert == expected,
                "сертификат не соответствует bootstrap identity")

    def bootstrap(self, plan, enrollment=None):
        attempt = read(self.ctrl / "attempt.json")
        if attempt:
            config = self.runtime_config(plan, attempt["state"], attempt["ipc"], enrollment)
            saved_config = read(self.config)
            if (Path(attempt["state"]) / "installation.json").exists():
                require(saved_config == config, "конфликт сохранённого config")
            if (Path(attempt["state"]) / "installation.json").exists():
                self.admin("installation-check")
                return True
            require(not (self.ctrl / "launch.json").exists(), "утрачена опубликованная installation")
            # Не удаляем частично созданный PGDATA и не запускаем второй postmaster.
            data = Path(attempt["state"]) / str(config["node"]["member"]) / "data"
            if (data / "postmaster.pid").exists():
                result = subprocess.run([PREFIX / "pg/bin/pg_ctl", "-D", data, "status"],
                                        capture_output=True, timeout=10)
                if result.returncode == 0:
                    pidfile = (data / "postmaster.pid").read_text().splitlines()
                    pid = int(pidfile[0])
                    require(pid > 1 and Path(pidfile[1]) == data, "неверный postmaster binding")
                    proc = Path("/proc") / str(pid)
                    argv = proc.joinpath("cmdline").read_bytes().split(b"\0")
                    require(proc.stat().st_uid == os.geteuid()
                            and os.fsencode(PREFIX / "pg/bin/postgres") in argv
                            and os.fsencode(data) in argv, "не подтверждена identity временного postmaster")
                    command([PREFIX / "pg/bin/pg_ctl", "-D", data, "-m", "fast", "-w", "stop"])
                else:
                    require(result.returncode == 3, "не установлен исход временного postmaster")
        suffix = "" if attempt is None else "-" + secrets.token_hex(4)
        attempt = dict(state=str(self.root / ("state" + suffix)),
                       ipc=str(self.runtime / ("ipc" + suffix)))
        save(self.ctrl / "attempt.json", attempt)
        save(self.config, self.runtime_config(plan, attempt["state"], attempt["ipc"], enrollment))
        self.admin("init-check")
        command([CTL, "cluster", "bootstrap", self.config],
                env=dict(os.environ, MMDB_BOOTSTRAP_PASSWORD=plan["password"]), timeout=240)
        self.admin("installation-check")
        return True

    def seed(self, plan, stage):
        require(stage in (1, 2), "неверная стадия baseline")
        config = read(self.config)
        member = config["node"]["member"]
        def sql(statement):
            return command([PREFIX / "pg/bin/psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                            "-h", "127.0.0.1", "-p", config["members"][member-1]["port"],
                            "-U", "mmdb_user", "-d", "probe", "-f", "-"], body=statement,
                           env=dict(os.environ, PGPASSFILE=str(Path(config["state_dir"]) / "client.pgpass"), PGSSLMODE="require"))
        for attempt in range(3):
            suffix = "" if attempt == 0 else f":retry{attempt}"
            key = hashlib.sha256(f"{plan['cluster']}:baseline:{stage}{suffix}".encode()).hexdigest()[:32]
            intent = hashlib.sha256(f"{key}:effect".encode()).hexdigest()
            def outcome():
                return json.loads(sql(f"SELECT mmdb_client.transaction_status('{key}');\n").splitlines()[0])
            decision = outcome()
            if decision["decision"] == "ABORT" and decision["completion"] == "RELEASED":
                continue
            if decision["decision"] in ("NOT_FOUND", "UNDECIDED"):
                # Регистрация и BEGIN используют одну PostgreSQL session.
                # При повторе служебной операции сначала проверяем exact исход
                # и отсутствие действующего grant; пользовательский SQL не повторяется.
                global_state = self.admin("status")
                if not global_state["Quorum"] or global_state["Global"]["Active"] or global_state["Global"].get("Pending"):
                    return decision
                effect = ("INSERT INTO accounts(id,shard,amount) VALUES(1000000000,1,1)" if stage == 1
                          else "DELETE FROM accounts WHERE id=1000000000")
                sql(f"SELECT mmdb_client.register_transaction('{key}','{intent}');\n/*mmdb:key={key}*/ BEGIN;\n{effect};\nCOMMIT;\n")
                decision = outcome()
            if decision["decision"] != "ABORT" or decision["completion"] != "RELEASED":
                return decision
        raise RuntimeError("исчерпаны три согласованно отменённые служебные попытки baseline")


class SSH:
    def __init__(self, config):
        self.config = config
        self.hosts = {}
        self.guard = None

    def args(self, host, lock=False):
        args = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=5",
                "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=2"]
        if self.config.get("ssh_config"):
            args += ["-F", self.config["ssh_config"]]
        remote = "runuser -u mmdb-preview -- /usr/bin/mmdbctl init-agent"
        return args + ["--", self.hosts.get(host, host), remote + (" --lock" if lock else "")]

    def check_guard(self):
        if self.guard is not None:
            process, lost = self.guard
            require(not lost.is_set() and process.poll() is None, "утрачено соединение с координатором init")

    def call(self, host, request):
        try:
            self.check_guard()
            result = json.loads(command(self.args(host), body=json.dumps(request), timeout=300))["result"]
            self.check_guard()
            return result
        except Exception as exc:
            raise RuntimeError(f"{host}: {request['action']}: {exc}") from exc

    @contextlib.contextmanager
    def lock(self, host):
        with subprocess.Popen(self.args(host, True), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              text=True) as process:
            finished = threading.Event()
            lost = threading.Event()
            heartbeat = None
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(process.stdout, selectors.EVENT_READ)
                    require(selector.select(timeout=15), f"{host}: координатор не ответил")
                    require(process.stdout.readline().strip() == "LOCKED",
                            f"{host}: координатор недоступен или init уже выполняется")
                self.guard = process, lost
                def keep_lock():
                    while not finished.wait(5):
                        try:
                            process.stdin.write("PING\n")
                            process.stdin.flush()
                        except (OSError, ValueError):
                            lost.set()
                            return
                heartbeat = threading.Thread(target=keep_lock, daemon=True)
                heartbeat.start()
                yield
            finally:
                self.guard = None
                finished.set()
                if heartbeat is not None:
                    heartbeat.join(timeout=5)
                try:
                    process.stdin.close()
                except OSError:
                    pass
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


def wait_for(description, check, seconds=100):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (RuntimeError, subprocess.SubprocessError, OSError) as exc:
            last = exc
        time.sleep(.25)
    raise RuntimeError(f"{description}: истекло ожидание, {last or 'условие не достигнуто'}")


class Native:
    """Прямой mTLS к supervisor, локальный оператор читает установленную PKI."""
    def __init__(self, config, generated=False):
        self.config = config
        self.hosts = {}
        self.guard = None
        root = Path(config["state_root"]) / "initialization" if generated else Path(config["pki_root"])
        try:
            self.tls = ssl.create_default_context(cafile=str(root / "ca.crt"))
            self.tls.minimum_version = ssl.TLSVersion.TLSv1_3
            self.tls.load_cert_chain(str(root / "node.crt"), str(root / "node.key"))
            names = certificate_names(root / "node.crt")
            identities = [entry[4:] for entry in names if entry.startswith("URI:")]
            self.policy = config.get("bootstrap_peers", {}) if not identities else {}
            self.cluster = None
            if identities:
                require(len(identities) == 1 and re.fullmatch(r"urn:mmdb:[a-z][a-z0-9_-]{0,47}:[123]", identities[0]),
                        "MEMBERSHIP_IDENTITY_MISMATCH")
                self.cluster = identities[0].rsplit(":", 1)[0]
            else:
                require(self.policy, "BOOTSTRAP_POLICY_REQUIRED")
        except (OSError, ssl.SSLError, KeyError) as exc:
            raise RuntimeError("management PKI недоступна или недействительна; установите ca.crt, node.crt и node.key") from exc

    def connect(self, host, request=None, lock=False):
        sock = socket.create_connection((host, self.config.get("management_port", 57432)), timeout=10)
        conn = sock
        try:
            nodes = sorted(self.hosts, key=ipaddress.IPv4Address)
            if self.policy:
                require(set(nodes) == set(self.policy), "PEER_NOT_AUTHORIZED: bootstrap topology")
            requested = self.hosts[host] if self.policy else host
            conn = self.tls.wrap_socket(sock, server_hostname=requested)
            san = conn.getpeercert().get("subjectAltName", ())
            identities = [value for kind, value in san if kind == "URI"]
            if self.policy:
                names = [("IP Address" if kind == "IP Address" else kind) + ":" + value for kind, value in san]
                require(not identities and [endpoint for endpoint in nodes if infrastructure_match(names, self.policy, endpoint)] == [host],
                        "PEER_NOT_AUTHORIZED or PEER_IDENTITY_AMBIGUOUS")
                require(infrastructure_match(names, {host: requested}, host), "CERTIFICATE_DNS_OR_IP_MISMATCH")
            else:
                require(identities == [f"{self.cluster}:{nodes.index(host)+1}"], "MEMBERSHIP_IDENTITY_MISMATCH")
            conn.settimeout(300)
            conn.sendall(json.dumps(dict(nodes=nodes, lock=lock, request=request)).encode()+b"\n")
            return conn
        except BaseException:
            conn.close()
            raise

    def check_guard(self):
        if self.guard is not None:
            require(not self.guard.is_set(), "утрачено соединение с координатором init")

    def call(self, host, request):
        try:
            self.check_guard()
            with self.connect(host, request) as conn, conn.makefile("rb") as stream:
                raw = stream.readline(4*1024*1024+1)
                require(len(raw) <= 4*1024*1024, "management response слишком велик")
                response = json.loads(raw)
                require("result" in response, response.get("error", "management response rejected"))
            self.check_guard()
            return response["result"]
        except (OSError, ValueError, RuntimeError) as exc:
            raise RuntimeError(f"{host}: {request['action']}: {exc}") from exc

    @contextlib.contextmanager
    def lock(self, host):
        with self.connect(host, lock=True) as conn, conn.makefile("rb") as stream:
            require(stream.readline(256) == b"LOCKED\n", f"{host}: coordinator lock rejected")
            finished = threading.Event()
            lost = threading.Event()
            self.guard = lost
            def heartbeat():
                while not finished.wait(5):
                    try:
                        conn.sendall(b"PING\n")
                    except OSError:
                        lost.set()
                        return
            worker = threading.Thread(target=heartbeat, daemon=True)
            worker.start()
            try:
                yield
            finally:
                finished.set()
                worker.join(timeout=5)
                self.guard = None


class CertificatesPrepared(Exception):
    pass


def initialize(args):
    try:
        return initialize_once(args)
    except CertificatesPrepared:
        args.native_generated = True
        return initialize_once(args)


def initialize_once(args):
    config = read(Path(args.config))
    hosts = {resolve(host): host for host in args.hosts}
    nodes = sorted(hosts, key=ipaddress.IPv4Address)
    require(len(set(nodes)) == 3, "нужны три различных адреса")
    require(len(local_addresses(config).intersection(nodes)) == 1, "init выполняется с одного из участников")
    native_generated = getattr(args, "native_generated", False)
    existing_plan = read(Path(config["state_root"]) / "initialization" / "plan.json", {})
    if args.generate_certs and existing_plan.get("generated") and (Path(config["state_root"]) / "initialization" / "complete.json").exists():
        native_generated = True
        args.native_generated = True
    if args.generate_certs and not native_generated:
        require(shutil.which("ssh"), "--generate-certs требует optional openssh-clients и доверенный SSH")
        ssh = SSH(config)
    else:
        existing_plan = read(Path(config["state_root"]) / "initialization" / "plan.json", {})
        ssh = Native(config, generated=native_generated or existing_plan.get("generated", False))
    ssh.hosts = hosts
    first = nodes[0]
    def discover():
        return [ssh.call(node, dict(action="probe", nodes=nodes, generated=args.generate_certs or getattr(args, "native_generated", False))) for node in nodes]
    probes = discover()
    require([p["member"] for p in probes] == [1, 2, 3], "конфликт member identity")
    require(len({p["version"] for p in probes}) == 1 and len({p["source"] for p in probes}) == 1 and len({digest(p["stamp"]) for p in probes}) == 1 and len({tuple(p["ports"]) for p in probes}) == 1,
            "несовместимые версии или порты")
    existing = [p["plan"] for p in probes if p["plan"]]
    require(len({p["binding"] for p in probes if p["binding"]}) <= 1, "конфликт durable bootstrap binding")
    require(not existing or probes[0]["plan"] is not None, "утрачена identity координатора; требуется membership recovery")
    require(len(existing) == 3 or not any(p["phase"] or p["complete"] for p in probes),
            "утрачена identity существующего участника; требуется membership recovery")
    profile = args.profile or (existing[0]["profile"] if existing else "sequential")
    generated = args.generate_certs or (existing[0]["generated"] if existing else False)
    require(all(p["nodes"] == nodes and p["profile"] == profile and p["generated"] == generated for p in existing),
            "конфликт ранее начатой инициализации")
    request = dict(action="create", nodes=nodes, profile=profile, generated=generated)
    if not generated and not existing:
        certs = [p["certificate"] for p in probes]
        require(len({p["ca"] for p in certs}) == 1, "несовместимые CA")
        if getattr(ssh, "policy", None):
            require(all(p.get("bootstrap_peers") == ssh.policy and p["member"] is None for p in certs),
                    "PEER_NOT_AUTHORIZED: bootstrap policies differ")
            request.update(bootstrap_peers=ssh.policy, cluster="", ca=certs[0]["ca"])
        else:
            require([p["member"] for p in certs] == [1, 2, 3] and len({p["cluster"] for p in certs}) == 1,
                    "несовместимые сертификаты")
            request.update(cluster=certs[0]["cluster"], ca=certs[0]["ca"])
    if args.dry_run:
        return dict(state="VALIDATED", nodes=nodes, profile=profile)
    if len(existing) == 3 and all(p["complete"] for p in probes):
        require(len({p["cluster"] for p in existing}) == 1, "конфликт cluster identity")
        return dict(state="ALREADY_INITIALIZED", cluster_id=existing[0]["cluster"], nodes=nodes, profile=profile)
    with ssh.lock(first):
        # Повторный preflight под coordinator lock закрывает гонку двух init.
        probes = discover()
        require(len({p["version"] for p in probes}) == 1 and len({p["source"] for p in probes}) == 1
                and len({digest(p["stamp"]) for p in probes}) == 1
                and len({tuple(p["ports"]) for p in probes}) == 1,
                "несовместимая установка под coordinator lock")
        current = [p for p in probes if p["plan"]]
        require(not current or probes[0]["plan"] is not None,
                "утрачена identity координатора; требуется membership recovery")
        require(len(current) == 3 or not any(p["phase"] or p["complete"] for p in probes),
                "утрачена identity существующего участника; требуется membership recovery")
        require(len({p["binding"] for p in current}) <= 1 and
                all(p["plan"]["nodes"] == nodes and p["plan"]["profile"] == profile
                    and p["plan"]["generated"] == generated for p in current),
                "конфликт bootstrap под coordinator lock")
        if len(current) == 3 and all(p["complete"] for p in probes):
            return dict(state="ALREADY_INITIALIZED", cluster_id=current[0]["plan"]["cluster"], nodes=nodes, profile=profile)
        if all(p["activation"] for p in probes):
            require(len({digest(p["activation"]) for p in probes}) == 1, "расхождение activation proof")
            plan = {"cluster": current[0]["plan"]["cluster"]}
            binding = current[0]["binding"]
        else:
            plan = ssh.call(first, request)
            binding = digest(plan)
        def call(node, action, **kwargs):
            return ssh.call(node, dict(action=action, binding=binding, **kwargs))
        def stage(message):
            print(message, file=sys.stderr, flush=True)
        def admin(node, op, *values, allowed=(0,)):
            return call(node, "admin", operation=op, args=values, allowed=allowed)
        def ready():
            for i, node in enumerate(nodes, 1):
                status = admin(node, "status")
                if not status["Quorum"] or not any(m["Eligible"] and m["Member"]["id"] == i for m in status["Members"]):
                    return False
            return True
        def final_ready():
            for node in nodes:
                phase = call(node, "phase")
                if not phase or phase["phase"] != profile:
                    return False
                health = admin(node, "readiness", allowed=(0, 1, 2))
                if not health["authoritative"] or not health["members"] or any(
                        entry["admission"] != "eligible_at_observation" for entry in health["members"]):
                    return False
            return ready()
        def activate(phases):
            stage("Остановка подготовительного профиля")
            for node, phase in zip(nodes, phases):
                if phase == "prepare":
                    call(node, "launch", phase="hold")
            def stopped():
                return all((observed := call(node, "phase")) and observed["phase"] in ("hold", profile)
                           for node in nodes)
            wait_for("остановка подготовительного runtime", stopped)
            stage("Активация профиля")
            for node in nodes:
                observed = call(node, "phase")
                if observed and observed["phase"] == "hold":
                    call(node, "launch", phase=profile)
            wait_for("финальная READY", final_ready)
            for node in nodes:
                wait_for(f"завершение init {node}", lambda: call(node, "done"))
            return dict(state="READY", cluster_id=plan["cluster"], nodes=nodes, profile=profile)
        if all(p["activation"] for p in probes):
            return activate([p["phase"] for p in probes])
        stage("Резервирование единой identity")
        for node in nodes:
            require(ssh.call(node, dict(action="reserve", plan=plan)) == binding, "конфликт reservation")
        if generated and not isinstance(ssh, Native):
            stage("Подготовка сертификатов")
            for i, node in enumerate(nodes, 1):
                csr = call(node, "csr")
                cert = call(first, "sign", member=i, csr=csr)
                call(node, "cert", certificate=cert)
            raise CertificatesPrepared()
        stage("Инициализация PostgreSQL")
        for node in nodes:
            call(node, "bootstrap")
        for node in nodes:
            call(node, "launch", phase="prepare")
        stage("Ожидание quorum и READY")
        wait_for("READY", ready)
        progress = call(first, "progress")
        def ensure_anchor():
            # После archive-retire независимые copies могут ещё не иметь
            # применимой READY. Проверяем согласованный anchor перед retry.
            status = admin(first, "retention-status")
            if status["ArchiveAnchor"]["Index"]:
                return True
            if not ready():
                return False
            anchor = admin(first, "archive-anchor", 1)
            return bool(anchor["Index"])
        def recorded(key, value):
            progress[key] = value
            call(first, "progress", value=progress)
        for version in (1, 2):
            if admin(first, "retention-status")["ActiveArchiveVersion"] >= version:
                if version == 1 and not progress.get("anchor"):
                    wait_for("подтверждение archive anchor", ensure_anchor)
                    recorded("anchor", True)
                continue
            stage(f"Подготовка recovery baseline и archive {version}")
            outcome = wait_for("исход служебной транзакции",
                               lambda: (x if (x := call(first, "seed", stage=version))["completion"] == "RELEASED" else False))
            require(outcome["decision"] == "COMMIT", "служебная транзакция не завершилась COMMIT")
            wait_for("READY baseline", ready)
            cpkey = f"checkpoint{version}"
            if cpkey not in progress:
                recorded(cpkey, admin(first, "checkpoint-v3", 1)["Manifest"]["ID"])
            cp = progress[cpkey]
            for i, node in enumerate(nodes[1:], 2):
                admin(node, "checkpoint-v3", i, cp)
            for i, node in enumerate(nodes, 1):
                admin(node, "retention-baseline", i, cp)
            admin(first, "retention-start", cp, f"initialization-{version}", admin(first, "retention-status")["Epoch"])
            def published():
                return all(admin(node, "retention-status")["Local"].get("Published") for node in nodes)
            wait_for("публикация baseline", published)
            if version == 1:
                for i, node in enumerate(nodes, 1):
                    admin(node, "archive-stage", i)
            else:
                admin(first, "archive-delta-stage", 1)
                for i, node in enumerate(nodes, 1):
                    admin(node, "archive-delta-ack", i)
            admin(first, "archive-retire", 1)
            require(admin(first, "retention-status")["ActiveArchiveVersion"] >= version, "архив не активирован")
            if version == 1:
                wait_for("подтверждение archive anchor", ensure_anchor)
                recorded("anchor", True)
        for i, node in enumerate(nodes, 1):
            wait_for("compact-state", lambda: admin(node, "compact-state", i) or True)
        proofs = [wait_for(f"quiescence {node}", lambda: call(node, "prepare-final")) for node in nodes]
        require(len({digest(proof) for proof in proofs}) == 1, "расхождение activation proof")
        return activate(["prepare"] * 3)


def local_status(args, action):
    agent = Agent(args.config)
    launch = read(agent.ctrl / "launch.json")
    config = Path(agent.d["legacy_config"]) if Path(agent.d["legacy_config"]).exists() else agent.config
    if (launch is None or launch["phase"] == "hold") and not Path(agent.d["legacy_config"]).exists():
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(3)
            conn.connect(str(agent.runtime / "init.sock"))
            return json.loads(conn.makefile().readline()), 0 if action == "health" else 2
    uid = agent.root.stat().st_uid
    cmd = [CTL, "cluster", "health" if action == "health" else "status", config]
    if os.geteuid() != uid:
        cmd = (["runuser", "-u", pwd.getpwuid(uid).pw_name, "--"] if os.geteuid() == 0 else
               ["sudo", "-n", "-u", pwd.getpwuid(uid).pw_name]) + cmd
    result = subprocess.run([str(x) for x in cmd], capture_output=True, text=True, timeout=15)
    require(bool(result.stdout), result.stderr.strip() or "локальный runtime недоступен")
    value = json.loads(result.stdout)
    if action == "health":
        return value, result.returncode
    quorum = bool(value.get("Quorum"))
    global_state = value.get("Global", {})
    released = global_state.get("RequiredWatermark") if quorum else None
    observations = {item["Origin"]["Member"]: item for item in global_state.get("CurrentReadiness", [])
                    if item.get("Origin", {}).get("Member")}
    configured = {item["Member"]["id"]: item for item in value.get("Members", [])}
    member_state = None
    if quorum and agent.config == config:
        try:
            from membership import local_admin
            member_state = local_admin(agent, "replacement-status")
        except (RuntimeError, OSError, subprocess.SubprocessError):
            pass
    inventory = {member: item["Member"].get("peer") for member, item in configured.items()}
    roles = {}
    if member_state:
        membership = member_state["Membership"]
        bindings = membership.get("Bindings", [{}, {}, {}])
        genesis = {m["id"]: m["peer"] for m in read(config)["members"]}
        inventory = {member: bindings[i].get("Endpoint") or genesis.get(member)
                     for i, member in enumerate(membership["Voters"]) if member}
        roles = {member: "voter" for member in inventory}
        if membership["Learner"]:
            learner = membership["Learner"]
            inventory[learner] = membership["Operation"].get("Binding", {}).get("Endpoint") or genesis.get(learner)
            roles[learner] = "learner"
    members = []
    for member, peer in sorted(inventory.items()):
        item = configured.get(member, {})
        agreed = observations.get(member) if quorum else None
        watermark = agreed["Watermark"] if agreed and agreed.get("EvidenceVersion") else None
        local_recovery = item.get("Recovery", {}) if item.get("GCS") else {}
        fallback = item.get("Fallback", {}) if item.get("GCS") else {}
        pins = [pin for pin in (global_state.get("Lifecycle", {}).get("Pins") or {}).values()
                if quorum and pin.get("Receiver", {}).get("Member") == member]
        donors = sorted({pin["Donor"]["Member"] for pin in pins if pin.get("Donor", {}).get("Member")})
        members.append(dict(id=member, peer=peer, role="leader" if quorum and value.get("Leader") == member else roles.get(member, "unknown"),
                            agreed_ready=agreed.get("Ready") if agreed else None,
                            local_eligible=item.get("Eligible") if item.get("GCS") else None,
                            agreed_lag=released-watermark if released is not None and watermark is not None and watermark <= released else None,
                            recovery_phase=local_recovery.get("Phase"),
                            recovery_mode=fallback.get("Path") or ("S1" if any(p.get("Certified") for p in pins) else None),
                            recovery_donors=donors if quorum else None,
                            recovery_pins=pins if quorum else None,
                            local_watermark=local_recovery.get("LocalWatermark"),
                            recovery_error=fallback.get("LastError") or local_recovery.get("LastError") or None))
    local_id = read(config).get("node", {}).get("member")
    local_ready = any(m["id"] == local_id and m["local_eligible"] for m in members)
    local = next((item for item in value.get("Members", []) if item["Member"]["id"] == local_id), {})
    recovery = local.get("Recovery", {})
    admission = None
    admission_reason = None
    readiness_authoritative = None
    if action == "status" and quorum and local_ready:
        ready_cmd = ["readiness" if str(part) == "status" else part for part in cmd]
        observed = subprocess.run([str(x) for x in ready_cmd], capture_output=True, text=True, timeout=5)
        if observed.stdout:
            evidence = json.loads(observed.stdout)
            local_health = next((item for item in evidence.get("members", [])
                                 if item["member"] == local_id), {})
            admission = local_health.get("admission")
            admission_reason = local_health.get("reason")
            readiness_authoritative = evidence.get("authoritative")
        local_ready = observed.returncode == 0
    state = "READY" if quorum and local_ready else "DEGRADED"
    maintenance = global_state.get("Lifecycle", {}).get("Maintenance")
    if quorum and maintenance and maintenance.get("Target", {}).get("Member") == local_id:
        state = "MAINTENANCE"
    elif recovery.get("Phase") == "FAILED":
        state = "FAILED"
    elif recovery.get("Phase") in ("ASSESSING", "RECONCILING", "CATCHING_UP", "RESTORING", "RESTORE_REQUIRED", "VALIDATING"):
        state = "RECOVERING"
    elif not local.get("GCS"):
        state = "STARTING"
    if launch and not (agent.ctrl / "complete.json").exists() and not (agent.ctrl / "deployment.json").exists():
        state = "INITIALIZING"
    return dict(version=1, state=state, cluster_id=value.get("Cluster"), quorum=quorum,
                authoritative=quorum, profile=launch["phase"] if launch else None,
                released=released, admission=admission, admission_reason=admission_reason,
                readiness_authoritative=readiness_authoritative, recovery_phase=recovery.get("Phase"), members=members,
                replacement_progress=value.get("Replacement"),
                membership_authoritative=member_state is not None,
                membership_epoch=member_state["Membership"]["Epoch"] if member_state else None,
                membership_operation=member_state["Membership"]["Operation"] if member_state else None,
                membership_lease=member_state.get("Lease") if member_state else None), 0 if state == "READY" else 2



STOP_ACTIONS = ("can-stop", "prepare-stop", "cancel-stop", "stop-status", "execute-stop")


def stop_reason(message):
    if message == "SURVIVOR_NOT_READY":
        return message
    for fragment, code in (
        ("maintenance_occupied", "STOP_ALREADY_RESERVED"),
        ("recovery_dependency", "RECOVERY_IN_PROGRESS"),
        ("operation_pending", "CLOSURE_OR_TRANSACTION_PENDING"),
        ("insufficient_healthy_participants", "SURVIVOR_NOT_READY"),
        ("не подтвердил readiness", "SURVIVOR_NOT_READY"),
        ("оставшихся участников", "SURVIVOR_NOT_READY"),
        ("stale_stop_authority", "STALE_AUTHORITY"),
        ("stale_maintenance", "STALE_AUTHORITY"),
        ("stop_already_executing", "STOP_ALREADY_EXECUTING"),
        ("stop_not_prepared", "STOP_NOT_PREPARED"),
        ("lifecycle_capacity_or_reuse", "OPERATION_REUSED_OR_CAPACITY"),
        ("нет лидера", "INSUFFICIENT_QUORUM"),
        ("unknown", "OPERATION_UNKNOWN"),
    ):
        if fragment in message:
            return code
    return "AUTHORITATIVE_UNAVAILABLE"


def planned_stop(args):
    from membership import local_admin
    result = dict(version=1, allowed=False, node=None, cluster_id=None,
                  operation_id=args.operation_id, state="UNKNOWN", reason=None,
                  available_voters=None, remaining_voters=None, required_voters=2)
    try:
        agent = Agent(args.config)
        legacy = Path(agent.d["legacy_config"])
        if legacy.exists():
            agent.config = legacy
        cfg = read(agent.config)
        require(cfg and cfg.get("node"), "отсутствует identity участника")
        member = cfg["node"]["member"]
        result.update(node=member, cluster_id=cfg["cluster_id"])
    except (RuntimeError, ValueError, KeyError, OSError) as exc:
        result.update(reason="INVALID_CONFIGURATION", detail=str(exc))
        return result, 2

    def fail(reason, detail=None, code=1):
        result.update(reason=reason, detail=detail)
        return result, code

    def status():
        return local_admin(agent, "maintenance", member).get("Maintenance")

    def observe(lease):
        if lease is None:
            result.update(state="NONE")
            return
        result.update(operation_id=lease["ID"], target_member=lease["Target"]["Member"],
                      membership_epoch=lease["Target"]["Epoch"], agreed_index=lease["Index"],
                      state={"STOP_ALLOWED": "PREPARED", "STOP_EXECUTING": "EXECUTING"}.get(lease["Phase"], lease["Phase"]))

    try:
        lease = status()
        if args.action == "can-stop":
            assessment = local_admin(agent, "can-stop", member)
            result.update(allowed=assessment["allowed"], state="OBSERVED",
                          reason=None if assessment["allowed"] else stop_reason(assessment["reason"]))
            if result["allowed"]:
                result.update(available_voters=3, remaining_voters=2)
            return result, 0 if result["allowed"] else 1
        observe(lease)
        if args.action == "stop-status":
            if args.operation_id:
                exact = local_admin(agent, "stop-status", member, args.operation_id)
                result["operation_id"] = args.operation_id
                if exact.get("Lease") is not None:
                    observe(exact["Lease"])
                else:
                    for field in ("target_member", "membership_epoch", "agreed_index"):
                        result.pop(field, None)
                    result.update(state="INACTIVE" if exact["Used"] else "UNKNOWN", reason="OPERATION_NOT_ACTIVE")
                    return result, 0 if exact["Used"] else 1
            # Наблюдение не выдаёт право остановки.
            return result, 0
        if lease and (lease["Target"]["Member"] != member or lease["Phase"] == "REPLACEMENT_AUTHORIZED"):
            return fail("STOP_ALREADY_RESERVED")
        if args.operation_id and lease and lease["ID"] != args.operation_id:
            return fail("STALE_AUTHORITY")
        operation = args.operation_id or (lease["ID"] if lease else None)
        if args.action == "prepare-stop":
            operation = operation or "stop-" + secrets.token_hex(16)
            result["operation_id"] = operation
            if lease is None:
                observe(local_admin(agent, "drain", member, operation)["Maintenance"])
                if result["state"] != "DRAINING" or result["operation_id"] != operation:
                    return fail("OPERATION_UNKNOWN", code=4)
            if result["state"] == "EXECUTING":
                return fail("STOP_ALREADY_EXECUTING")
            deadline = time.monotonic() + 15
            while True:
                try:
                    observe(local_admin(agent, "stop-check", member, operation)["Maintenance"])
                    break
                except RuntimeError as err:
                    cause = stop_reason(str(err))
                    if cause not in ("CLOSURE_OR_TRANSACTION_PENDING", "SURVIVOR_NOT_READY"):
                        raise
                    if time.monotonic() >= deadline:
                        return fail("DRAIN_TIMEOUT" if cause == "CLOSURE_OR_TRANSACTION_PENDING" else cause, str(err))
                    time.sleep(.25)
            if result["state"] != "PREPARED" or result["operation_id"] != operation:
                return fail("OPERATION_UNKNOWN", code=4)
            result.update(allowed=True, available_voters=3, remaining_voters=2)
            return result, 0
        if operation is None or lease is None:
            return fail("OPERATION_NOT_ACTIVE")
        if args.action == "execute-stop" and args.operation_id is None:
            return fail("OPERATION_ID_REQUIRED", code=2)
        action = "stop-cancel" if args.action == "cancel-stop" else "stop-execute"
        response = local_admin(agent, action, member, operation)
        observe(response.get("Maintenance"))
        if args.action == "cancel-stop":
            result.update(state="CANCELLED", operation_id=operation)
        else:
            if result["state"] != "EXECUTING" or result["operation_id"] != operation:
                return fail("OPERATION_UNKNOWN", code=4)
            result.update(allowed=True, available_voters=2, remaining_voters=2)
        return result, 0
    except (RuntimeError, OSError, subprocess.SubprocessError) as err:
        reason = stop_reason(str(err))
        # После мутации без ответа не создаём новый operation ID.
        if reason == "AUTHORITATIVE_UNAVAILABLE" and args.action in ("prepare-stop", "execute-stop", "cancel-stop"):
            reason = "OPERATION_UNKNOWN"
        return fail(reason, str(err), 4 if reason == "OPERATION_UNKNOWN" else 3 if reason in ("AUTHORITATIVE_UNAVAILABLE", "INSUFFICIENT_QUORUM") else 1)

def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    init = subs.add_parser("init")
    init.add_argument("hosts", nargs=3)
    init.add_argument("--profile", choices=["sequential", "multimaster"])
    init.add_argument("--generate-certs", action="store_true")
    init.add_argument("--dry-run", action="store_true")
    agent = subs.add_parser("init-agent")
    agent.add_argument("--lock", action="store_true")
    recovery = subs.add_parser("recovery")
    recovery.add_argument("recovery_action", choices=["status", "check", "repair"])
    recovery.add_argument("--wait", action="store_true")
    recovery.add_argument("--timeout", type=int, default=120)
    for action in STOP_ACTIONS:
        sub = subs.add_parser(action)
        sub.add_argument("--operation-id")
    for action in ("status", "health", "nodes"):
        subs.add_parser(action)
    for action in ("add", "remove", "replace"):
        sub = subs.add_parser(action)
        sub.add_argument("hosts", nargs=2 if action == "replace" else 1)
    for action in ("versions", "upgrade-status"):
        subs.add_parser(action)
    for action in ("upgrade", "rollback"):
        sub = subs.add_parser(action)
        sub.add_argument("--check", action="store_true")
        sub.add_argument("--to")
        stages = sub.add_mutually_exclusive_group()
        stages.add_argument("--prepare", action="store_true")
        stages.add_argument("--stop", action="store_true")
        stages.add_argument("--activate", action="store_true")
        stages.add_argument("--cancel", action="store_true")
        sub.add_argument("--operation-id")
        sub.add_argument("--proofs")
    for sub in subs.choices.values():
        sub.add_argument("--config", default=DEFAULT)
        sub.add_argument("--json", action="store_true")
    args = parser.parse_args()
    try:
        if args.action == "init-agent":
            require(os.geteuid() != 0, "init-agent выполняется служебным пользователем")
            agent = Agent(args.config)
            if args.lock:
                with agent.lock("coordinator.lock"):
                    print("LOCKED", flush=True)
                    # Локальный bounded idle срок освобождает lock при
                    # исчезновении инициатора даже без TCP EOF. Durable
                    # reservation и exact stage guards сохраняют safety.
                    with selectors.DefaultSelector() as selector:
                        selector.register(sys.stdin, selectors.EVENT_READ)
                        deadline = time.monotonic() + 60
                        partial = b""
                        while time.monotonic() < deadline:
                            if not selector.select(timeout=max(0, deadline - time.monotonic())):
                                break
                            chunk = os.read(sys.stdin.fileno(), 256)
                            if not chunk:
                                break
                            partial += chunk
                            while b"\n" in partial:
                                line, partial = partial.split(b"\n", 1)
                                require(line == b"PING", "неверный heartbeat init")
                                deadline = time.monotonic() + 60
                            require(b"PING\n".startswith(partial), "неверный heartbeat init")
            else:
                print(json.dumps({"result": agent.perform(json.load(sys.stdin))}))
            return 0
        if args.action == "init":
            result, code = initialize(args), 0
        elif args.action in ("versions", "upgrade", "upgrade-status", "rollback"):
            import versions
            result, code = versions.manage(args)
        elif args.action == "recovery":
            import managed_recovery
            result, code = managed_recovery.manage(args)
        elif args.action in STOP_ACTIONS:
            result, code = planned_stop(args)
        elif args.action in ("add", "remove", "replace"):
            import membership
            result, code = membership.change(args), 0
        else:
            result, code = local_status(args, args.action)
        if args.action == "versions" and not args.json:
            print("VERSION                 ARCH      STATUS")
            for item in result["installed"]:
                print(f"{item['version']:<23} {item.get('architecture', 'unknown'):<9} {item['status']}")
        elif args.json or args.action in ("health", "upgrade", "upgrade-status", "rollback", "recovery") or args.action in STOP_ACTIONS:
            print(json.dumps(result, indent=2, ensure_ascii=False))
        elif args.action in ("status", "nodes"):
            print(f"Cluster: {result.get('cluster_id') or '—'}")
            print(f"Status:  {result.get('state', 'UNKNOWN')}")
            print(f"Quorum:  {'available' if result.get('quorum') else 'unavailable'}")
            if result.get("members"):
                print("ID  PEER                      ROLE    AGREED READY  AGREED LAG")
                for member in result["members"]:
                    ready = member["agreed_ready"]
                    lag = member["agreed_lag"]
                    print(f"{member['id']:<3} {member['peer'] or '—':<25} {member['role']:<7} "
                          f"{str(ready) if ready is not None else 'unknown':<13} {lag if lag is not None else 'unknown'}")
                    if member.get("recovery_mode") or member.get("recovery_error"):
                        print(f"    Recovery: {member.get('recovery_mode') or 'unknown'} {member.get('recovery_phase') or ''}"
                              f" donors={member.get('recovery_donors')} {member.get('recovery_error') or ''}")
            if result.get("membership_lease"):
                operation = result.get("membership_operation") or {}
                print(f"Operation: {result['membership_lease']['ID']} ({operation.get('Phase') or result['membership_lease']['Phase']})")
        elif args.action == "replace":
            print("Member replacement completed.")
            print(json.dumps(result, indent=2, ensure_ascii=False))
        elif result["state"] == "ALREADY_INITIALIZED":
            print("Cluster already initialized.")
        else:
            print("Cluster initialized successfully." if result["state"] == "READY" else "Конфигурация проверена.")
            print(json.dumps(result, indent=2, ensure_ascii=False))
        return code
    except KeyboardInterrupt:
        print(json.dumps({"version": 1, "state": "INTERRUPTED",
                          "reason": "Повторите ту же административную команду для точной сверки."}, ensure_ascii=False),
              file=sys.stdout if args.json and args.action != "init-agent" else sys.stderr)
        return 130
    except (RuntimeError, OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(json.dumps({"version": 1, "state": "FAILED", "reason": str(exc)}, ensure_ascii=False),
              file=sys.stdout if args.json and args.action != "init-agent" else sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
