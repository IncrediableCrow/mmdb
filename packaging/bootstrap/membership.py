"""Оркестрация согласованной замены участника через native TLS."""
import base64
import hashlib
import http.client
import ipaddress
import re
import json
import os
import pwd
import secrets
import socket
import ssl
import subprocess
import time
from initialize import Agent, CTL, PREFIX, command, digest, local_addresses, read, require, resolve, save, openssl


def tls_context(ca, cert, key):
    ctx = ssl.create_default_context(cafile=str(ca))
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(str(cert), str(key))
    return ctx


def identity(cert):
    uris = [value for kind, value in cert.get("subjectAltName", ()) if kind == "URI"]
    require(len(uris) == 1 and re.fullmatch(r"urn:mmdb:[a-z][a-z0-9_-]{0,47}:[1-9][0-9]*", uris[0]), "неверная TLS identity")
    _, _, cluster, member = uris[0].split(":")
    return cluster, int(member)


def public_key_binding(certificate):
    public_key = openssl("x509", "-pubkey", "-noout", body=certificate)
    der = base64.b64decode("".join(public_key.splitlines()[1:-1]), validate=True)
    return hashlib.sha256(der).hexdigest()


def exact_san(tls_certificate, expected):
    kind = "IP Address" if re.fullmatch(r"[0-9.]+", expected) else "DNS"
    return any(k == kind and value.lower() == expected.lower() for k, value in tls_certificate.get("subjectAltName", ()))


def infrastructure_peer(tls_certificate, address, policy):
    names = tls_certificate.get("subjectAltName", ())
    matches = [ip for ip, name in policy.items() if exact_san(tls_certificate, name)]
    require(not any(k == "URI" for k, _ in names) and
            (matches == [address] if address in policy else not matches and exact_san(tls_certificate, address)),
            "MEMBERSHIP_IDENTITY_MISMATCH: peer SAN")


def candidate(agent, request):
    address = request["address"]
    port = agent.d["postgres_port"] + 3
    require(port <= 65535 and port not in (agent.d["peer_port"], agent.d.get("management_port", 57432)), "learner SQL port занят")
    require(address in local_addresses(agent.d), "адрес не принадлежит candidate")
    cert = agent.certificate(False, address, candidate=True)
    infrastructure = cert["member"] is None
    require(infrastructure or cert["member"] > 3, "candidate требует новую identity")
    provenance = read(PREFIX / "build-provenance.json")
    stamp = read(PREFIX / "postgres-build.json")
    require(stamp["patch"]["hook_abi"] == 5 and stamp["postgres"]["version"] == "18.4", "несовместимый ABI")
    for relative, field in (("pg/bin/postgres", "server_sha256"), ("pg/lib/postgresql/mmdb.so", "extension_sha256")):
        require(hashlib.sha256((PREFIX / relative).read_bytes()).hexdigest() == stamp[field], "несовместимый артефакт")
    require(hashlib.sha256(CTL.read_bytes()).hexdigest() == provenance["controller_sha256"], "несовместимый controller")
    deployment = agent.ctrl / "deployment.json"
    old = read(deployment)
    if old is None:
        agent.fresh()
        # Preflight до согласованного allocation: исключаем известные
        # локальные препятствия, пока прежний voter ещё входит в состав.
        for directory in (agent.root, agent.runtime):
            info = directory.lstat()
            require(directory.is_dir() and not directory.is_symlink() and info.st_uid == os.geteuid()
                    and info.st_mode & 0o077 == 0 and os.access(directory, os.W_OK | os.X_OK),
                    "candidate directory недоступен или имеет неверные права")
        space = os.statvfs(agent.root)
        require(space.f_bavail > 0 and space.f_favail > 0, "candidate storage исчерпан")
        for host, listen_port in ((address, agent.d["peer_port"]), ("127.0.0.1", port)):
            with socket.socket() as test:
                test.bind((host, listen_port))
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(3)
            conn.connect(str(agent.runtime / "init.sock"))
            require(json.loads(conn.makefile().readline())["state"] == "WAITING_FOR_INIT",
                    "candidate не ожидает initialization")
    if request["action"] == "candidate-info":
        return dict(cluster=cert["cluster"], member=cert["member"], source=provenance["source_archive_sha256"],
                    version=PREFIX.name, ports=[agent.d["peer_port"], agent.d["postgres_port"]])
    plan, enrollment = request["plan"], request["enrollment"]
    require(plan["version"] == 1 and plan["profile"] in ("sequential", "multimaster") and plan.get("auto_sst") is True
            and len(set(plan["nodes"])) == len(plan["nodes"]) == 3
            and plan["nodes"] == sorted(plan["nodes"], key=ipaddress.IPv4Address)
            and re.fullmatch(r"[0-9a-f]{32}", plan["principal"]) and re.fullmatch(r"[A-Z2-7]{32}", plan["password"]), "неверный deployment plan")
    ca, crt, key = agent.pki(False)
    policy = plan.get("bootstrap_peers", {})
    if infrastructure:
        require(policy and policy == agent.d.get("bootstrap_peers") and cert["ca"] == plan["ca"],
                "PEER_NOT_AUTHORIZED: candidate policy")
        fingerprint = public_key_binding(crt.read_text())
    else:
        require(not policy and cert == dict(cluster=plan["cluster"], member=enrollment["Member"], ca=plan["ca"]),
                "MEMBERSHIP_IDENTITY_MISMATCH")
        leaf = crt.read_text().split("-----END CERTIFICATE-----", 1)[0] + "-----END CERTIFICATE-----"
        fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(leaf)).hexdigest()
    require(enrollment["Cluster"] == plan["cluster"] and enrollment["Certificate"] == fingerprint
            and enrollment["Endpoint"] == f'{address}:{agent.d["peer_port"]}', "несовместимая enrollment identity")
    record = dict(binding=digest(plan), enrollment=enrollment)
    require(old is None or old == record, "конфликт deployment")
    if old and read(agent.ctrl / "launch.json"):
        require(read(agent.planfile) == plan, "утрачена identity")
        return True
    # Два независимых authoritative подтверждения learner выполняются самим
    # candidate до любой публикации нового persisted state.
    ctx = tls_context(ca, crt, key)
    nonce = secrets.token_urlsafe(32)
    challenge = dict(Enrollment=enrollment, Nonce=nonce)
    bindings = enrollment.get("WitnessBindings", [{}, {}])
    for i, member in enumerate(enrollment["Survivors"]):
        binding = bindings[i]
        endpoint = binding.get("Endpoint") or f'{plan["nodes"][member-1]}:{agent.d["peer_port"]}'
        host, port = endpoint.rsplit(":", 1)
        conn = http.client.HTTPSConnection(host, int(port), context=ctx, timeout=15)
        try:
            if infrastructure:
                conn.sock = ctx.wrap_socket(socket.create_connection((host, int(port)), timeout=15),
                                            server_hostname=policy.get(host, host))
                infrastructure_peer(conn.sock.getpeercert(), host, policy)
                require(not binding.get("Certificate") or public_key_binding(ssl.DER_cert_to_PEM_cert(conn.sock.getpeercert(binary_form=True))) == binding["Certificate"],
                        "MEMBERSHIP_IDENTITY_MISMATCH: witness")
            else:
                conn.connect()
                require(identity(conn.sock.getpeercert()) == (plan["cluster"], member), "неверная witness identity")
                require(not binding.get("Certificate") or hashlib.sha256(conn.sock.getpeercert(binary_form=True)).hexdigest() == binding["Certificate"], "неверный witness certificate")
            conn.request("POST", "/v1/learner-enrollment", json.dumps(challenge), {"Content-Type": "application/json", "X-MMDB-Protocol": "1", "X-MMDB-Development": "true"})
            response = conn.getresponse()
            raw = response.read(4096)
            require(response.status == 200 and json.loads(raw) == challenge, "voter не подтвердил learner enrollment")
        finally:
            conn.close()
    if old is None:
        save(deployment, record, exclusive=True)
    require(read(agent.planfile) in (None, plan), "конфликт plan")
    if not agent.planfile.exists():
        save(agent.planfile, plan, exclusive=True)
    agent.bootstrap(plan, enrollment)
    save(agent.ctrl / "launch.json", dict(version=1, config=str(agent.config), phase=plan["profile"]))
    return True


def local_admin(agent, action, *args, timeout=30):
    argv = [CTL, "cluster", action, agent.config, *args]
    uid = agent.root.stat().st_uid
    if os.geteuid() != uid:
        require(os.geteuid() == 0, "требуется локальный администратор")
        argv = ["runuser", "-u", pwd.getpwuid(uid).pw_name, "--", *argv]
    return json.loads(command(argv, timeout=timeout))


def allocate_replacement(agent, target, op, endpoint, fingerprint, high):
    # Не повторяем изменение после потери ответа. В диагностику попадают
    # только известные коды и результат чтения, без аргументов и stderr.
    try:
        local_admin(agent, "replacement-allocate", target, op, endpoint, fingerprint, high)
        return
    except subprocess.TimeoutExpired:
        cause = "timeout"
    except (OSError, ValueError):
        cause = "local_io_or_response"
    except RuntimeError as err:
        codes = ("insufficient_healthy_participants", "operation_pending",
                 "maintenance_occupied", "recovery_dependency", "stale_generation",
                 "temporary_unavailability", "stale_state", "unknown_command_outcome",
                 "unknown_transaction_outcome", "invalid_identity")
        words = set(re.findall(r"\w+", str(err)))
        cause = next((code for code in codes if code in words), "unclassified")
    try:
        lease = replacement_state(agent).get("Lease")
    except (RuntimeError, subprocess.TimeoutExpired, OSError, ValueError):
        status = "status_unavailable"
    else:
        if lease and lease.get("ID") == op:
            return
        status = "other_operation" if lease else "lease_absent"
    raise RuntimeError(f"не подтверждён результат allocation (replacement-allocate {cause}, {status}), повторите ту же команду")


def replacement_state(agent):
    # Между applied remove и learner меняется epoch. Повторяем только
    # authoritative чтение, сохраняя согласованный operation identity.
    deadline = time.monotonic() + 30
    while True:
        try:
            return local_admin(agent, "replacement-status")
        except RuntimeError as err:
            if time.monotonic() >= deadline or not any(reason in str(err) for reason in
                    ("stale_state", "temporary_unavailability", "unknown_transaction_outcome", "unknown_command_outcome", "недоступ", "нет лидера")):
                raise
            time.sleep(.25)


def remote(agent, address, request, hostname=None):
    cfg = read(agent.config)
    node = cfg["node"]
    ctx = tls_context(node["ca"], node["certificate"], node["key"])
    with socket.create_connection((address, agent.d.get("management_port", 57432)), timeout=10) as raw:
        with ctx.wrap_socket(raw, server_hostname=hostname or address) as conn:
            policy = node.get("bootstrap_peers", {})
            if policy:
                infrastructure_peer(conn.getpeercert(), address, policy)
                require(not hostname or exact_san(conn.getpeercert(), hostname), "CERTIFICATE_DNS_OR_IP_MISMATCH")
                member, cert = None, public_key_binding(ssl.DER_cert_to_PEM_cert(conn.getpeercert(binary_form=True)))
            else:
                cluster, member = identity(conn.getpeercert())
                require(cluster == cfg["cluster_id"], "неверный cluster identity")
                cert = hashlib.sha256(conn.getpeercert(binary_form=True)).hexdigest()
            conn.settimeout(300)
            conn.sendall(json.dumps({"nodes": [], "request": request}).encode()+b"\n")
            with conn.makefile("rb") as stream:
                value = json.loads(stream.readline(4*1024*1024+1))
            require("result" in value, value.get("error", "management unavailable"))
            return member, cert, value["result"]


def ready_member(agent, member):
    status = local_admin(agent, "status")
    if not status.get("Quorum"):
        return False
    global_state = status["Global"]
    return any(item.get("Origin", {}).get("Member") == member and item.get("Ready")
               and item.get("EvidenceVersion") and item.get("Watermark") == global_state["RequiredWatermark"]
               for item in global_state.get("CurrentReadiness", []))


def change(args):
    agent = Agent(args.config)
    require(args.action == "replace", "текущий контракт поддерживает ровно три voters; используйте replace для изменения состава")
    old, new = map(resolve, args.hosts)
    require(old != new, "совпадающие адреса")
    plan = read(agent.planfile)
    require(plan and read(agent.config) and ((agent.ctrl / "complete.json").exists() or (agent.ctrl / "deployment.json").exists()), "кластер не завершил инициализацию")
    state = replacement_state(agent)
    infrastructure = bool(plan.get("bootstrap_peers"))
    if infrastructure:
        require(new in agent.d.get("replacement_addresses", []), "PEER_NOT_AUTHORIZED: replacement address")
    hostname = args.hosts[1] if infrastructure else None
    member, fingerprint, info = remote(agent, new, dict(action="candidate-info", address=new), hostname)
    require(info["member"] == member and info["source"] == read(PREFIX / "build-provenance.json")["source_archive_sha256"]
            and info["version"] == PREFIX.name and info["ports"] == [agent.d["peer_port"], agent.d["postgres_port"]], "несовместимый candidate")
    binding = dict(Endpoint=f'{new}:{agent.d["peer_port"]}', Certificate=fingerprint)
    op = "replace-" + digest([plan["cluster"], old, new, fingerprint])[:32]
    membership = state["Membership"]
    lease = state.get("Lease")
    if infrastructure and lease:
        member = lease["NewMember"]
    elif infrastructure and membership["Operation"].get("ID") == op:
        member = membership["Operation"]["NewMember"]
    if not lease and membership["Operation"].get("ID") == op and membership["Operation"]["Phase"] == "promote":
        require(member in membership["Voters"], "replacement не подтверждён")
        require(ready_member(agent, member), "replacement завершён, ожидается applicable READY; повторите ту же команду")
        return dict(state="READY", member=member, operation=op, membership=membership)
    if lease:
        require(lease["ID"] == op and lease["Binding"] == binding and lease["NewMember"] == member, "другая membership operation")
    else:
        bindings = membership.get("Bindings", [{}, {}, {}])
        endpoints = {mid: bindings[i].get("Endpoint") or f'{plan["nodes"][mid-1]}:{agent.d["peer_port"]}'
                     for i, mid in enumerate(membership["Voters"]) if mid}
        target = next((mid for mid, endpoint in endpoints.items() if endpoint.rsplit(":", 1)[0] == old), None)
        require(target and new not in [e.rsplit(":", 1)[0] for e in endpoints.values()], "неверный replacement target")
        high = membership.get("AllocationHighWater", 0)
        require(infrastructure or member == max([high, 3, *membership["Voters"], *(membership.get("Retired") or [])])+1, "candidate certificate не соответствует следующему allocation")
        allocate_replacement(agent, target, op, binding["Endpoint"], fingerprint, high)
    if infrastructure and member is None:
        assigned = replacement_state(agent)
        if assigned.get("Lease") and assigned["Lease"]["ID"] == op:
            member = assigned["Lease"]["NewMember"]
        elif assigned["Membership"]["Operation"].get("ID") == op:
            member = assigned["Membership"]["Operation"]["NewMember"]
        require(member is not None, "не подтверждён результат allocation; повторите ту же команду")
    deadline = time.monotonic()+240
    launched = False
    while time.monotonic() < deadline:
        state = replacement_state(agent)
        membership = state["Membership"]
        operation = membership["Operation"]
        lease = state.get("Lease")
        if not lease and operation.get("ID") == op and operation["Phase"] == "promote" and member in membership["Voters"]:
            if ready_member(agent, member):
                return dict(state="READY", member=member, operation=op, membership=membership)
            time.sleep(1)
            continue
        require(lease and lease["ID"] == op and lease["NewMember"] == member and lease["Binding"] == binding, "replacement authority изменилась")
        if not launched and membership["Learner"] == member and operation["Phase"] == "learner":
            survivors = sorted(mid for mid in membership["Voters"] if mid)
            bindings = membership.get("Bindings", [{}, {}, {}])
            witnesses = [bindings[membership["Voters"].index(mid)] for mid in survivors]
            enrollment = dict(Cluster=plan["cluster"], Member=member, Authorization=operation["Authorization"], Epoch=membership["Epoch"],
                              Survivors=survivors, Endpoint=binding["Endpoint"], Certificate=fingerprint)
            if any(w.get("Endpoint") for w in witnesses):
                enrollment["WitnessBindings"] = witnesses
            _, _, launched = remote(agent, new, dict(action="enroll", address=new, plan=plan, enrollment=enrollment), hostname)
            require(launched is True, "candidate не подтвердил запуск")
        time.sleep(1)
    raise RuntimeError(f"replacement {op} ещё выполняется; повторите ту же команду для сверки")
