"""Локальные стадии offline upgrade с проверяемыми свидетельствами всех voters.

Переход с исходной версии использует существующий согласованный STOP_ALLOWED
как глобальный gate execution для профиля multimaster. STOP_EXECUTING запрещён.
"""
import base64
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import secrets
import subprocess
import tempfile
import time

from initialize import CTL, certificate_names, command, digest, infrastructure_match, read, require, save, sync_directory, planned_stop, verify_certificate
from types import SimpleNamespace
from membership import local_admin

MASK = Path("/etc/systemd/system/mmdb.service")
ACTIVE = Path("/etc/mmdb/active")
SERVICE = "mmdb.service"


def owner_command(agent, argv, *, body=None, timeout=90):
    uid = agent.root.stat().st_uid
    if os.geteuid() != uid:
        require(os.geteuid() == 0, "требуется локальный администратор")
        argv = ["runuser", "-u", pwd.getpwuid(uid).pw_name, "--", *argv]
    return command(argv, body=body, timeout=timeout)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def identity(cert):
    san = command(["openssl", "x509", "-in", cert, "-noout", "-ext", "subjectAltName"])
    ids = re.findall(r"URI:urn:mmdb:([a-z][a-z0-9_-]{0,47}):([1-9][0-9]*)", san)
    require(len(ids) == 1, "INVALID_CERTIFICATE_IDENTITY")
    return ids[0][0], int(ids[0][1])


def sign(config, payload):
    node = config["node"]
    with tempfile.TemporaryDirectory(prefix="mmdb-upgrade-") as work:
        data = Path(work) / "proof"
        data.write_bytes(canonical(payload))
        sig = subprocess.check_output(["openssl", "pkeyutl", "-sign", "-rawin",
                                       "-inkey", node["key"], "-in", data])
    return {"payload": payload, "certificate": Path(node["certificate"]).read_text(),
            "signature": base64.b64encode(sig).decode()}


def validate_bundle(path, config, common, phase):
    proofs = read(Path(path))
    require(isinstance(proofs, list) and len(proofs) == 3, "ALL_VOTER_PROOFS_REQUIRED")
    members = {item["Member"]: item for item in common["origins"]}
    seen = set()
    for proof in proofs:
        payload = proof["payload"]
        member = payload["member"]
        require(member in members and member not in seen and payload["common"] == common
                and payload["phase"] == phase and payload["origin"] == members[member],
                "CONFLICTING_OR_STALE_UPGRADE_PROOF")
        with tempfile.TemporaryDirectory(prefix="mmdb-upgrade-verify-") as work:
            folder = Path(work)
            cert, body, sig, pub = (folder / name for name in ("cert", "body", "sig", "pub"))
            cert.write_text(proof["certificate"])
            body.write_bytes(canonical(payload))
            sig.write_bytes(base64.b64decode(proof["signature"], validate=True))
            address = next(item["peer"].rsplit(":", 1)[0] for item in config["members"]
                           if item["id"] == member)
            policy = config["node"].get("bootstrap_peers", {})
            if policy:
                names = certificate_names(cert)
                require(not any(entry.startswith("URI:") for entry in names)
                        and [ip for ip in policy if infrastructure_match(names, policy, ip)] == [address],
                        "MEMBERSHIP_IDENTITY_MISMATCH: upgrade proof")
                verify_certificate(config["node"]["ca"], cert, "sslclient", policy[address])
            else:
                verify_certificate(config["node"]["ca"], cert, "sslclient", address)
                require(identity(cert) == (common["cluster"], member), "INVALID_CERTIFICATE_IDENTITY")
            pub.write_text(command(["openssl", "x509", "-in", cert, "-pubkey", "-noout"]))
            command(["openssl", "pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", pub,
                     "-sigfile", sig, "-in", body])
        seen.add(member)
    require(seen == set(members), "ALL_VOTER_PROOFS_REQUIRED")


def mask_service():
    # Только persistent mask закрывает штатный запуск старой версии после reboot.
    require(os.geteuid() == 0, "требуется root для административного окна")
    command(["systemctl", "show", SERVICE, "--property=LoadState"])
    if MASK.is_symlink() and os.readlink(MASK) == "/dev/null":
        command(["systemctl", "daemon-reload"])
        return
    require(not MASK.exists() and not MASK.is_symlink(), "SERVICE_OVERRIDE_CONFLICT")
    command(["systemctl", "mask", SERVICE])
    command(["systemctl", "daemon-reload"])
    require(MASK.is_symlink() and os.readlink(MASK) == "/dev/null", "SERVICE_MASK_REQUIRED")


def masked():
    require(MASK.is_symlink() and os.readlink(MASK) == "/dev/null", "SERVICE_MASK_REQUIRED")


def publish_owned(path, body, uid, gid, mode):
    fd, temp = tempfile.mkstemp(prefix=".upgrade-config-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            os.fchown(stream.fileno(), uid, gid)
            os.fchmod(stream.fileno(), mode)
            stream.write(canonical(body) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        sync_directory(path.parent)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def publish_config(path, body):
    stat = path.stat()
    publish_owned(path, body, stat.st_uid, stat.st_gid, stat.st_mode & 0o777)


def save_journal(path, journal):
    # Runtime должен прочитать durable состояние при startup.
    owner = path.parent.stat()
    publish_owned(path, journal, owner.st_uid, owner.st_gid, 0o600)


@contextlib.contextmanager
def upgrade_lock(agent):
    # RuntimeDirectory удаляется при systemctl stop. Административный
    # lock находится в независимом локальном /run и переживает этот stop.
    lock_path = Path("/run") / ("mmdb-upgrade-lock-" + digest(str(agent.root))[:24])
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as lock:
        info = os.fstat(lock.fileno())
        require(info.st_uid == 0 and info.st_nlink == 1 and not info.st_mode & 0o077,
                "INVALID_UPGRADE_LOCK")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def switch_active(target):
    temp = ACTIVE.with_name(".active-upgrade-" + secrets.token_hex(8))
    try:
        temp.symlink_to(target)
        os.replace(temp, ACTIVE)
        sync_directory(ACTIVE.parent)
    finally:
        if temp.is_symlink():
            temp.unlink()


def offline_command(agent, journal, action):
    old, new = journal["old_config"], journal["new_config"]
    directory = Path(old["state_dir"])
    # Файлы временной конфигурации принадлежат владельцу runtime.
    with tempfile.TemporaryDirectory(prefix=".upgrade-", dir=directory) as work:
        folder = Path(work)
        uid, gid = directory.stat().st_uid, directory.stat().st_gid
        os.chown(folder, uid, gid)
        paths = []
        for name, cfg in (("old.json", old), ("next.json", new)):
            path = folder / name
            path.write_bytes(canonical(cfg))
            os.chown(path, uid, gid)
            os.chmod(path, 0o600)
            paths.append(path)
        if action == "upgrade-artifact-check":
            return owner_command(agent, [CTL, "cluster", action, paths[1]])
        if action == "upgrade-offline-window":
            common = journal["common"]
            body = json.dumps({"Lease": common["lease"], "Release": common["release"]})
            # Читаем фактический committed snapshot/WAL также бинарником
            # назначения, прежде чем публиковать installation record.
            target_ctl = Path(new["postgres_prefix"]).parent / "bin/mmdbctl"
            # 0.7 не имеет этого CLI; для принятой пары 0.7/0.8
            # сохраняется ранее квалифицированный reader управляющей версии.
            if target_ctl.parent.parent.name != "0.1.0-0.7.p13.el10":
                owner_command(agent, [target_ctl, "cluster", action, paths[0]], body=body)
            return owner_command(agent, [CTL, "cluster", action, paths[0]], body=body)
        artifacts = journal["common"]["artifacts"]
        hashes = [artifacts["server_sha256"], artifacts["extension_sha256"]] * 2
        return owner_command(agent, [CTL, "cluster", action, *paths, *hashes])


def verify_rollback_window_before_stop(agent, config, target, lease, release):
    # Проверяем старый reader до остановки любого voter. CURRENT и lock
    # принадлежат отдельному scratch view; immutable WAL segments/archive
    # доступны через hard links. Ни один исходный файл не изменяется.
    source = Path(config["state_dir"])
    member = config["node"]["member"]
    original = source / str(member)
    uid, gid = source.stat().st_uid, source.stat().st_gid
    with tempfile.TemporaryDirectory(prefix=".rollback-reader-", dir=source) as work:
        scratch = Path(work)
        os.chown(scratch, uid, gid)
        local = scratch / str(member)
        raft, archive = local / "raft", local / "outcome-archive"
        for directory in (local, raft, archive):
            directory.mkdir(mode=0o700)
            os.chown(directory, uid, gid)
        current = (original / "raft/CURRENT").read_bytes()
        require(len(current) > 32 and hashlib.sha256(current[32:]).digest() == current[:32], "INVALID_CURRENT")
        chain = json.loads(current[32:])
        require(isinstance(chain, list) and chain and len(chain) == len(set(chain)) and
                all(isinstance(name, str) and re.fullmatch(r"segment-[0-9]+", name) for name in chain), "INVALID_CURRENT")
        for name in chain:
            path = original / "raft" / name
            require(path.is_file() and not path.is_symlink(), "ROLLBACK_VIEW_CHANGED")
            os.link(path, raft / name)
        for path in (original / "outcome-archive").iterdir():
            if re.fullmatch(r"[0-9a-f]{64}\.(?:v1|v2-stage)", path.name):
                require(path.is_file() and not path.is_symlink(), "ROLLBACK_VIEW_CHANGED")
                os.link(path, archive / path.name)
        for file, body in ((raft / "CURRENT", current), (raft / "lock", b"")):
            file.write_bytes(body)
            os.chown(file, uid, gid)
            os.chmod(file, 0o600)
        require((original / "raft/CURRENT").read_bytes() == current, "ROLLBACK_VIEW_CHANGED")
        copy_config = scratch / "config.json"
        copy_config.write_bytes(canonical(dict(config, state_dir=str(scratch))))
        os.chown(copy_config, uid, gid)
        os.chmod(copy_config, 0o600)
        try:
            owner_command(agent, [target / "bin/mmdbctl", "cluster", "upgrade-offline-window", copy_config],
                          body=json.dumps({"Lease": lease, "Release": release}))
        except (RuntimeError, OSError, subprocess.SubprocessError) as err:
            raise RuntimeError("INCOMPATIBLE_PERSISTED_STATE: " + str(err)) from err


def transition(agent, journal, path):
    # Сначала record под существующим runtime lock, затем конфигурация
    # и active. Persistent systemd mask остаётся до доказательства всех
    # установок. Повтор exact record поддерживается UpgradeOffline.
    require(read(agent.config) in (journal["old_config"], journal["new_config"]),
            "CONFIGURATION_CHANGED_DURING_UPGRADE")
    old_prefix = Path(journal["old_config"]["postgres_prefix"]).parent
    new_prefix = Path(journal["new_config"]["postgres_prefix"]).parent
    require(ACTIVE.is_symlink() and ACTIVE.resolve(strict=False) in (old_prefix, new_prefix),
            "ACTIVE_VERSION_MISMATCH")
    offline_command(agent, journal, "upgrade-offline-window")
    offline_command(agent, journal, "upgrade-offline")
    publish_config(agent.config, journal["new_config"])
    switch_active(Path(journal["new_config"]["postgres_prefix"]).parent)
    journal["phase"] = "INSTALLED"
    save_journal(path, journal)


def preflight_common(agent, config, source, target, artifacts):
    status = local_admin(agent, "status")
    require(status["Quorum"], "INSUFFICIENT_QUORUM")
    readiness = status["Global"]["CurrentReadiness"]
    origins = sorted([item["Origin"] for item in readiness], key=lambda item: item["Member"])
    require({item["Member"] for item in origins} == {1, 2, 3}
            and all(item["Ready"] for item in readiness), "ALL_VOTERS_READY_REQUIRED")
    return dict(cluster=config["cluster_id"], source=source.name, target=target.name,
                artifacts=artifacts, origins=origins)


def preflight(agent, config, source, target, artifacts):
    require(read(agent.ctrl / "launch.json", {}).get("phase") == "multimaster",
            "UNSUPPORTED_UPGRADE_PROFILE")
    owner_command(agent, [CTL, "cluster", "installation-check", agent.config])
    common = preflight_common(agent, config, source, target, artifacts)
    status = local_admin(agent, "can-stop", config["node"]["member"])
    require(status["allowed"], status.get("reason") or "CLUSTER_NOT_READY")
    journal = dict(old_config=config, new_config=dict(config, postgres_prefix=str(target / "pg")))
    offline_command(agent, journal, "upgrade-artifact-check")
    member = config["node"]["member"]
    return sign(config, dict(common=common, phase="CHECKED", member=member,
                            origin=next(item for item in common["origins"] if item["Member"] == member)))

def observe(agent, config, operation):
    status = local_admin(agent, "status")
    global_state = status["Global"]
    lease = global_state["Lifecycle"]["Maintenance"]
    require(status["Quorum"] and lease and lease["ID"] == operation and lease["Phase"] == "STOP_ALLOWED",
            "APPLICABLE_UPGRADE_WINDOW_REQUIRED")
    require(not global_state["Active"] and not global_state.get("Pending")
            and global_state["Sequence"] == global_state["RequiredWatermark"]
            and not global_state["Lifecycle"].get("Pins"), "QUIESCENCE_REQUIRED")
    origins = sorted([item["Origin"] for item in global_state["CurrentReadiness"]],
                     key=lambda item: item["Member"])
    require(len(origins) == 3 and {item["Member"] for item in origins} == {1, 2, 3}
            and all(item["Ready"] and item["Watermark"] == global_state["RequiredWatermark"]
                    for item in global_state["CurrentReadiness"]), "ALL_VOTERS_READY_REQUIRED")
    member = config["node"]["member"]
    local = next(item["Recovery"] for item in status["Members"] if item["Member"]["id"] == member)
    require(local["PostgreSQLOnline"] and local["LocalWatermark"] == global_state["RequiredWatermark"]
            and local["Local"] in origins, "LOCAL_READY_REQUIRED")
    return lease, origins, global_state["RequiredWatermark"]


def run(args, agent, config, source, target, artifacts):
    require(os.geteuid() == 0, "требуется root для offline upgrade")
    path = agent.ctrl / "offline-upgrade.json"
    # Сериализуем внутри одного узла; согласованный lease защищает от
    # конфликтующих инициаторов между узлами.
    with upgrade_lock(agent):
        journal = read(path)
        if args.cancel:
            require(journal and journal["phase"] in ("REQUESTED", "PREPARED", "CANCELLED"),
                    "CANCELLATION_AFTER_STOP_UNSUPPORTED")
            require(not args.operation_id or args.operation_id == journal["operation_id"],
                    "CONFLICTING_UPGRADE_INTENT")
            if journal["phase"] == "CANCELLED" and not MASK.is_symlink() and not MASK.exists():
                return {"state": "CANCELLED", "operation_id": journal["operation_id"]}, 0
            require(ACTIVE.resolve(strict=True) == source and config == journal["old_config"],
                    "ACTIVE_VERSION_MISMATCH")
            status = local_admin(agent, "maintenance", config["node"]["member"])
            lease = status.get("Maintenance")
            if lease and lease["ID"] != journal["operation_id"]:
                # Локальный запрос проиграл согласованной операции. Пока
                # PREPARED не опубликован и mask отсутствует, его отмена
                # не меняет чужой lease.
                require(journal["phase"] == "REQUESTED" and not MASK.exists() and not MASK.is_symlink(),
                        "CONFLICTING_UPGRADE_INTENT")
            elif lease:
                require(lease["Target"]["Member"] == config["node"]["member"] and
                        lease["Phase"] in ("DRAINING", "STOP_ALLOWED"), "CONFLICTING_UPGRADE_INTENT")
                if lease["Phase"] == "STOP_ALLOWED":
                    local_admin(agent, "stop-check", config["node"]["member"], journal["operation_id"])
                local_admin(agent, "stop-cancel", config["node"]["member"], journal["operation_id"])
                require(not local_admin(agent, "maintenance", config["node"]["member"]).get("Maintenance"),
                        "CANCELLATION_NOT_CONFIRMED")
            save_journal(path, dict(journal, phase="CANCELLED"))
            if MASK.is_symlink() and os.readlink(MASK) == "/dev/null":
                command(["systemctl", "unmask", SERVICE])
                command(["systemctl", "daemon-reload"])
            return {"state": "CANCELLED", "operation_id": journal["operation_id"]}, 0
        if args.prepare:
            require(journal is None or journal["phase"] in ("REQUESTED", "PREPARED", "COMPLETED", "START_REQUESTED", "CANCELLED"),
                    "UPGRADE_IN_PROGRESS")
            command(["systemctl", "show", SERVICE, "--property=LoadState"])
            require(read(agent.ctrl / "launch.json", {}).get("phase") == "multimaster",
                    "UNSUPPORTED_UPGRADE_PROFILE")
            require(config.get("node") and {m["id"] for m in config["members"]} == {1, 2, 3},
                    "UNSUPPORTED_MEMBERSHIP")
            require(args.proofs, "ALL_VOTER_PREFLIGHT_PROOFS_REQUIRED")
            preflight_binding = preflight_common(agent, config, source, target, artifacts)
            validate_bundle(args.proofs, config, preflight_binding, "CHECKED")
            operation = args.operation_id
            binding = digest({"source": source.name, "target": target.name, "artifacts": artifacts})[:24]
            if journal and journal["phase"] in ("REQUESTED", "PREPARED"):
                require(not operation or operation == journal["operation_id"], "UPGRADE_IN_PROGRESS")
                operation = journal["operation_id"]
                require(journal["old_config"] == config
                        and journal["new_config"]["postgres_prefix"] == str(target / "pg"),
                        "CONFLICTING_UPGRADE_INTENT")
            else:
                require(not MASK.exists() and not MASK.is_symlink(), "SERVICE_OVERRIDE_CONFLICT")
                operation = operation or "upgrade-" + binding + "-" + secrets.token_hex(12)
                require(re.fullmatch("upgrade-" + binding + "-[0-9a-f]{24}", operation),
                        "CONFLICTING_UPGRADE_INTENT")
                journal = dict(phase="REQUESTED", operation_id=operation, old_config=config,
                               new_config=dict(config, postgres_prefix=str(target / "pg")))
                save_journal(path, journal)
            require(re.fullmatch("upgrade-" + binding + "-[0-9a-f]{24}", operation),
                    "CONFLICTING_UPGRADE_INTENT")
            if journal["phase"] == "PREPARED":
                masked()
                lease, origins, release = observe(agent, config, operation)
                require((lease, origins, release) == (journal["common"]["lease"],
                        journal["common"]["origins"], journal["common"]["release"]), "STALE_UPGRADE_WINDOW")
            else:
                status = local_admin(agent, "maintenance", config["node"]["member"])
                lease = status.get("Maintenance")
                if lease and lease["ID"] != operation:
                    require(not MASK.exists() and not MASK.is_symlink(), "SERVICE_MASK_REQUIRED")
                    save_journal(path, dict(journal, phase="CANCELLED"))
                    raise RuntimeError("CONFLICTING_UPGRADE_INTENT")
                if not lease or lease["Target"]["Member"] == config["node"]["member"]:
                    # Используем тот же bounded drain и exact retry, что и pre-stop.
                    result, code = planned_stop(SimpleNamespace(config=args.config, action="prepare-stop",
                                                               operation_id=operation))
                    if code != 0:
                        # Запрос мог проиграть между чтением и proposal.
                        # Отменяем только доказанно неприменимый локальный
                        # intent; UNKNOWN сохраняется для exact retry.
                        current = local_admin(agent, "maintenance", config["node"]["member"]).get("Maintenance")
                        if current and current["ID"] != operation and not MASK.exists() and not MASK.is_symlink():
                            save_journal(path, dict(journal, phase="CANCELLED"))
                    require(code == 0 and result["allowed"], result.get("reason") or "DRAIN_FAILED")
            lease, origins, release = observe(agent, config, operation)
            # Компактный authoritative образ для точной offline проверки.
            deadline = time.monotonic() + 15
            while True:
                try:
                    captured = local_admin(agent, "compact-state", config["node"]["member"])
                    if captured["index"] >= lease["Index"]:
                        break
                except RuntimeError as err:
                    if not any(reason in str(err) for reason in ("temporary_unavailability", "stale_state")):
                        raise
                require(time.monotonic() < deadline, "UPGRADE_SNAPSHOT_REQUIRED")
                time.sleep(.25)
            if (source.name, target.name) in (("0.1.0-0.22.p13.el10", "0.1.0-0.20.p13.el10"),
                                               ("0.1.0-0.22.p13.el10", "0.1.0-0.21.p13.el10"),
                                               ("0.1.0-0.21.p13.el10", "0.1.0-0.20.p13.el10"),
                                               ("0.1.0-0.9.p13.el10", "0.1.0-0.8.p13.el10"),
                                               ("0.1.0-0.10.p13.el10", "0.1.0-0.9.p13.el10")):
                # При несовместимости ещё ни один STOPPED proof не выдан.
                verify_rollback_window_before_stop(agent, config, target, lease, release)
            mask_service()
            lease2, origins2, release2 = observe(agent, config, operation)
            require((lease, origins, release) == (lease2, origins2, release2), "STALE_UPGRADE_WINDOW")
            common = dict(cluster=config["cluster_id"], source=source.name, target=target.name,
                          artifacts=artifacts, lease=lease, origins=origins, release=release)
            next_config = dict(config, postgres_prefix=str(target / "pg"))
            journal = dict(phase="PREPARED", operation_id=operation, common=common, old_config=config, new_config=next_config)
            save_journal(path, journal)
        else:
            require(journal is not None, "CLUSTER_OFFLINE_WINDOW_REQUIRED")
            common = journal["common"]
            require(common["target"] == target.name and common["source"] == source.name
                    and common["artifacts"] == artifacts, "CONFLICTING_UPGRADE_INTENT")
            require(args.proofs, "ALL_VOTER_PROOFS_REQUIRED")
            old = journal["old_config"]
            if args.stop:
                require(journal["phase"] in ("PREPARED", "STOPPED"), "INVALID_UPGRADE_PHASE")
                validate_bundle(args.proofs, old, common, "PREPARED")
                masked()
                command(["systemctl", "stop", SERVICE])
                offline_command(agent, journal, "upgrade-offline-window")
                offline_command(agent, journal, "upgrade-offline-check")
                journal["phase"] = "STOPPED"
                save_journal(path, journal)
            elif args.activate:
                require(journal["phase"] in ("INSTALLED", "START_REQUESTED"), "INVALID_UPGRADE_PHASE")
                validate_bundle(args.proofs, old, common, "INSTALLED")
                require(ACTIVE.resolve(strict=True) == target and read(agent.config) == journal["new_config"],
                        "ACTIVE_VERSION_MISMATCH")
                owner_command(agent, [CTL, "cluster", "installation-check", agent.config])
                # Все три signed INSTALLED proof подтверждают смену версии
                # под mask, поэтому старый service больше не стартует.
                if journal["phase"] != "START_REQUESTED":
                    save_journal(path, dict(journal, phase="START_REQUESTED"))
                if MASK.is_symlink() and os.readlink(MASK) == "/dev/null":
                    command(["systemctl", "unmask", SERVICE])
                    command(["systemctl", "daemon-reload"])
                command(["systemctl", "start", SERVICE])
                return {"state": "START_REQUESTED", "operation_id": common["lease"]["ID"]}, 0
            else:
                require(journal["phase"] in ("STOPPED", "INSTALLED"), "INVALID_UPGRADE_PHASE")
                validate_bundle(args.proofs, old, common, "STOPPED")
                masked()
                if journal["phase"] == "STOPPED":
                    transition(agent, journal, path)
                require(ACTIVE.resolve(strict=True) == target and read(agent.config) == journal["new_config"],
                        "ACTIVE_VERSION_MISMATCH")
                owner_command(agent, [CTL, "cluster", "installation-check", agent.config])
                offline_command(agent, journal, "upgrade-offline-window")
        common = journal["common"]
        member = journal["old_config"]["node"]["member"]
        payload = dict(common=common, phase=journal["phase"], member=member,
                       origin=next(item for item in common["origins"] if item["Member"] == member))
        return {"state": journal["phase"], "operation_id": common["lease"]["ID"],
                "proof": sign(journal["old_config"], payload)}, 0
