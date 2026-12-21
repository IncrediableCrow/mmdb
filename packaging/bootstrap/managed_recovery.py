"""Управляемое восстановление одного участника через действующий runtime."""

import fcntl
import os
from pathlib import Path
import subprocess

from initialize import Agent, read, require
from membership import local_admin


def public(result, member):
    allocations = result.get("Allocations") or []
    return dict(node=member, state=result["State"], unresolved_closures=len(allocations),
                allocations=allocations, recovery_action="MANAGED_RESTART" if result.get("RestartRequired") else "NONE",
                quorum_available=result.get("QuorumAvailable", False),
                healthy_survivors=result.get("HealthySurvivors", 0), safe_to_recover=result.get("SafeToRecover", False),
                operation_id=(result.get("Lease") or {}).get("ID"), reason=result.get("Reason") or None,
                release=result.get("Release"), authority=result.get("Authority"),
                local_watermark=result.get("LocalWatermark"), client_active=result.get("ClientActive"),
                exact_retry_evidence=result.get("ExactRetryEvidence", False))


def manage(args):
    agent = Agent(args.config)
    config = read(agent.config)
    require(config and config.get("node"), "INVALID_CONFIGURATION")
    member = config["node"]["member"]
    action = args.recovery_action
    if action != "repair":
        try:
            result = local_admin(agent, "recovery-" + action, member)
            return public(result, member), 0 if action == "status" or result["State"] == "NONE" or result["SafeToRecover"] else 1
        except (RuntimeError, OSError, subprocess.SubprocessError) as err:
            return {"state": "UNAVAILABLE", "reason": str(err), "safe_to_recover": False, "quorum_available": False}, 3
    require(os.geteuid() == 0, "repair требует root для управления локальным mmdb.service")
    # Lock существует независимо от RuntimeDirectory сервиса.
    import hashlib
    lock_path = Path("/run") / ("mmdb-recovery-" + hashlib.sha256(str(agent.root).encode()).hexdigest()[:24])
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as lock:
        info = os.fstat(lock.fileno())
        require(info.st_uid == 0 and info.st_nlink == 1 and not info.st_mode & 0o077, "INVALID_RECOVERY_LOCK")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        observed = local_admin(agent, "recovery-status", member)
        if observed["State"] in ("NONE", "RETRY_PENDING"):
            return public(observed, member), 0
        # Проверяем наличие manager до согласованной остановки PostgreSQL.
        from initialize import command
        manager = command(["systemctl", "show", "mmdb.service", "--property=LoadState"])
        require(manager.strip() == "LoadState=loaded", "SYSTEMD_SERVICE_UNAVAILABLE")
        result = local_admin(agent, "recovery-repair", member)
        if result["State"] != "POSTGRES_STOPPED":
            return public(result, member), 0 if result["State"] in ("NONE", "RECOVERING") else 1
        require(result["SafeToRecover"] and result["PostgresStopped"], "RECOVERY_NOT_AUTHORIZED")
        command(["systemctl", "restart", "mmdb.service"], timeout=90)
        result["State"] = "RESTART_REQUESTED"
        result["RestartRequired"] = False
        return public(result, member), 0
