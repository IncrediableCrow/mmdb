"""Управляемое восстановление одного участника через действующий runtime."""

import fcntl
import os
from pathlib import Path
import subprocess
import time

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
                exact_retry_evidence=result.get("ExactRetryEvidence", False),
                applicable_ready=result.get("ApplicableReady", False), origin=result.get("Origin"))


def wait_completion(agent, member, observed, result, timeout):
    # Ожидание читает только authoritative состояние и не повторяет repair.
    deadline = time.monotonic() + timeout
    operation = (result.get("Lease") or observed.get("Lease") or {}).get("ID")
    binding = observed.get("Origin")
    old = (result.get("Lease") or observed.get("Lease") or {}).get("Stop")
    latest = result
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            reply = public(latest, member)
            reply.update(state="WAIT_TIMEOUT", observed_state=latest["State"],
                         operation_id=operation, reason="RECOVERY_WAIT_TIMEOUT")
            return reply, 5
        try:
            latest = local_admin(agent, "recovery-status", member, timeout=min(remaining, 10))
        except (RuntimeError, OSError, subprocess.SubprocessError):
            time.sleep(min(.5, max(0, deadline - time.monotonic())))
            continue
        authority = latest.get("Authority") or {}
        lease = latest.get("Lease") or {}
        if not operation and lease.get("RestartClose") and lease.get("Target", {}).get("Member") == member and binding == latest.get("Origin"):
            operation, old = lease["ID"], lease["Stop"]
        same_origin = binding == latest.get("Origin") and binding is not None
        restarted = not old or (authority.get("Runtime", 0) > old.get("Runtime", 0)
                                and authority.get("Postmaster", 0) > 0
                                and authority.get("Postmaster") != old.get("Postmaster"))
        if (latest["State"] == "NONE" and latest.get("QuorumAvailable") and latest.get("ApplicableReady")
                and not latest.get("Allocations") and not (lease.get("RestartClose") and lease.get("Target", {}).get("Member") == member)
                and same_origin and restarted):
            reply = public(latest, member)
            reply.update(state="COMPLETED", operation_id=operation)
            return reply, 0
        time.sleep(min(.5, max(0, deadline - time.monotonic())))


def manage(args):
    agent = Agent(args.config)
    config = read(agent.config)
    require(config and config.get("node"), "INVALID_CONFIGURATION")
    member = config["node"]["member"]
    action = args.recovery_action
    wait = getattr(args, "wait", False)
    timeout = getattr(args, "timeout", 120)
    require(not wait or action == "repair", "WAIT_REQUIRES_REPAIR")
    require(timeout > 0, "INVALID_WAIT_TIMEOUT")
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
            return wait_completion(agent, member, observed, observed, timeout) if wait else (public(observed, member), 0)
        # Проверяем наличие manager до согласованной остановки PostgreSQL.
        from initialize import command
        manager = command(["systemctl", "show", "mmdb.service", "--property=LoadState"])
        require(manager.strip() == "LoadState=loaded", "SYSTEMD_SERVICE_UNAVAILABLE")
        try:
            result = local_admin(agent, "recovery-repair", member)
        except (RuntimeError, OSError, subprocess.SubprocessError) as err:
            # Потеря ответа мутации не разрешает повторное исполнение.
            if isinstance(err, (OSError, subprocess.SubprocessError)) or any(marker in str(err) for marker in ("unknown_command_outcome", "unknown_transaction_outcome", "timeout", "quorum_unavailable", "temporary_unavailability", "нет лидера")):
                if wait:
                    return wait_completion(agent, member, observed, observed, timeout)
                reply = public(observed, member)
                reply.update(state="OPERATION_UNKNOWN", reason=str(err), safe_to_recover=False)
                return reply, 4
            raise
        if result["State"] != "POSTGRES_STOPPED":
            if wait and result["State"] in ("NONE", "RECOVERING", "RETRY_PENDING"):
                return wait_completion(agent, member, observed, result, timeout)
            return public(result, member), 0 if result["State"] in ("NONE", "RECOVERING", "RETRY_PENDING") else 1
        require(result["SafeToRecover"] and result["PostgresStopped"], "RECOVERY_NOT_AUTHORIZED")
        try:
            command(["systemctl", "restart", "mmdb.service"], timeout=90)
        except (RuntimeError, OSError, subprocess.SubprocessError) as err:
            if wait:
                return wait_completion(agent, member, observed, result, timeout)
            reply = public(result, member)
            reply.update(state="RESTART_UNKNOWN", reason=str(err), safe_to_recover=False)
            return reply, 4
        result["State"] = "RESTART_REQUESTED"
        result["RestartRequired"] = False
        return wait_completion(agent, member, observed, result, timeout) if wait else (public(result, member), 0)
