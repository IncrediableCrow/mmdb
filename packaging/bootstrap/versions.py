"""Локальная инвентаризация установок и проверка совместимости артефактов."""
import hashlib
import json
import platform
import re
from pathlib import Path

from initialize import Agent, PREFIX, read, require

VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+-[0-9]+(?:\.[0-9]+)?\.p13\.el10")
COMPATIBILITY = ("postgres_version", "hook_abi", "patch_set", "architecture",
                 "protocol", "snapshot_formats", "snapshot_profiles",
                 "postgres_source_sha256", "version_manifest_sha256",
                 "server_sha256", "extension_sha256")

WAKE_PAIR = ("0.1.0-0.20.p13.el10", "0.1.0-0.21.p13.el10")
CHECKPOINT_VERSION = "0.1.0-0.22.p13.el10"
CHECKPOINT_PAIRS = {(version, CHECKPOINT_VERSION) for version in WAKE_PAIR}
CONTROLLERS = {
    CHECKPOINT_VERSION: "6490dda24591dc57e05fb05b489013eccb4fa3b67f6809ef140133006400ce33",
    WAKE_PAIR[0]: "b2ab4a4105026918315297d134c69fb411a5feb0acb011247cacbfb06303f472",
    WAKE_PAIR[1]: "fbff25601767c503f1c57cc1c975aa7e01c1ab8a14d4918e7896c69d524d08e5",
    "0.1.0-0.7.p13.el10": "cd8832f27c8e80a4943f57ec09285bf80c21717142528cb3003cf094f25f79df",
    "0.1.0-0.8.p13.el10": "7160a56ac75dace92342ef7df6a5abd9a87553871f56d4bf3025cdb572e4ed1b",
    "0.1.0-0.9.p13.el10": "845cae0b7c9d43d7700a2f0040fe529bb4b1b1c9cff168cb3a7073d50da312ac",
    "0.1.0-0.10.p13.el10": "7af98e068e7961882eb619bff5964effb6f0232183360c20603e720ab6369bbb",
}
UPGRADE_PAIRS = {
    *CHECKPOINT_PAIRS,
    WAKE_PAIR,
    ("0.1.0-0.7.p13.el10", "0.1.0-0.8.p13.el10"),
    ("0.1.0-0.8.p13.el10", "0.1.0-0.9.p13.el10"),
    ("0.1.0-0.9.p13.el10", "0.1.0-0.10.p13.el10"),
}


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inspect(prefix):
    require(prefix.is_dir() and not prefix.is_symlink() and VERSION.fullmatch(prefix.name),
            "INVALID_INSTALLATION_PREFIX")
    provenance = read(prefix / "build-provenance.json")
    stamp = read(prefix / "postgres-build.json")
    require(provenance and stamp, "ARTIFACT_INTEGRITY_FAILURE")
    require(provenance.get("format") == 1 and provenance.get("hook_abi") == 5
            and stamp["patch"]["hook_abi"] == 5, "INCOMPATIBLE_ABI")
    require(provenance.get("postgres_version") == "18.4"
            and stamp["postgres"]["version"] == "18.4", "INCOMPATIBLE_POSTGRES")
    require(provenance.get("architecture") == platform.machine(), "INCOMPATIBLE_ARCHITECTURE")
    for field, path in (("server_sha256", "pg/bin/postgres"),
                        ("extension_sha256", "pg/lib/postgresql/mmdb.so"),
                        ("controller_sha256", "bin/mmdbctl")):
        require(provenance.get(field) == sha(prefix / path), "ARTIFACT_INTEGRITY_FAILURE: " + path)
        if field != "controller_sha256":
            require(stamp.get(field) == provenance[field], "ARTIFACT_INTEGRITY_FAILURE: " + field)
    require(provenance.get("patch_set") == stamp["patch"]["patch_set"]
            and provenance.get("postgres_source_sha256") == stamp["postgres"]["sha256"],
            "ARTIFACT_INTEGRITY_FAILURE: manifest")
    return provenance


def inventory(base, active):
    selected = active.resolve(strict=False) if active.is_symlink() else None
    result = []
    for prefix in sorted(base.iterdir()):
        if not VERSION.fullmatch(prefix.name):
            continue
        entry = dict(version=prefix.name, prefix=str(prefix), active=prefix == selected)
        try:
            manifest = inspect(prefix)
            entry.update(status="ACTIVE" if entry["active"] else "INSTALLED",
                         architecture=manifest["architecture"], controller_sha256=manifest["controller_sha256"])
        except (RuntimeError, OSError, ValueError, KeyError) as error:
            entry.update(status="INVALID", reason=str(error))
        result.append(entry)
    return result


def compare(old, target):
    prior, next_ = inspect(old), inspect(target)
    for field in COMPATIBILITY:
        require(prior.get(field) is not None and prior[field] == next_.get(field),
                "INCOMPATIBLE_PERSISTED_STATE: " + field)
    # Только фактически проверенные пары и exact controller identities.
    require((old.name, target.name) in UPGRADE_PAIRS or (target.name, old.name) in UPGRADE_PAIRS,
            "UNQUALIFIED_RUNTIME_PAIR")
    extension = ("9d0e746e869593e97fec94fb53eadfd25de67551c1e961cb8d15216936aee0c6"
                 if {old.name, target.name} <= {*WAKE_PAIR, CHECKPOINT_VERSION}
                 else "b51142c83917f14ca54ccd77b1433e4b59fc0eafa142ce3c4f39cfe8286d3a47")
    require(prior["controller_sha256"] == CONTROLLERS[old.name]
            and next_["controller_sha256"] == CONTROLLERS[target.name]
            and prior["server_sha256"] == "b6c3b51aaedd22ab92a3c8481535bc3547657756c1dc8ca282a450ba1b8869fd"
            and prior["extension_sha256"] == extension,
            "UNQUALIFIED_RUNTIME_ARTIFACT")
    return {"source_controller_sha256": prior["controller_sha256"],
            "target_controller_sha256": next_["controller_sha256"],
            "server_sha256": prior["server_sha256"],
            "extension_sha256": prior["extension_sha256"]}


def installation_status(agent, config, active, journal):
    selected = active.resolve(strict=False) if active.is_symlink() else None
    configured = Path(config["postgres_prefix"]).parent
    stored = read(Path(config["state_dir"]) / "installation.json", {})
    require(isinstance(stored, dict) and isinstance(stored.get("Config", {}), dict),
            "INVALID_INSTALLATION_RECORD")
    recorded_path = stored.get("Config", {}).get("postgres_prefix")
    recorded = Path(recorded_path).parent if recorded_path else None
    consistent = selected is not None and selected.is_dir() and selected == configured == recorded
    result = dict(active=selected.name if selected else None, configured=configured.name,
                  recorded=recorded.name if recorded else None, installation_consistent=consistent,
                  state=journal["phase"] if journal else "NONE",
                  operation_id=journal.get("operation_id") if journal else None,
                  authoritative=False)
    if not consistent:
        result["reason"] = "INSTALLATION_TRANSITION_PENDING" if journal else "ACTIVE_VERSION_MISMATCH"
        return result
    if journal and journal["phase"] == "START_REQUESTED":
        try:
            from offline_upgrade import owner_command
            from initialize import CTL
            from membership import local_admin
            owner_command(agent, [CTL, "cluster", "installation-check", agent.config])
            status = local_admin(agent, "status")
            state = status["Global"]
            if status["Quorum"] and not state["Lifecycle"]["Maintenance"] and all(
                    item["Ready"] and item["Watermark"] == state["RequiredWatermark"]
                    for item in state["CurrentReadiness"]):
                result.update(state="COMPLETED", authoritative=True)
        except (RuntimeError, OSError, ValueError, KeyError):
            result["reason"] = "AUTHORITATIVE_UNAVAILABLE"
    return result


def manage(args):
    base = PREFIX.parent
    active = Path("/etc/mmdb/active")
    versions = inventory(base, active)
    result = {"version": 1, "installed": versions}
    if args.action == "versions":
        return result, 0
    agent = Agent(args.config)
    if Path(agent.d["legacy_config"]).exists():
        agent.config = Path(agent.d["legacy_config"])
    config = read(agent.config)
    require(config and config.get("postgres_prefix"), "INVALID_CONFIGURATION")
    journal = read(agent.ctrl / "offline-upgrade.json")
    source = Path(config["postgres_prefix"]).parent
    if args.action == "upgrade-status" or (journal and journal["phase"] == "START_REQUESTED"
            and args.to == source.name and not (args.prepare or args.stop or args.cancel or args.activate or args.check)):
        observed = installation_status(agent, config, active, journal)
        result.update(observed)
        return result, 0 if observed["installation_consistent"] else 1
    if journal and (journal["phase"] not in ("COMPLETED", "START_REQUESTED", "CANCELLED") or args.activate or args.cancel):
        source = Path(journal["old_config"]["postgres_prefix"]).parent
        target_name = Path(journal["new_config"]["postgres_prefix"]).parent.name
        require(not args.to or args.to == target_name, "UPGRADE_IN_PROGRESS")
    else:
        require(source.parent == base and source == active.resolve(strict=True),
                "ACTIVE_VERSION_MISMATCH")
        target_name = args.to
        if not target_name:
            candidates = [v["version"] for v in versions if v["status"] == "INSTALLED"]
            require(len(candidates) == 1, "TARGET_VERSION_REQUIRED")
            target_name = candidates[0]
    require(VERSION.fullmatch(target_name), "INVALID_TARGET_VERSION")
    target = base / target_name
    require(not args.check or not (args.prepare or args.stop or args.activate or args.cancel or args.proofs),
            "INVALID_ARGUMENTS")
    if args.cancel:
        require(journal is not None, "CLUSTER_OFFLINE_WINDOW_REQUIRED")
        from offline_upgrade import run
        return run(args, agent, config, source, target, {})
    if args.action == "rollback":
        require((target_name, source.name) in UPGRADE_PAIRS, "ROLLBACK_UNSUPPORTED")
    else:
        require((source.name, target_name) in UPGRADE_PAIRS, "UNSUPPORTED_UPGRADE_TARGET")
    require(target.is_dir(), "TARGET_VERSION_UNAVAILABLE")
    artifacts = compare(source, target)
    result.update(source=source.name, target=target_name, artifacts=artifacts,
                  artifact_compatible=True, allowed=False)
    if args.check:
        require(not (args.prepare or args.stop or args.activate or args.cancel or args.proofs), "INVALID_ARGUMENTS")
        from offline_upgrade import preflight
        proof = preflight(agent, config, source, target, artifacts)
        result.update(state="PREFLIGHT", authoritative=True, allowed=True, proof=proof)
        return result, 0
    from offline_upgrade import run
    return run(args, agent, config, source, target, artifacts)
