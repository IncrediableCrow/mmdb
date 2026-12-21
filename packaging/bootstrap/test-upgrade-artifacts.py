#!/usr/bin/env python3
"""Отрицательные проверки на копиях артефактов двух реальных RPM."""
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile


def reject(check, expected):
    try:
        check()
    except RuntimeError as error:
        assert expected in str(error), (expected, str(error))
    else:
        raise AssertionError("Не получен отказ: " + expected)


def test(old, new):
    sys.path.insert(0, str(new / "libexec"))
    from versions import compare, inspect
    compare(old, new)
    compare(new, old)
    with tempfile.TemporaryDirectory(prefix="mmdb-upgrade-artifacts-") as directory:
        root = Path(directory)
        target = root / new.name
        files = ("build-provenance.json", "postgres-build.json", "bin/mmdbctl",
                 "pg/bin/postgres", "pg/lib/postgresql/mmdb.so")

        def restore():
            for relative in files:
                dest = target / relative
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(new / relative, dest)

        def change_manifest(name, change):
            path = target / name
            manifest = json.loads(path.read_text())
            change(manifest)
            path.write_text(json.dumps(manifest))

        reject(lambda: inspect(target), "INVALID_INSTALLATION_PREFIX")
        restore()
        with (target / "bin/mmdbctl").open("ab") as stream:
            stream.write(b"corruption")
        reject(lambda: compare(old, target), "ARTIFACT_INTEGRITY_FAILURE")
        restore()
        change_manifest("build-provenance.json", lambda value: value.update(hook_abi=4))
        reject(lambda: compare(old, target), "INCOMPATIBLE_ABI")
        restore()
        server = target / "pg/bin/postgres"
        with server.open("ab") as stream:
            stream.write(b"different server")
        changed = hashlib.sha256(server.read_bytes()).hexdigest()
        for name in ("postgres-build.json", "build-provenance.json"):
            change_manifest(name, lambda value: value.update(server_sha256=changed))
        reject(lambda: compare(old, target), "INCOMPATIBLE_PERSISTED_STATE: server_sha256")
        restore()
        change_manifest("build-provenance.json", lambda value: value.update(snapshot_formats=[17]))
        reject(lambda: compare(old, target), "INCOMPATIBLE_PERSISTED_STATE: snapshot_formats")
        reject(lambda: compare(target, old), "INCOMPATIBLE_PERSISTED_STATE: snapshot_formats")
        print("PASS: U06/U07/U08/U09/U10/U31 artifact-level compatibility controls")


if __name__ == "__main__":
    test(*(Path(arg).resolve(strict=True) for arg in sys.argv[1:]))
