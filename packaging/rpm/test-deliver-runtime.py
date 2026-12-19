#!/usr/bin/env python3
"""Проверка доставки двух реальных runtime RPM в отдельный Git-репозиторий."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def test(old, new):
    script = Path(__file__).with_name("deliver-runtime.py")
    with tempfile.TemporaryDirectory(prefix="mmdb-delivery-test-") as directory:
        repo = Path(directory)
        subprocess.run(["git", "init", "-q", repo], check=True)
        (repo / ".gitignore").write_text("*.rpm\n*.srpm\n/.build/\n/.rpm-delivery-*\n")
        unrelated = repo / "user-owned.x86_64.rpm"
        other_arch = repo / "mmdb-runtime-p13-0.1.0-0.7.p13.el10.aarch64.rpm"
        unrelated.write_bytes(b"unknown")
        other_arch.write_bytes(b"other architecture")

        def delivery(package, digest=None, success=True):
            cmd = [sys.executable, script, package, "--repo", repo,
                   "--qualified-sha256", digest or sha(package)]
            result = subprocess.run(cmd, capture_output=True, text=True)
            assert (result.returncode == 0) == success, result.stdout + result.stderr

        delivery(old)
        delivery(old)
        assert sha(repo / old.name) == sha(old)
        delivery(new, "0" * 64, success=False)
        assert sha(repo / old.name) == sha(old)
        assert not (repo / new.name).exists()
        # Имитация аварийного прерывания после durable pending и до rename.
        ledger = repo / ".build/rpm-delivery/delivered.json"
        state = json.loads(ledger.read_text())
        partial = repo / (".rpm-delivery-" + "a" * 32)
        state["x86_64"]["pending"] = dict(name=new.name, sha256=sha(new), temporary=partial.name)
        ledger.write_text(json.dumps(state))
        partial.write_bytes(b"partial")
        delivery(new)
        delivery(new)
        assert not partial.exists()
        assert not (repo / old.name).exists()
        assert sha(repo / new.name) == sha(new)
        assert unrelated.read_bytes() == b"unknown"
        assert other_arch.read_bytes() == b"other architecture"
        assert not list(repo.glob(".rpm-delivery-*"))
        assert not subprocess.check_output(["git", "-C", repo, "ls-files", "*.rpm"])
        print("PASS: atomic delivery, idempotence, SHA failure, unknown files, architecture isolation")


if __name__ == "__main__":
    test(*(Path(arg).resolve(strict=True) for arg in sys.argv[1:]))
