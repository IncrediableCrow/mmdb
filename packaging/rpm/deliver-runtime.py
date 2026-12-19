#!/usr/bin/env python3
"""Доставка квалифицированного runtime RPM по подтверждённому SHA256."""
import argparse
import fcntl
import hashlib
import json
import os
import re
import secrets
from pathlib import Path
import shutil
import subprocess
import tempfile


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write(destination, writer, mode=0o600, owned_temp=None):
    if owned_temp is None:
        fd, temporary = tempfile.mkstemp(prefix=".rpm-delivery-", dir=destination.parent)
    else:
        temporary = owned_temp
        fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "w+b") as stream:
            os.fchmod(stream.fileno(), mode)
            os.chmod(temporary, mode)
            writer(stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, destination)
        sync_directory(destination.parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def deliver(source, expected, repo):
    source = source.resolve(strict=True)
    metadata = subprocess.check_output(
        ["rpm", "-qp", "--qf", "%{NAME}|%{VERSION}|%{RELEASE}|%{ARCH}", str(source)],
        text=True,
    ).split("|")
    name, version, release, arch = metadata
    if name != "mmdb-runtime-p13" or arch not in {"x86_64", "aarch64"}:
        raise ValueError("Требуется runtime RPM поддерживаемой архитектуры")
    filename = f"{name}-{version}-{release}.{arch}.rpm"
    if not re.fullmatch(r"[a-zA-Z0-9._+~-]+", filename) or source.name != filename or sha(source) != expected:
        raise ValueError("Имя или SHA256 квалифицированного RPM не совпадает")
    if subprocess.check_output(["git", "-C", str(repo), "ls-files", "*.rpm"], text=True).strip():
        raise ValueError("В Git index обнаружены RPM")
    subprocess.run(["git", "-C", str(repo), "check-ignore", "-v", filename], check=True)
    state_dir = repo / ".build" / "rpm-delivery"
    state_dir.mkdir(parents=True, exist_ok=True)
    if state_dir.is_symlink() or state_dir.parent.is_symlink():
        raise ValueError("Символическая ссылка в каталоге реестра доставки")
    lock_fd = os.open(state_dir / "lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(lock_fd, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        ledger = state_dir / "delivered.json"
        if ledger.is_symlink():
            raise ValueError("Символическая ссылка в реестре доставки")
        state = json.loads(ledger.read_text()) if ledger.exists() else {}
        target = repo / filename
        owned = state.get(arch, {})
        # Совместимость с записью первоначальной доставки.
        if "name" in owned:
            owned = {"current": owned, "retired": []}
        current = owned.get("current")
        pending = owned.get("pending")
        entry = {"name": filename, "sha256": expected}

        def persist():
            state[arch] = owned
            atomic_write(ledger, lambda stream: stream.write(json.dumps(state, indent=2).encode()))

        pending_entry = {key: pending[key] for key in ("name", "sha256")} if pending else None
        if pending and pending_entry != entry:
            raise ValueError("Требуется завершить прежнюю атомарную доставку")
        if target.is_symlink() or (target.exists() and (not target.is_file() or sha(target) != expected)):
            raise ValueError(f"Конфликт с существующим файлом {target}")
        if target.exists() and current != entry and pending_entry != entry:
            # Не присваиваем неизвестный пользовательский файл очистке.
            print(f"{expected}  {target} (существующий файл сохранён)")
            return
        if pending and pending.get("temporary"):
            partial = repo / pending["temporary"]
            if partial.parent != repo or not re.fullmatch(r"\.rpm-delivery-[0-9a-f]{32}", partial.name):
                raise ValueError("Несовместимый временный путь реестра доставки")
            if partial.is_symlink() or partial.exists() and not partial.is_file():
                raise ValueError("Конфликт временного файла доставки")
            if partial.exists():
                partial.unlink()
                sync_directory(repo)
        if not target.exists():
            temporary = repo / (".rpm-delivery-" + secrets.token_hex(16))
            owned["pending"] = dict(entry, temporary=temporary.name)
            persist()

            def copy(stream):
                with source.open("rb") as original:
                    shutil.copyfileobj(original, stream)
                stream.flush()
                stream.seek(0)
                if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                    raise ValueError("SHA256 временного RPM не совпадает")

            atomic_write(target, copy, 0o644, owned_temp=temporary)
        if sha(target) != expected:
            raise ValueError("SHA256 доставленного RPM не совпадает")
        retired = owned.setdefault("retired", [])
        if current and current != entry:
            retired.append(current)
        owned["current"] = entry
        owned.pop("pending", None)
        persist()
        # Реестр сохраняет кандидатов очистки до завершения удаления.
        # При изменении пользователем файл сохраняется и исключается из реестра.
        for previous in list(retired):
            prior_name = previous["name"]
            old = repo / prior_name
            if (old.parent == repo and prior_name.startswith(name + "-")
                    and prior_name.endswith("." + arch + ".rpm")
                    and old != target and not old.is_symlink() and old.is_file()
                    and sha(old) == previous["sha256"]):
                old.unlink()
                sync_directory(repo)
            retired.remove(previous)
            persist()
        print(f"{expected}  {target}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rpm", type=Path)
    parser.add_argument("--qualified-sha256", required=True,
                        help="SHA256 из принятого результата квалификации")
    parser.add_argument("--repo", type=Path, default=Path("/workspace/github/mmdb"))
    args = parser.parse_args()
    deliver(args.rpm, args.qualified_sha256, args.repo.resolve(strict=True))


if __name__ == "__main__":
    main()
