#!/usr/bin/env python3
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = json.loads((ROOT / "protocol/manifest/versions.json").read_text())
PG = MANIFEST["postgres"]
VARIANT = os.environ.get("MMDB_POSTGRES_VARIANT", "stock")
PATCH = MANIFEST.get("postgres_" + VARIANT)
PROFILE = os.environ.get("P1_PROFILE", "native")
if PATCH:
    PROFILE = VARIANT + "-" + PROFILE
P10 = (VARIANT, PROFILE) in (("p91", "p91-p10-local"), ("p122a", "p122a-p13"))
CONFIGURE_FLAGS = [*PG["configure"], *(["--with-ssl=openssl"] if P10 else [])]
BUILD = ROOT / ".build" / PROFILE
SOURCE = BUILD / ("postgresql-" + PG["version"])
PATCHED = BUILD / "patched"
PATCH_DIR = ROOT / "src/postgres/patches"
PREFIX = BUILD / "install"
STAMP = BUILD / "postgres-build.json"


def run(*args, cwd=ROOT):
    subprocess.run(args, cwd=cwd, check=True)


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def digest(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify():
    if VARIANT not in ("stock", "p5", "p6", "p9", "p91", "p122a"):
        raise ValueError("Неизвестный MMDB_POSTGRES_VARIANT")
    for variant in ("postgres_p5", "postgres_p6", "postgres_p9", "postgres_p91", "postgres_p122a"):
        for entry in MANIFEST[variant]["series"]:
            assert re.fullmatch(r"[a-zA-Z0-9_-]+\.patch", entry["file"])
            if digest(PATCH_DIR / entry["file"]) != entry["sha256"]:
                raise ValueError("SHA256 patch не совпадает")
    for entry in MANIFEST["postgres_p122a"]["extension_series"]:
        if digest(ROOT / entry["file"]) != entry["sha256"]:
            raise ValueError("SHA256 extension patch не совпадает")
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", PROFILE):
        raise ValueError("Недопустимый P1_PROFILE")
    assert BUILD.parent == ROOT / ".build"
    assert not BUILD.parent.is_symlink() and not BUILD.is_symlink()
    assert re.fullmatch(r"[0-9a-f]{64}", PG["sha256"])
    assert PG["url"] == f'https://ftp.postgresql.org/pub/source/v{PG["version"]}/postgresql-{PG["version"]}.tar.bz2'
    assert PG["revision"] == "release archive v" + PG["version"]
    assert PG["patch_set"] == "none" and PG["abi"] > 0 and MANIFEST["protocol"] > 0
    assert re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+-dev", MANIFEST["mmdb_version"])
    assert re.findall(r"^go (.+)$", (ROOT / "go.mod").read_text(), re.M) == [MANIFEST["go"]]
    assert re.fullmatch(r"P[1-9][0-9]*", MANIFEST["stage"])
    for key in ("raft", "bbolt"):
        path, _ = MANIFEST[key].split()
        pins = re.findall(r"^\s*(?:require\s+)?(" + re.escape(path) + r"\s+v[0-9.]+)\s*$",
                          (ROOT / "go.mod").read_text(), re.M)
        assert [" ".join(pin.split()) for pin in pins] == [MANIFEST[key]]


def source():
    BUILD.mkdir(parents=True, exist_ok=True)
    archive = BUILD / (SOURCE.name + ".tar.bz2")
    if not archive.exists():
        candidate = archive.with_suffix(".download")
        supplied = os.environ.get("PG_SOURCE_ARCHIVE")
        if supplied:
            shutil.copyfile(supplied, candidate)
        else:
            with urllib.request.urlopen(PG["url"], timeout=90) as response, candidate.open("wb") as target:
                shutil.copyfileobj(response, target)
        if digest(candidate) != PG["sha256"]:
            candidate.unlink()
            raise ValueError("SHA256 архива PostgreSQL не совпадает")
        candidate.replace(archive)
    if digest(archive) != PG["sha256"]:
        raise ValueError("SHA256 архива PostgreSQL не совпадает")
    with tarfile.open(archive) as upstream:
        configure = upstream.extractfile(SOURCE.name + "/configure.ac").read().decode()
        if not re.search(r"AC_INIT\(\[PostgreSQL\], \[" + re.escape(PG["version"]) + r"\]", configure):
            raise ValueError("Версия исходников не совпадает с manifest")
        if not SOURCE.exists():
            upstream.extractall(BUILD, filter="data")
        else:
            for item in upstream.getmembers():
                if item.isfile():
                    with (BUILD / item.name).open("rb") as local:
                        if hashlib.file_digest(local, "sha256").digest() != hashlib.file_digest(
                            upstream.extractfile(item), "sha256"
                        ).digest():
                            raise ValueError("Изменены исходники: " + item.name)


def build_source():
    if not PATCH:
        return SOURCE
    if not PATCHED.exists():
        stage = BUILD / "patch-stage"
        if stage.exists():
            shutil.rmtree(stage)
        shutil.copytree(SOURCE, stage)
        for entry in PATCH["series"]:
            run("patch", "--batch", "--forward", "--fuzz=0", "-p1", "-i",
                PATCH_DIR / entry["file"], cwd=stage)
        stage.replace(PATCHED)
    paths = set()
    for path in PATCHED.rglob("*"):
        if path.is_file():
            relative = str(path.relative_to(PATCHED))
            paths.add(relative)
            expected = PATCH["files"].get(relative)
            if expected is None and not (SOURCE / relative).is_file():
                raise ValueError("Неожиданный patched файл: " + relative)
            if expected is None:
                expected = digest(SOURCE / relative)
            if digest(path) != expected:
                raise ValueError("Изменены patched исходники: " + relative)
    missing = ({str(p.relative_to(SOURCE)) for p in SOURCE.rglob("*") if p.is_file()} |
               PATCH["files"].keys()) - paths
    if missing:
        raise ValueError("Неполное дерево patched исходников")
    return PATCHED


def identity(pg_config):
    pg_config = Path(pg_config).resolve(strict=True)
    if pg_config != PREFIX / "bin/pg_config":
        raise ValueError("Требуется pg_config из изолированного prefix")
    def setting(key):
        return output(pg_config, key)
    if setting("--version") != "PostgreSQL " + PG["version"]:
        raise ValueError("Несовместимая версия PostgreSQL")
    flags = [f"--prefix={PREFIX}", *CONFIGURE_FLAGS]
    if shlex.split(setting("--configure")) != flags:
        raise ValueError("Несовместимые параметры configure")
    # Путь к server headers зависит от правил установки upstream.
    headers = Path(setting("--includedir-server")).resolve(strict=True)
    pgxs = Path(setting("--pgxs")).resolve(strict=True)
    if not headers.is_relative_to(PREFIX) or not pgxs.is_relative_to(PREFIX):
        raise ValueError("PGXS или headers вне изолированного prefix")
    if not (headers / "postgres.h").is_file() or not (headers / "pg_config.h").is_file():
        raise ValueError("Отсутствуют server headers")
    header_hashes = {str(path.relative_to(headers)): digest(path)
                     for path in sorted(headers.rglob("*.h"))}
    if Path(setting("--bindir")).resolve() != PREFIX / "bin":
        raise ValueError("Каталог PostgreSQL binaries вне изолированного prefix")
    return {
        "postgres": PG,
        **({"patch": PATCH} if PATCH else {}),
        "architecture": platform.machine(),
        "configure": flags,
        "pg_config_sha256": digest(pg_config),
        "server_sha256": digest(PREFIX / "bin/postgres"),
        "headers": header_hashes,
        "pgxs_sha256": digest(pgxs),
    }


def postgres():
    for variable in ("CC", "CFLAGS", "CPPFLAGS", "LDFLAGS", "DESTDIR"):
        if os.environ.get(variable):
            raise ValueError("Профиль сборки не допускает переопределение " + variable)
    for prerequisite in ("gcc", "make", "bison", "flex", "perl"):
        if shutil.which(prerequisite) is None:
            raise ValueError("Отсутствует инструмент: " + prerequisite)
    compiler = output("gcc", "-dumpfullversion")
    if "GCC " + compiler.split(".")[0] != MANIFEST["compiler"]:
        raise ValueError("Требуется " + MANIFEST["compiler"])
    source()
    tree = build_source()
    if STAMP.exists():
        if json.loads(STAMP.read_text()) != identity(PREFIX / "bin/pg_config"):
            raise ValueError("Изменена установленная сборка PostgreSQL")
        return
    obj = BUILD / "obj"
    obj.mkdir(exist_ok=True)
    run(tree / "configure", f"--prefix={PREFIX}", *CONFIGURE_FLAGS, cwd=obj)
    run("make", "-C", "src/backend", "generated-headers", cwd=obj)
    run("make", "-j" + os.environ.get("JOBS", "4"), cwd=obj)
    run("make", "install", cwd=obj)
    temporary = STAMP.with_suffix(".tmp")
    temporary.write_text(json.dumps(identity(PREFIX / "bin/pg_config"), indent=2) + "\n")
    temporary.replace(STAMP)


def extension(origin_trial=False, client_trial=False):
    if origin_trial and (VARIANT != "p6" or PROFILE != "p6-origin-trial"):
        raise ValueError("Origin trial требует отдельный P1_PROFILE=origin-trial и p6")
    if not origin_trial and PROFILE == "p6-origin-trial":
        raise ValueError("Origin trial prefix зарезервирован")
    if client_trial != (P10 or (VARIANT in ("p9", "p91") and PROFILE == VARIANT + "-client-trial")):
        raise ValueError("Client trial требует изолированный профиль client-trial или p10-local")
    postgres()
    actual = identity(os.environ.get("PG_CONFIG", PREFIX / "bin/pg_config"))
    if json.loads(STAMP.read_text()) != actual:
        raise ValueError("Несовместимый PostgreSQL build contract")
    ext = BUILD / "extension"
    ext.mkdir(exist_ok=True)
    version = MANIFEST["mmdb_version"]
    # Версия SQL extension соответствует версии её диагностического API.
    sql_version = str(PG["abi"])
    (ext / "mmdb.control").write_text(
        f"default_version = '{sql_version}'\nmodule_pathname = '$libdir/mmdb'\nrelocatable = true\n"
    )
    patch_set = PATCH["patch_set"] if PATCH else PG["patch_set"]
    hook_abi = PATCH["hook_abi"] if PATCH else 0
    (ext / "p1_build.h").write_text(
        f'#define MMDB_VERSION "{version}"\n'
        f'#define MMDB_ABI {PG["abi"]}\n'
        f'#define MMDB_SERVER_SHA256 "{actual["server_sha256"]}"\n'
        f'#define MMDB_ARCH "{actual["architecture"]}"\n'
        f'#define MMDB_SOURCE_SHA256 "{PG["sha256"]}"\n'
        f'#define MMDB_PATCH_SET "{patch_set}"\n'
        f'#define MMDB_HOOK_ABI {hook_abi}\n'
        f'#define MMDB_ORIGIN_TRIAL {int(origin_trial or client_trial)}\n'
        f'#define MMDB_CLIENT_TRIAL {int(client_trial)}\n'
        f'#define MMDB_TRANSPARENT_TRIAL {int(client_trial and VARIANT in ("p91", "p122a"))}\n'
        f'#define MMDB_PROTOCOL {MANIFEST["protocol"]}\n'
        f'#define MMDB_PG_VERSION_NUM {int(PG["version"].split(".")[0]) * 10000 + int(PG["version"].split(".")[1])}\n'
    )
    shutil.copyfile(ROOT / "src/postgres/extension/mmdb.c", ext / "mmdb.c")
    shutil.copyfile(ROOT / "src/postgres/extension/transaction_adapter.h", ext / "transaction_adapter.h")
    shutil.copyfile(ROOT / "src/postgres/extension/writeset_collector.h", ext / "writeset_collector.h")
    shutil.copyfile(ROOT / "src/postgres/extension/origin_commit.h", ext / "origin_commit.h")
    shutil.copyfile(ROOT / "src/postgres/extension/client_trial.h", ext / "client_trial.h")
    shutil.copyfile(ROOT / "src/postgres/extension/transparent_trial.h", ext / "transparent_trial.h")
    sql = (ROOT / "src/postgres/extension/mmdb.sql").read_text()
    if client_trial:
        sql += (ROOT / "src/postgres/extension/client_trial.sql").read_text()
    (ext / f"mmdb--{sql_version}.sql").write_text(sql)
    (ext / "Makefile").write_text(
        f"EXTENSION = mmdb\nMODULES = mmdb\nDATA = mmdb--{sql_version}.sql\n"
        "PG_CONFIG := " + str(PREFIX / "bin/pg_config") + "\n"
        "PGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\nmmdb.o: p1_build.h transaction_adapter.h writeset_collector.h origin_commit.h client_trial.h transparent_trial.h\n"
    )
    if VARIANT == "p122a":
        shutil.copyfile(ROOT / "src/postgres/extension/patches/execution_trial.h", ext / "execution_trial.h")
        for entry in PATCH["extension_series"]:
            run("patch", "--batch", "--fuzz=0", "-p1", "-i", ROOT / entry["file"], cwd=ext)
        for filename, expected in PATCH["extension_files"].items():
            if digest(ext / filename) != expected:
                raise ValueError("Несовместимый принятый extension source: " + filename)
        # PGXS должен пересобрать объект при изменении lifecycle header.
        with (ext / "Makefile").open("a") as stream:
            stream.write("mmdb.o: execution_trial.h\n")
    run("make", "all", "install", cwd=ext)


def smoke():
    extension()
    run("python3", ROOT / "tests/integration/abi_smoke.py", PREFIX, BUILD)


def docs():
    for file in (ROOT / "README.md", ROOT / "THIRD_PARTY_NOTICES.md"):
        for link in re.findall(r"\]\(([^\s)]+)\)", file.read_text()):
            target = link.split("#")[0]
            if target and "://" not in target and not (file.parent / target).exists():
                raise ValueError(f"{file.relative_to(ROOT)}: отсутствует {target}")


def clean():
    if BUILD.exists():
        shutil.rmtree(BUILD)


if __name__ == "__main__":
    commands = {"verify": verify, "source": source, "postgres": postgres, "extension": extension,
                "smoke": smoke, "clean": clean, "docs": docs, "origin-trial-extension": lambda: extension(True),
                "client-trial-extension": lambda: extension(client_trial=True)}
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=[*commands, "toolchain"])
    parser.add_argument("tool", nargs="?")
    args = parser.parse_args()
    try:
        if sys.flags.optimize:
            raise ValueError("Отключите PYTHONOPTIMIZE для проверок сборки")
        verify()
        if args.command == "toolchain":
            if not args.tool or output(args.tool, "env", "GOVERSION") != "go" + MANIFEST["go"]:
                raise ValueError("Требуется Go " + MANIFEST["go"])
            for key in ("raft", "bbolt"):
                path, _ = MANIFEST[key].split()
                module = json.loads(output(args.tool, "list", "-m", "-json", path))
                if module.get("Replace") or f'{module["Path"]} {module["Version"]}' != MANIFEST[key]:
                    raise ValueError("Несовместимый pin " + key)

        elif args.command in ("source", "postgres", "extension", "smoke", "clean", "origin-trial-extension", "client-trial-extension"):
            BUILD.parent.mkdir(exist_ok=True)
            with (BUILD.parent / (BUILD.name + ".lock")).open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                commands[args.command]()
        else:
            commands[args.command]()
    except (AssertionError, OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Сборка {args.command}: {error or 'некорректный manifest или build path'}\n")
