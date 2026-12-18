"""Изолированная проверка ABI, использует только временный Unix socket."""
import hashlib
import json
import os
from pathlib import Path
import pwd
import subprocess
import sys
import tempfile
from workspace_tmp import temporary_root

packaged = "--packaged" in sys.argv
if packaged:
    sys.argv.remove("--packaged")
prefix, build = (Path(path).resolve(strict=True) for path in sys.argv[1:])
root = Path(__file__).resolve().parents[2]
stamp = json.loads((build / "postgres-build.json").read_text())
manifest = json.loads((root / "protocol/manifest/versions.json").read_text())
assert prefix == (build / ("pg" if packaged else "install")).resolve(strict=True)
if packaged:
    with (prefix / "lib/postgresql/mmdb.so").open("rb") as extension:
        assert hashlib.file_digest(extension, "sha256").hexdigest() == stamp["extension_sha256"]
assert stamp["postgres"] == manifest["postgres"]
if "patch" in stamp:
    assert stamp["patch"] in (manifest["postgres_p5"], manifest["postgres_p6"], manifest["postgres_p9"], manifest["postgres_p91"], manifest["postgres_p122a"])
with (prefix / "bin/postgres").open("rb") as server:
    assert hashlib.file_digest(server, "sha256").hexdigest() == stamp["server_sha256"]
account = pwd.getpwnam("nobody") if os.getuid() == 0 else None
temporary_root()
environment = {**os.environ, "LC_ALL": "C"}
other_extension = os.environ.get("P1_OTHER_EXTENSION")
for key in tuple(environment):
    if key.startswith("PG"):
        del environment[key]

with tempfile.TemporaryDirectory(prefix="mmdb-p1-", dir=temporary_root()) as work:
    path = Path(work)
    if account:
        os.chown(path, account.pw_uid, account.pw_gid)

    def pg(binary, *args, check=True):
        command = [prefix / "bin" / binary, *args]
        if account:
            command = ["runuser", "-u", account.pw_name, "--", *command]
        return subprocess.run(command, check=check, capture_output=True, text=True,
                              cwd=path, env=environment)

    def query(sql, check=True):
        return pg("psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", work,
                  "-d", "postgres", "-c", sql, check=check)

    data = path / "data"
    installed = Path(subprocess.check_output([prefix / "bin/pg_config", "--pkglibdir"], text=True).strip())
    assert installed.is_relative_to(prefix)
    incompatible = path / "mmdb_other_build.so"
    # Подменяем только ожидаемый хеш внутри fixture, не в установленном расширении.
    image = (installed / "mmdb.so").read_bytes()
    expected = stamp["server_sha256"].encode()
    assert image.count(expected) >= 1
    incompatible.write_bytes(image.replace(expected, b"0" * len(expected)))
    pg("initdb", "-D", data, "-A", "trust", "--no-locale")
    try:
        pg("pg_ctl", "-D", data, "-l", path / "postgres.log", "-w", "start",
           "-o", f"-c listen_addresses= -c unix_socket_directories={work} -c dynamic_shared_memory_type=mmap" + (" -c huge_pages=off" if packaged else ""))
        query("CREATE EXTENSION mmdb")
        info = json.loads(query("SELECT mmdb_build_info()").stdout)
        assert info["mmdb_version"] == manifest["mmdb_version"]
        assert info["abi"] == manifest["postgres"]["abi"]
        assert info["hook_abi"] == stamp.get("patch", {}).get("hook_abi", 0)
        assert info["protocol"] == manifest["protocol"]
        assert info["postgres_version_num"] == int(query("SHOW server_version_num").stdout)
        assert info["source_sha256"] == manifest["postgres"]["sha256"]
        assert info["server_sha256"] == stamp["server_sha256"]
        assert info["architecture"] == stamp["architecture"] and info["patch_set"] == stamp.get("patch", manifest["postgres"])["patch_set"]
        cli = subprocess.check_output([build / "bin/mmdbctl" if packaged else root / ".build/mmdbctl", "version"], text=True)
        assert json.loads(cli) == manifest
        caps = json.loads(query("SELECT mmdb_capabilities()").stdout)
        assert caps == {"diagnostics": True, "distributed_transaction_processing": False}
        assert query("SELECT count(*) FROM pg_depend d JOIN pg_extension e "
                     "ON d.refobjid=e.oid WHERE e.extname='mmdb' AND d.deptype='e'").stdout.strip() == (
                         "6" if info.get("client_trial") else "2")
        mismatch = query(f"LOAD '{incompatible}'", check=False)
        assert mismatch.returncode and "несовместимый PostgreSQL ABI" in mismatch.stderr, mismatch.stderr
        if other_extension:
            other_build = path / "mmdb_reference.so"
            other_build.write_bytes(Path(other_extension).read_bytes())
            mismatch = query(f"LOAD '{other_build}'", check=False)
            assert mismatch.returncode and (
                "несовместимый PostgreSQL ABI" in mismatch.stderr or
                ("undefined symbol" in mismatch.stderr and "mmdb_" in mismatch.stderr)), mismatch.stderr
        print(json.dumps({"build": info, "capabilities": caps, "abi_mismatch_rejected": True,
                          "other_build_rejected": bool(other_extension)}, ensure_ascii=False))
    except subprocess.CalledProcessError as error:
        print(error.stdout, error.stderr, file=sys.stderr)
        if (path / "postgres.log").exists():
            print((path / "postgres.log").read_text(), file=sys.stderr)
        raise
    finally:
        pg("pg_ctl", "-D", data, "-w", "stop", "-m", "fast", check=False)
