"""Точные SIGKILL cuts на pre-WAL hook и после commit status."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
from workspace_tmp import temporary_root
import time

parser = argparse.ArgumentParser()
parser.add_argument("prefix", type=Path)
args = parser.parse_args()
if os.getuid() == 0:
    raise SystemExit("Нужен непривилегированный пользователь")

binpath = args.prefix.resolve() / "bin"
includedir = subprocess.check_output([binpath/"pg_config", "--includedir-server"], text=True).strip()
temporary_root()
environment = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
environment["LC_ALL"] = "C"
source = Path(__file__).with_name("wal_fixture.c").resolve()
for boundary in ("before-wal", "after-status"):
    with tempfile.TemporaryDirectory(prefix="mmdb-p5-wal-", dir=temporary_root()) as temp:
        root = Path(temp)
        data = root / "data"
        library = root / "cut.so"
        subprocess.run(["cc", "-fPIC", "-shared", "-I"+includedir, "-o", library, source], check=True)
        def pg(binname, *options, check=True):
            return subprocess.run([binpath/binname, *options], capture_output=True,
                                  env=environment, text=True, check=check, timeout=8)

        pg("initdb", "-D", data, "-A", "trust", "--no-locale")
        pg("pg_ctl", "-D", data, "-l", root/"postgres.log", "-w", "start",
           "-o", f"-c listen_addresses= -c unix_socket_directories={root} -c dynamic_shared_memory_type=mmap -c synchronous_commit=on -c fsync=on")
        base = [binpath/"psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", root, "-d", "postgres"]
        def sql(statement):
            result = subprocess.run([*base, "-c", statement], capture_output=True, text=True,
                                    env=environment, timeout=5)
            if result.returncode:
                return None
            return result.stdout.strip()

        client = None
        paused = None
        try:
            assert sql("CREATE TABLE cut_marker(id integer PRIMARY KEY)") == "CREATE TABLE"
            app = "mmdb-p5-" + boundary
            client = subprocess.Popen([*base, "-c", f"LOAD '{library}'", "-c", "BEGIN",
                                       "-c", "INSERT INTO cut_marker VALUES (1)", "-c", "COMMIT"],
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                      env=dict(environment, PGAPPNAME=app))
            timeout = time.monotonic() + 5
            while time.monotonic() < timeout:
                pid = sql(f"SELECT pid FROM pg_stat_activity WHERE application_name='{app}'")
                if pid:
                    status = Path(f"/proc/{int(pid)}/status")
                    if status.exists() and any(line.startswith("State:\tT") for line in status.read_text().splitlines()):
                        paused = int(pid)
                        break
                if client.poll() is not None:
                    raise RuntimeError(client.communicate())
                time.sleep(0.02)
            else:
                raise RuntimeError("Граница test cut не достигнута")
            visible = sql("SELECT count(*) FROM cut_marker")
            expected = "0" if boundary == "before-wal" else "1"
            assert visible == expected, (visible, expected)
            os.kill(paused, signal.SIGKILL)
            paused = None
            out, err = client.communicate(timeout=8)
            assert client.returncode != 0 and "COMMIT" not in out.splitlines(), (out, err)
            timeout = time.monotonic() + 5
            while time.monotonic() < timeout:
                recovered = sql("SELECT count(*) FROM cut_marker")
                if recovered is not None:
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError("PostgreSQL не вернулся после crash recovery")
            assert recovered == expected, (recovered, expected)
            print(json.dumps({"boundary": boundary, "visible": visible, "recovered": recovered,
                              "client_confirmed": False, "status": "PASS"}), flush=True)
        finally:
            if paused is not None:
                try:
                    os.kill(paused, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            if client is not None and client.poll() is None:
                client.kill()
                client.wait()
            pg("pg_ctl", "-D", data, "-w", "stop", "-m", "immediate", check=False)
