"""Локальный SELECT 1 без managed admission в трёх профилях PostgreSQL."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from workspace_tmp import temporary_root

if os.getuid() == 0 or len(sys.argv) != 3:
    raise SystemExit("Нужны stock/patched prefixes и непривилегированный пользователь")
for label, prefix, preload in (("stock", sys.argv[1], False),
                               ("patched", sys.argv[2], False),
                               ("preload", sys.argv[2], True)):
    bindir = Path(prefix).resolve() / "bin"
    with tempfile.TemporaryDirectory(prefix="mmdb-p5-measure-", dir=temporary_root()) as work:
        root = Path(work)
        data = root / "data"
        script = root / "sample.sql"
        script.write_text("SELECT 1;\n")
        subprocess.run([bindir/"initdb", "-D", data, "-A", "trust", "--no-locale"],
                       check=True, stdout=subprocess.DEVNULL)
        options = f"-c listen_addresses= -c unix_socket_directories={work} -c dynamic_shared_memory_type=mmap"
        if preload:
            options += " -c shared_preload_libraries=mmdb"
        subprocess.run([bindir/"pg_ctl", "-D", data, "-l", root/"postgres.log", "-w", "start", "-o", options],
                       check=True, stdout=subprocess.DEVNULL)
        try:
            for sample in range(3):
                result = subprocess.check_output([bindir/"pgbench", "-n", "-h", work, "-f", script,
                                                  "-c", "1", "-t", "1000", "postgres"], text=True)
                line = next(line for line in result.splitlines() if line.startswith("latency average"))
                print(label, sample+1, line, flush=True)
        finally:
            subprocess.run([bindir/"pg_ctl", "-D", data, "-w", "stop", "-m", "fast"], check=True,
                           stdout=subprocess.DEVNULL)
