"""Штатные PostgreSQL regress и isolation на локальном временном экземпляре."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
from workspace_tmp import temporary_root

parser = argparse.ArgumentParser()
parser.add_argument("build", type=Path)
parser.add_argument("--preload", action="store_true")
args = parser.parse_args()
if os.getuid() == 0:
    raise SystemExit("Запустите от непривилегированного пользователя")
profile = args.build.resolve()
source = profile / "patched"
if not source.exists():
    source = profile / "postgresql-18.4"
environment = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
environment["LC_ALL"] = "C"
with tempfile.TemporaryDirectory(prefix="mmdb-p5-regress-", dir=temporary_root()) as directory:
    root = Path(directory)
    environment["TMPDIR"] = str(root)
    config = root / "config"
    config.write_text("dynamic_shared_memory_type = mmap\n" +
                      ("shared_preload_libraries = 'mmdb'\n" if args.preload else ""))
    for group, runner, schedule in (("regress", "pg_regress", "parallel_schedule"),
                                    ("isolation", "pg_isolation_regress", "isolation_schedule")):
        obj = profile / "obj" / "src/test" / group
        inputs = source / "src/test" / group
        output = root / group
        output.mkdir()
        cmd = [obj / runner, f"--bindir={profile/'install/bin'}", f"--inputdir={inputs}",
               f"--outputdir={output}", f"--temp-instance={output/'instance'}",
               f"--temp-config={config}", f"--schedule={inputs/schedule}", "--max-connections=8"]
        if group == "regress":
            cmd.append(f"--dlpath={obj}")
        run = subprocess.run(cmd, cwd=output, env=environment, check=False)
        if run.returncode:
            for log in ("regression.diffs", "log/postmaster.log"):
                if (output / log).exists():
                    print((output / log).read_text(), flush=True)
            raise SystemExit(run.returncode)
