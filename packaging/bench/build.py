"""Детерминированная автономная поставка без сторонних модулей Python."""
from pathlib import Path
import hashlib
import sys
import zipfile

target = Path(sys.argv[1])
with target.open("xb") as out:
    out.write(b"#!/usr/bin/python3\n")
    with zipfile.ZipFile(out, "w") as archive:
        for name in ("__main__.py", "infra.py", "loadgen.py", "reports.py", "pathtrace.py", "QUICKSTART.txt"):
            archive.writestr(zipfile.ZipInfo(name), Path(__file__).with_name(name).read_bytes())
target.chmod(0o755)
print(hashlib.sha256(target.read_bytes()).hexdigest(), target)
