"""Каталог временных файлов локальных интеграционных проверок."""

import os
from pathlib import Path


def temporary_root():
    path = Path(__file__).resolve().parents[2] / ".build" / "tmp"
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.environ["TMPDIR"] = str(path)
    return path
