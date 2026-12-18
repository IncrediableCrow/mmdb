#!/usr/bin/env python3
"""Установка точного Go toolchain из проверенного архива или module proxy."""
import argparse
import hashlib
import os
from pathlib import Path, PurePosixPath
import platform
import shutil
import stat
import subprocess
import tempfile
import urllib.request
import zipfile

PINS = {
    'x86_64': ('amd64', '0221cfe82f9c88c717677cb5c1f59f598d177cd7eac18c11f90ae29432d356f9'),
    'aarch64': ('arm64', '546033959cfc917b439851f7bcd64e973dd18e83b1c333c6d609a891ed2b77a6'),
}


def main(args):
    arch, expected = PINS[platform.machine()]
    version = f'v0.0.1-go1.26.4.linux-{arch}'
    prefix = f'golang.org/toolchain@{version}/'
    destination = args.destination.resolve()
    if destination.exists():
        raise SystemExit('Каталог toolchain уже существует')
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='p13-go-', dir=destination.parent) as temp:
        work = Path(temp)
        archive = args.archive.resolve() if args.archive else work/'go.zip'
        if not args.archive:
            with urllib.request.urlopen(f'https://proxy.golang.org/golang.org/toolchain/@v/{version}.zip',timeout=120) as source, archive.open('wb') as target:
                shutil.copyfileobj(source,target)
        with archive.open('rb') as stream:
            if hashlib.file_digest(stream,'sha256').hexdigest()!=expected:
                raise ValueError('SHA256 Go toolchain не совпадает')
        tree=work/'toolchain';tree.mkdir()
        with zipfile.ZipFile(archive) as source:
            for item in source.infolist():
                if not item.filename.startswith(prefix):raise ValueError('неверный prefix Go archive')
                relative=PurePosixPath(item.filename[len(prefix):])
                if relative.is_absolute() or '..' in relative.parts:raise ValueError('неверный путь Go archive')
                target=tree.joinpath(*relative.parts)
                mode=item.external_attr>>16
                if item.is_dir():target.mkdir(parents=True,exist_ok=True);continue
                if not stat.S_ISREG(mode):raise ValueError('необычный тип записи Go archive')
                target.parent.mkdir(parents=True,exist_ok=True)
                with source.open(item) as f,target.open('xb') as g:shutil.copyfileobj(f,g)
                target.chmod(mode & 0o777)
        env=dict(os.environ,GOTOOLCHAIN='local');env.pop('GOROOT',None)
        actual=subprocess.check_output([tree/'bin/go','env','GOVERSION','GOARCH'],env=env,text=True).splitlines()
        if actual!=['go1.26.4',arch]:raise ValueError('версия/архитектура не совпадает')
        tree.rename(destination)
    print(destination/'bin')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('destination',type=Path);parser.add_argument('--archive',type=Path)
    main(parser.parse_args())
