#!/usr/bin/env python3
"""Проверка RPM payload в отдельном rpmdb, без изменения системного RPM db."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import pwd
import subprocess as sp
import sys

REPO = Path(__file__).resolve().parents[2]


def run(args, **kwargs):
    try:
        return sp.check_output([str(a) for a in args], text=True, **kwargs).strip()
    except sp.CalledProcessError as error:
        if error.output: print(error.output,flush=True)
        raise


def digest_tree(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob('*') if p.is_file()}


def main(args):
    if os.geteuid() != 0:
        raise SystemExit('Изолированный rpm --root требует root; PostgreSQL запускается как nobody')
    work = Path(args.work).resolve()
    work.mkdir(parents=True, mode=0o755)
    root = work/'root'
    root.mkdir()
    runtime = Path(args.runtime).resolve(strict=True)
    devel = Path(args.devel).resolve(strict=True)
    packages = [runtime, devel]
    names = [run(['rpm','-qp','--qf','%{NAME}',p]) for p in packages]
    assert names == ['mmdb-runtime-p13','mmdb-runtime-p13-devel'], names
    versions = [run(['rpm','-qp','--qf','%{VERSION}-%{RELEASE}.%{ARCH}',p]) for p in packages]
    assert versions[0] == versions[1]
    # Проверяем автоматически вычисленные зависимости в фактической OL10
    # среде, отдельно от пустого тестового rpmdb.
    for p in packages:
        run(['rpm','-K','--nosignature',p])
        for dependency in run(['rpm','-qpR',p]).splitlines():
            if dependency.startswith('rpmlib(') or dependency.startswith(names[0]):
                continue
            run(['rpm','-q','--whatprovides',dependency])
    rpm = ['rpm','--root',root]
    run(rpm+['--initdb'])
    if args.diagnostic_fakeowner:
        probe=work/'fchmod-probe'
        fd=os.open(probe,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o200)
        os.fchmod(fd,0o755);os.close(fd)
        assert probe.stat().st_mode & 0o777 != 0o755, 'fchmod работает: diagnostic path неприменим'
        os.chmod(probe,0o755)
        assert probe.stat().st_mode & 0o777 == 0o755
    def verify_install(phase):
        for n in names:
            check=sp.run([str(a) for a in rpm+['-V','--nodeps',n]],text=True,capture_output=True)
            if check.returncode:
                (work/f'{phase}-{n}-verify-original.log').write_text(check.stdout+check.stderr)
                if not args.diagnostic_fakeowner or check.stderr or not all(line.startswith('.M....... ') for line in check.stdout.splitlines()) or not check.stdout:
                    raise RuntimeError(check.stdout+check.stderr)
                # Только атрибут mode из RPM db, никакого исправления bytes,
                # ownership, timestamps или содержимого пользовательских данных.
                for line in run(rpm+['-q','--dump',n]).splitlines():
                    fields=line.split();target=root/fields[0].lstrip('/')
                    if target.is_symlink():continue
                    assert target.resolve().is_relative_to(root.resolve())
                    os.chmod(target,int(fields[4],8)&0o7777)
            run(rpm+['-V','--nodeps',n])
    run(rpm+['-i','--nodeps',*packages])
    verify_install('install')
    prefix_list = list((root/'opt/mmdb-p13').iterdir())
    assert len(prefix_list)==1
    prefix=prefix_list[0]
    stamp=json.loads((prefix/'postgres-build.json').read_text())
    assert stamp['patch']['hook_abi']==5 and stamp['patch']['patch_set']=='p122a-core-1'
    for name in ('postgres','mmdbctl'):
        binary=prefix/('pg/bin/postgres' if name=='postgres' else 'bin/mmdbctl')
        print(run([binary,'--version'] if name=='postgres' else [binary,'version']),flush=True)
    # Проверка relocatable PGXS после установки matching devel.
    headers=Path(run([prefix/'pg/bin/pg_config','--includedir-server']))
    pgxs=Path(run([prefix/'pg/bin/pg_config','--pgxs']))
    assert headers.is_relative_to(prefix) and (headers/'postgres.h').is_file()
    assert pgxs.is_relative_to(prefix) and pgxs.is_file()
    probe_dir=work/'pgxs-probe';probe_dir.mkdir()
    (probe_dir/'probe.c').write_text('#include "postgres.h"\n#include "fmgr.h"\nPG_MODULE_MAGIC;\n')
    (probe_dir/'Makefile').write_text('MODULES = probe\nPGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\n')
    commands=run(['make','-C',probe_dir,'PG_CONFIG='+str(prefix/'pg/bin/pg_config')])
    (work/'pgxs-probe.log').write_text(commands+'\n')
    assert '-I'+str(headers) in commands and (probe_dir/'probe.so').is_file(), 'PGXS не использовал matching installed headers'
    # ABI smoke проверяет реально загруженное расширение, capability и reject
    # подменённого server binding, отдельно от сохранённых PGDATA.
    sp.run([sys.executable,'-B',REPO/'tests/integration/abi_smoke.py',prefix/'pg',prefix,'--packaged'],check=True)
    account=pwd.getpwnam('nobody')
    cluster_root=work/'cluster-home'
    if args.cluster:
        cluster_root.mkdir(mode=0o700)
        os.chown(cluster_root,account.pw_uid,account.pw_gid)
        sp.run(['runuser','-u',account.pw_name,'--',sys.executable,'-B',REPO/'packaging/rpm/test-cluster.py','--prefix',prefix,'--work',cluster_root/'lab','--port-base',str(args.port_base)],check=True)
    data_root=root/'var/lib/mmdb-p13-test';data_root.mkdir(parents=True,mode=0o700)
    os.chown(data_root,account.pw_uid,account.pw_gid)
    config=root/'etc/mmdb-p13-test';config.mkdir(parents=True)
    (config/'config.json').write_text('{"fixture":true}\n')
    data=data_root/'data'
    def pg(name,*arguments):
        return run(['runuser','-u',account.pw_name,'--',prefix/'pg/bin'/name,*arguments])
    def start():
        pg('pg_ctl','-D',data,'-l',work/'postgres.log','-w','start','-o',f'-c listen_addresses= -c unix_socket_directories={data_root} -c dynamic_shared_memory_type=mmap -c huge_pages=off -c shared_preload_libraries=mmdb')
    # Для log file worker имеет доступ к своему каталогу.
    log=work/'postgres.log';log.touch();os.chown(log,account.pw_uid,account.pw_gid)
    pg('initdb','-D',data,'-A','trust','--no-locale')
    try:
        start()
        pg('psql','-XAt','-v','ON_ERROR_STOP=1','-h',data_root,'-d','postgres','-c',f"LOAD '{probe_dir / 'probe.so'}'; CREATE EXTENSION mmdb; CREATE TABLE preserved(id int PRIMARY KEY); INSERT INTO preserved VALUES (17);")
    finally:
        pg('pg_ctl','-D',data,'-w','stop','-m','fast')
    def protected():
        return {'standalone':digest_tree(data_root), 'configuration':digest_tree(config),
                'cluster':digest_tree(cluster_root) if args.cluster else {}}
    before=protected()
    run(rpm+['-i','--replacepkgs','--nodeps',*packages])
    verify_install('reinstall')
    assert before==protected(),'повторная установка изменила данные'
    try:
        start()
        assert pg('psql','-XAt','-v','ON_ERROR_STOP=1','-h',data_root,'-d','postgres','-c','SELECT id FROM preserved')=='17'
    finally:
        pg('pg_ctl','-D',data,'-w','stop','-m','fast')
    before=protected()
    run(rpm+['-e','--nodeps',*reversed(names)])
    assert before==protected(),'удаление изменило данные'
    assert not prefix.exists(),'prefix не удалён'
    print(json.dumps(dict(package=names,version=versions[0],install=True,reinstall=True,erase=True,host_dependencies=True,rpmdb_isolated=True,diagnostic_fakeowner=args.diagnostic_fakeowner,postgres_data_files=len(before["standalone"]),cluster_files=len(before["cluster"]),preserved_value=17),ensure_ascii=False),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runtime',required=True);p.add_argument('--devel',required=True);p.add_argument('--work',required=True);p.add_argument('--diagnostic-fakeowner',action='store_true');p.add_argument('--cluster',action='store_true');p.add_argument('--port-base',type=int,default=37500)
    main(p.parse_args())
