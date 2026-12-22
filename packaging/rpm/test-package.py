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
import shutil
import tempfile
import time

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
    package_provides={entry for p in packages for entry in run(['rpm','-qp','--provides',p]).splitlines()}
    for p in packages:
        run(['rpm','-K','--nosignature',p])
        for dependency in run(['rpm','-qpR',p]).splitlines():
            if dependency.startswith('rpmlib(') or dependency in package_provides:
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
    def verify_install(phase, selected=None):
        for n in (selected or names):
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
    started=time.monotonic()
    run(rpm+['-i','--nodeps','--noscripts',*packages])
    verify_install('install')
    print(json.dumps(dict(control='S02-payload',seconds=round(time.monotonic()-started,3),status='PASS')),flush=True)
    # Изолированный rpmdb не содержит /bin/sh/systemd; проверяем payload и
    # sysusers в том же root без изменения учётных записей build host.
    unit=root/'usr/lib/systemd/system/mmdb.service'
    assert unit.is_file() and 'KillMode=mixed' in unit.read_text()
    assert (root/'etc/mmdb/runtime.conf').is_file()
    users=sp.run(['systemd-sysusers','--root='+str(root)],text=True,capture_output=True)
    (work/'sysusers-root.log').write_text(users.stdout+users.stderr)
    sysusers_fs='rpm-root'
    if users.returncode:
        # Известная граница fakeowner: systemd-sysusers не может опубликовать
        # временный passwd/group. Проверка повторяется только с теми же
        # установленными bytes в отдельном маленьком tmpfs root.
        if not args.diagnostic_fakeowner or 'Failed to flush' not in users.stderr or run(['findmnt','-n','-o','FSTYPE','--target',root])!='fakeowner':
            raise RuntimeError(users.stderr)
        with tempfile.TemporaryDirectory(prefix='mmdb-sysusers-',dir='/dev/shm') as temp:
            account_root=Path(temp)
            (account_root/'usr/lib/sysusers.d').mkdir(parents=True)
            (account_root/'etc').mkdir()
            shutil.copyfile(root/'usr/lib/sysusers.d/mmdb.conf',account_root/'usr/lib/sysusers.d/mmdb.conf')
            run(['systemd-sysusers','--root='+str(account_root)])
            before=(account_root/'etc/passwd').read_bytes(),(account_root/'etc/group').read_bytes()
            assert b'mmdb-preview:' in before[0]
            run(['systemd-sysusers','--root='+str(account_root)])
            assert before==((account_root/'etc/passwd').read_bytes(),(account_root/'etc/group').read_bytes())
            (work/'sysusers-tmpfs.log').write_text('PASS: создание и повтор с неизменной identity\n')
        sysusers_fs='isolated-tmpfs'
    else:
        assert 'mmdb-preview:' in (root/'etc/passwd').read_text()
    service_config=root/'etc/mmdb/runtime.conf'
    service_config_before=service_config.read_bytes()
    service_config_stat=service_config.stat()
    prefix_list = list((root/'opt/mmdb-p13').iterdir())
    assert len(prefix_list)==1
    prefix=prefix_list[0]
    init_config=root/'etc/mmdb/mmdb.conf'
    init_before=None
    if init_config.exists():
        assert any(line.startswith('mmdb = ') for line in package_provides)
        assert os.access(root/'usr/bin/mmdbctl',os.X_OK)
        assert (prefix/'libexec/initialize.py').is_file()
        defaults=json.loads(init_config.read_text())
        assert defaults['state_root']=='/var/lib/mmdb' and defaults['runtime_root']=='/run/mmdb'
        assert defaults['peer_port']==57431 and defaults['postgres_port']==56431
        init_before=init_config.read_bytes()
        init_stat=init_config.stat()
    elif any(release in versions[0] for release in ('0.4.p13','0.5.p13','0.6.p13','0.7.p13')):
        raise RuntimeError('отсутствует initialization payload')
    if (prefix/'libexec/membership.py').is_file():
        # Root CLI импортирует membership, но не должен создавать unmanaged
        # bytecode в versioned installation prefix.
        refusal=sp.run([str(prefix/'bin/mmdbctl'),'add','127.0.0.14','--config',str(init_config),'--json'],capture_output=True,text=True,timeout=20)
        assert refusal.returncode!=0 and 'три voters' in refusal.stdout,refusal.stdout+refusal.stderr
        assert not list((prefix/'libexec').rglob('__pycache__')), 'Python bytecode изменил installation prefix'
        print('Management CLI immutable prefix PASS',flush=True)
    started=time.monotonic()
    run([REPO/'packaging/systemd/verify-unit.sh',prefix,work/'unit-verify-root'])
    print(json.dumps(dict(control='S01-installed-unit',seconds=round(time.monotonic()-started,3),status='PASS')),flush=True)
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
        sp.run(['runuser','-u',account.pw_name,'--',sys.executable,'-B',REPO/'packaging/rpm/test-cluster.py','--prefix',prefix,'--work',cluster_root/'lab','--port-base',str(args.port_base),*(['--lifecycle'] if args.lifecycle else [])],check=True)
    initialization_root=root/'var/lib/mmdb-init-test'
    if args.initialization:
        initialization_root.parent.mkdir(parents=True,exist_ok=True)
        controls=['--direct'] if args.direct_init else []
        if args.native_init:controls.extend(['--native','--existing-certs','--no-ssh-path'])
        if args.init_fqdn_suffix:controls.extend(['--fqdn-suffix',args.init_fqdn_suffix])
        if args.init_replacement:controls.append('--replacement')
        if args.init_replacement_unavailable:controls.append('--replacement-unavailable')
        if args.init_replacement_interrupt:controls.append('--replacement-interrupt')
        if args.init_interrupt:controls.append('--interrupt')
        if args.init_recovery:controls.append('--recovery')
        if args.init_retention:controls.append('--retention')
        if args.init_ordinary_commits:controls.extend(['--ordinary-commits',str(args.init_ordinary_commits)])
        if args.init_prestop:controls.append('--prestop')
        if args.init_prestop_recovery:controls.append('--prestop-recovery')
        previous = None
        if args.init_previous_runtime:
            older = Path(args.init_previous_runtime).resolve(strict=True)
            run(['rpm','-K','--nosignature',older])
            previous = run(['rpm','-qp','--qf','%{NAME}-%{VERSION}-%{RELEASE}.%{ARCH}',older])
            old_version = run(['rpm','-qp','--qf','%{VERSION}-%{RELEASE}',older])
            assert previous.startswith('mmdb-runtime-p13-') and old_version != prefix.name
            run(rpm+['-i','--nodeps','--noscripts','--oldpackage',older])
            verify_install('side-by-side', [previous])
            old_prefix=prefix.parent/old_version
            assert old_prefix.is_dir() and prefix.is_dir()
            controls.extend(['--upgrade-prefix',str(old_prefix),'--upgrade-manager-prefix',str(prefix),'--upgrade-extended','--upgrade-rollback'])
            print('S28/U03 side-by-side installed actual RPMs',previous,versions[0],flush=True)
        sp.run([sys.executable,'-B',REPO/'packaging/bootstrap/test-initialization.py',
                '--prefix',prefix,'--work',initialization_root,'--port',str(args.port_base+100),
                '--initiator',str(args.init_initiator),*controls],check=True)
        if previous:
            data_before=digest_tree(initialization_root)
            run(rpm+['-e','--nodeps','--noscripts',previous])
            assert data_before==digest_tree(initialization_root) and not old_prefix.exists() and prefix.exists()
            verify_install('inactive-erased')
            print('U36 inactive previous RPM removed; current RPM and state preserved PASS',flush=True)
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
                'cluster':digest_tree(cluster_root) if args.cluster else {},
                'initialization':digest_tree(initialization_root) if args.initialization else {}}
    before=protected()
    (work/'reinstall-before.json').write_text(json.dumps(before,sort_keys=True))
    operator_config=service_config_before+b'\n# operator fixture\n'
    service_config.write_bytes(operator_config)
    if init_before is not None:
        init_operator=json.dumps(dict(json.loads(init_before),advertised_address='192.0.2.1')).encode()
        init_config.write_bytes(init_operator)
    started=time.monotonic()
    run(rpm+['-i','--replacepkgs','--nodeps','--noscripts',*packages])
    assert service_config.read_bytes()==operator_config, 'переустановка изменила config(noreplace)'
    if init_before is not None:
        assert init_config.read_bytes()==init_operator,'переустановка изменила defaults(noreplace)'
        init_config.write_bytes(init_before)
        os.utime(init_config,ns=(init_stat.st_atime_ns,init_stat.st_mtime_ns))
    service_config.write_bytes(service_config_before)
    # Возвращаем ровно исходный fixture timestamp после проверки noreplace.
    os.utime(service_config,ns=(service_config_stat.st_atime_ns,service_config_stat.st_mtime_ns))
    verify_install('reinstall')
    assert before==protected(),'повторная установка изменила данные'
    assert service_config.read_bytes()==service_config_before
    print(json.dumps(dict(control='S27-payload',seconds=round(time.monotonic()-started,3),status='PASS')),flush=True)
    try:
        start()
        assert pg('psql','-XAt','-v','ON_ERROR_STOP=1','-h',data_root,'-d','postgres','-c','SELECT id FROM preserved')=='17'
    finally:
        pg('pg_ctl','-D',data,'-w','stop','-m','fast')
    before=protected()
    (work/'erase-before.json').write_text(json.dumps(before,sort_keys=True))
    started=time.monotonic()
    run(rpm+['-e','--nodeps','--noscripts',*reversed(names)])
    assert before==protected(),'удаление изменило данные'
    assert not prefix.exists(),'prefix не удалён'
    print(json.dumps(dict(control='S29-payload',seconds=round(time.monotonic()-started,3),status='PASS')),flush=True)
    print(json.dumps(dict(package=names,version=versions[0],install=True,reinstall=True,erase=True,host_dependencies=True,rpmdb_isolated=True,scriptlets_executed=False,sysusers_isolated=True,sysusers_fs=sysusers_fs,diagnostic_fakeowner=args.diagnostic_fakeowner,postgres_data_files=len(before["standalone"]),cluster_files=len(before["cluster"]),initialization_files=len(before["initialization"]),preserved_value=17),ensure_ascii=False),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runtime',required=True);p.add_argument('--devel',required=True);p.add_argument('--work',required=True);p.add_argument('--diagnostic-fakeowner',action='store_true');p.add_argument('--cluster',action='store_true');p.add_argument('--lifecycle',action='store_true');p.add_argument('--port-base',type=int,default=37500)
    p.add_argument('--initialization',action='store_true')
    p.add_argument('--direct-init',action='store_true')
    p.add_argument('--native-init',action='store_true')
    p.add_argument('--init-fqdn-suffix')
    p.add_argument('--init-initiator',type=int,choices=(1,2,3),default=3)
    p.add_argument('--init-replacement',action='store_true')
    p.add_argument('--init-replacement-unavailable',action='store_true')
    p.add_argument('--init-replacement-interrupt',action='store_true')
    p.add_argument('--init-interrupt',action='store_true')
    p.add_argument('--init-recovery',action='store_true')
    p.add_argument('--init-retention',action='store_true')
    p.add_argument('--init-prestop',action='store_true')
    p.add_argument('--init-ordinary-commits',type=int,default=0)
    p.add_argument('--init-previous-runtime',help='Реальный предыдущий runtime RPM для двустороннего offline перехода в том же кластере')
    p.add_argument('--init-prestop-recovery',action='store_true')
    started=time.monotonic()
    try:
        main(p.parse_args())
    finally:
        print(json.dumps(dict(package_total_seconds=round(time.monotonic()-started,3))),flush=True)
