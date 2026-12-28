#!/usr/bin/env python3
"""Локальные native controls для выделенного кластера. SSH не используется."""
import argparse
import hashlib
import json
import os
import platform
import shutil
import pwd
import struct
import sys
from pathlib import Path
import subprocess
import time
import uuid


def run(argv, *, check=True, timeout=180, body=None):
    p = subprocess.run(argv, input=body, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f"{argv[0]}: exit {p.returncode}")
    return p


def cli(*args, check=True):
    p = run(["mmdbctl", *args, "--json"], check=check)
    return dict(exit_code=p.returncode, result=json.loads(p.stdout))


def preflight(require_no_ssh=False):
    osrelease = {k:v.strip('\"') for k,v in (line.split('=',1) for line in Path('/etc/os-release').read_text().splitlines() if '=' in line)}
    pid1 = Path('/proc/1/comm').read_text().strip()
    manager = run(['systemctl','is-system-running'],check=False)
    ssh = run(['rpm','-q','openssh','openssh-clients','openssh-server'],check=False)
    data = dict(os=osrelease.get('ID'), version=osrelease.get('VERSION_ID'), architecture=platform.machine(),
                pid1=pid1, systemd=manager.stdout.strip(), cgroup=Path('/sys/fs/cgroup/cgroup.controllers').exists(),
                ssh_packages=ssh.stdout.splitlines())
    data['pki_present'] = all((Path('/etc/mmdb/pki')/f).is_file() for f in ('ca.crt','node.crt','node.key'))
    data['storage_free_bytes'] = shutil.disk_usage('/var/lib' if Path('/var/lib').exists() else '/').free
    data['ssh_executables'] = [name for name in ('ssh','sshd','scp','sftp') if shutil.which(name)]
    data['applicable'] = data['os']=='ol' and (data['version'] or '').startswith('10') and pid1=='systemd' and data['cgroup'] and manager.returncode==0 and (not require_no_ssh or not data['ssh_executables']) and data['pki_present'] and data['architecture'] in ('x86_64','aarch64')
    data['ssh_independence'] = ('BLOCKED' if data['ssh_executables'] else 'PASS') if require_no_ssh else 'NOT_APPLICABLE'
    return data


def collect():
    packages = run(['rpm','-q','mmdb-runtime-p13'],check=False)
    return dict(environment=preflight(), packages=packages.stdout.splitlines(),
                rpm_verify=run(['rpm','-V','mmdb-runtime-p13'],check=False).returncode,
                status=cli('status',check=False), health=cli('health',check=False),
                nodes=cli('nodes',check=False), recovery=cli('recovery','status',check=False),
                service=run(['systemctl','show','mmdb.service','--property=ActiveState,SubState,MainPID'],check=False).stdout.splitlines())


def wait_ready(timeout):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        status=cli('status',check=False)
        if status['exit_code']==0 and status['result'].get('state')=='READY':
            return status
        time.sleep(1)
    raise RuntimeError('READY не подтверждена к local observation deadline')


def workload(args, result):
    # Стандартные настройки libpq из окружения/PGSERVICE/PGPASSFILE.
    # Не записываем DSN, пароли и stderr целиком.
    attempts=result.setdefault("attempts",[])
    for key in range(args.first_key,args.first_key+args.count):
        token=str(uuid.uuid4()); started=time.monotonic()
        stmt=f"BEGIN;\nINSERT INTO accounts(id,shard,amount,token) VALUES({key},1,{args.member},'{token}');\nCOMMIT;\n"
        try:
            p=run(['psql','-XAt','--no-password','-v','ON_ERROR_STOP=1','-v','VERBOSITY=verbose','-f','-'],check=False,timeout=60,body=stmt)
            import re
            codes=re.findall(r'ERROR:\s+([0-9A-Z]{5}):',p.stderr)
            classification='ack' if p.returncode==0 and p.stdout.strip().endswith('COMMIT') else 'unknown' if '40003' in codes else 'refused' if codes else 'transport_unknown'
        except subprocess.TimeoutExpired:
            codes=[];classification='transport_unknown'
        attempts.append(dict(key=key,member=args.member,token=token,seconds=time.monotonic()-started,
                             classification=classification,sqlstate=codes))


def authority(args):
    # Снимок публикуется штатным диагностическим compact-state; последующая
    # сверка читает только verified snapshot и archive выделенного fixture.
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tests/integration"))
    import reconcile
    config=Path(args.config)
    outer=json.loads(config.read_text())
    legacy=Path(outer["legacy_config"])
    runtime=legacy if legacy.exists() else Path(outer["state_root"])/"initialization/config.json"
    cfg=json.loads(runtime.read_text()); member=cfg["node"]["member"]
    state=Path(cfg["state_dir"])/str(member)
    owner=pwd.getpwuid(state.stat().st_uid).pw_name
    run(["runuser","-u",owner,"--","mmdbctl","cluster","compact-state",str(runtime),str(member)])
    image=reconcile.snapshot(lambda f:(state/f).read_bytes()); tx=image["Transactions"]
    records,_=reconcile.ordered_records(image,args.baseline,lambda f:(state/f).read_bytes())
    keys=("ID","Decision","DecisionIndex","FullTransactionID","Fingerprint","Grant","SplitFloor","Sequence","Released")
    physical=run(["psql","-XAt","--no-password","-v","ON_ERROR_STOP=1","-c","SELECT id,amount,token FROM accounts ORDER BY id"]).stdout.splitlines()
    return dict(member=member,cluster=cfg["cluster_id"],baseline=args.baseline,release=tx["Floor"],
                decisions=[{k:r[k] for k in keys} for _,r in sorted(records.items())],rows=physical,
                open_allocations=sum(slot["Number"]!=0 and slot["Closed"]==0 for slots in tx.get("ExecutionPermissions",{}).values() for slot in slots),
                lease=tx["Maintenance"],pins=len(tx["Pins"] or {}))


def compare(args):
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tests/integration"))
    import reconcile
    reports=[json.loads(path.read_text()) for path in args.authority_reports]
    first=reports[0]
    assert len(reports)==3 and len({r["member"] for r in reports})==3
    assert all(r["cluster"]==first["cluster"] and r["baseline"]==first["baseline"] and r["release"]==first["release"] and r["decisions"]==first["decisions"] and r["rows"]==first["rows"] and not r["open_allocations"] and not r["lease"] and not r["pins"] for r in reports)
    attempts=[a for f in args.attempt_reports for a in json.loads(f.read_text())["attempts"]]
    assert len({a["token"] for a in attempts})==len(attempts)
    remaining={a["token"]:a for a in attempts}; expected={}; outcomes=[]; aborts=0
    for row in first["decisions"]:
        if row["Decision"]=="ABORT":aborts+=1;continue
        assert row["Decision"]=="COMMIT" and row["Released"]
        owner=row["Grant"]["Origin"]; binding=row["SplitFloor"]; generation=owner["Generation"].encode()
        head=b"MWS\x01"+row["ID"].encode()+struct.pack(">5Q",binding["CaptureGrant"],owner["Member"],owner["Epoch"],row["FullTransactionID"],binding["ExecutionFloor"])+bytes([len(generation)])+generation+struct.pack(">H",1)
        candidates=[]
        for a in remaining.values():
            if a["member"]==owner["Member"] and hashlib.sha256(head+b"\x01"+reconcile.SCHEMA+b"\x01"+reconcile.row_bytes(a["key"],a["member"],a["token"])).digest()==bytes(row["Fingerprint"]):candidates.append(a)
        assert len(candidates)==1
        a=candidates[0];assert a["classification"] in ("ack","unknown","transport_unknown") and a["key"] not in expected
        expected[a["key"]]=f'{a["key"]}|{a["member"]}|{a["token"]}';remaining.pop(a["token"]);outcomes.append(row["ID"])
    assert not any(a["classification"]=="ack" for a in remaining.values())
    assert first["rows"]==[v for _,v in sorted(expected.items())]
    return dict(agreed_commits=len(outcomes),client_acks=sum(a["classification"]=="ack" for a in attempts),unknown=sum(a["classification"]=="unknown" for a in attempts),ordered_aborts=aborts,unknown_without_commit=sum(a["classification"] in ("unknown","transport_unknown") for a in remaining.values()),transport_unknown=sum(a["classification"]=="transport_unknown" for a in attempts),release=first["release"],all_voter_reconciliation=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--require-no-ssh',action='store_true',help='отдельный контроль отсутствия SSH')
    parser.add_argument('action',choices=['preflight','collect','init','health','workload','planned-restart','recovery-check','rows','authority','compare'])
    parser.add_argument('--report',type=Path,required=True)
    parser.add_argument('--nodes',nargs=3)
    parser.add_argument('--isolated-fixture',action='store_true')
    parser.add_argument('--first-key',type=int,default=1000000)
    parser.add_argument('--count',type=int,default=100)
    parser.add_argument('--member',type=int,choices=[1,2,3],default=1)
    parser.add_argument('--timeout',type=int,default=180)
    parser.add_argument('--config',default='/etc/mmdb/mmdb.conf')
    parser.add_argument('--baseline',type=int,default=2)
    parser.add_argument('--authority-reports',type=Path,nargs=3)
    parser.add_argument('--attempt-reports',type=Path,nargs='+')
    args=parser.parse_args()
    if args.action in ('init','workload','planned-restart','rows','authority') and not args.isolated_fixture:
        parser.error('изменяющая операция требует явного --isolated-fixture')
    if args.report.exists():parser.error('отчёт уже существует; используйте новый путь')
    result=dict(action=args.action,time_utc=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()))
    try:
        if args.action=='preflight':result.update(preflight(args.require_no_ssh))
        elif args.action=='collect':result.update(collect())
        elif args.action=='init':
            if not args.nodes:parser.error('init требует --nodes')
            result['initialization']=cli('init',*args.nodes,'--profile','multimaster');result['ready']=wait_ready(args.timeout)
        elif args.action=='health':result['ready']=wait_ready(args.timeout)
        elif args.action=='workload':workload(args,result)
        elif args.action=='planned-restart':
            prepared=cli('prepare-stop');assert prepared['result']['allowed']; operation=prepared['result']['operation_id'];result['prepared']=prepared
            executed=cli('execute-stop','--operation-id',operation);assert executed['result']['allowed'];result['executed']=executed
            run(['systemctl','restart','mmdb.service']);result['ready']=wait_ready(args.timeout)
            deadline=time.monotonic()+args.timeout
            while True:
                result['stop_status']=cli('stop-status','--operation-id',operation)
                if result['stop_status']['result'].get('state')=='INACTIVE':break
                if time.monotonic()>=deadline:raise RuntimeError('stop lease остался активным')
                time.sleep(1)
        elif args.action=='recovery-check':result['recovery']=cli('recovery','check',check=False)
        elif args.action=='authority':result.update(authority(args))
        elif args.action=='compare':
            if not args.authority_reports or not args.attempt_reports:parser.error('compare требует authority и attempt reports')
            result.update(compare(args))
        elif args.action=='rows':
            data=run(['psql','-XAt','--no-password','-v','ON_ERROR_STOP=1','-c','SELECT id,amount,token FROM accounts ORDER BY id']).stdout
            result['row_count']=len(data.splitlines());result['rows_sha256']=hashlib.sha256(data.encode()).hexdigest()
            result['rows']=data.splitlines()
        result['status']='COLLECTED' if args.action in ('collect','workload','rows','recovery-check','authority') else 'PASS' if args.action!='preflight' or result['applicable'] else 'BLOCKED'
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError, AssertionError) as err:
        result.update(status='FAIL',error=str(err))
    with args.report.open('x') as out:json.dump(result,out,indent=2,ensure_ascii=False);out.write('\n')
    print(result['status'],args.report)
    return 0 if result['status'] in ('PASS','COLLECTED') else 1

if __name__=='__main__':raise SystemExit(main())
