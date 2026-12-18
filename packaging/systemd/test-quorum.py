#!/usr/bin/env python3
"""Loss/return quorum на уже подготовленном отдельном ABI 5 fixture."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
import time
import uuid

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(REPO/'tests/integration'))
from reconcile import snapshot, ordered_records, reconcile

def main(args):
    if os.getuid()==0:raise SystemExit('Нужен непривилегированный владелец fixture')
    work=Path(args.work).resolve(strict=True)
    prefix=Path(args.prefix).resolve(strict=True)
    ctl=prefix/'bin/mmdbctl'
    psql=prefix/'pg/bin/psql'
    configs={i:work/f'cert/node-{i}/config.json' for i in (1,2,3)}
    env={k:v for k,v in os.environ.items() if not k.startswith(('MMDB_','PG'))}
    env.update(MMDB_ATOMIC_AUTO_TRIAL='1',MMDB_RELEASE_FRESHNESS_TRIAL='1',MMDB_P122D_EXECUTION='1',MMDB_P122E_COMMIT='1')
    processes={}
    attempts=[]
    def command(i,action,*extra):
        return sp.check_output([ctl,'cluster',action,configs[i],*map(str,extra)],env=env,text=True,timeout=60)
    def admin(i,action,*extra):return json.loads(command(i,action,*extra))
    def start(i):
        with (work/f'quorum-runtime-{i}.log').open('a') as log:
            processes[i]=sp.Popen([ctl,'cluster','service-run',configs[i]],env=env,stdout=log,stderr=log)
    def stop(i):
        p=processes.pop(i)
        p.send_signal(signal.SIGTERM)
        assert p.wait(timeout=45)==0
    def ready(members=(1,2,3)):
        end=time.monotonic()+70
        while time.monotonic()<end:
            try:
                if all((s:=admin(i,'status'))['Quorum'] and any(m['Eligible'] and m['Member']['id']==i for m in s['Members']) for i in members):
                    return
            except (sp.SubprocessError,json.JSONDecodeError):pass
            time.sleep(.2)
        raise RuntimeError('не достигнута READY')
    def sql(i,statement,worker=False):
        cfg=json.loads(configs[i].read_text())
        port=next(m['port'] for m in cfg['members'] if m['id']==i)
        return sp.check_output([psql,'-XAt','-v','ON_ERROR_STOP=1','-h',str(Path(cfg['ipc_dir'])/str(i)) if worker else '127.0.0.1',
                                '-p',str(port),'-U','mmdb_apply_worker' if worker else 'mmdb_user','-d','probe','-f','-'],
                               input=statement,text=True,timeout=60,env=dict(env,PGPASSFILE=str(Path(cfg['state_dir'])/'client.pgpass'),PGSSLMODE='require' if not worker else 'disable')).splitlines()
    def rows(i):
        return {int(k):(int(v),token or None) for k,v,token in (r.split('|') for r in sql(i,"SELECT id,amount,coalesce(token::text,'') FROM accounts ORDER BY id;\n",True))}
    def write(i):
        token=str(uuid.uuid4())
        assert sql(i,f"UPDATE accounts SET amount=amount+1,token='{token}' WHERE id=1001;\n")==['UPDATE 1']
        attempts.append(dict(member=i,key=1001,token=token,increments=1,sent=True,classification='ack'))
    began=time.monotonic()
    try:
        for i in (1,2,3):start(i)
        ready()
        initial=rows(1);assert all(rows(i)==initial for i in (1,2,3))
        old=admin(1,'status')['Global']['RequiredWatermark']
        write(1);ready()
        pid=processes[1].pid
        stop(2);stop(3)
        deadline=time.monotonic()+20
        while True:
            result=sp.run([ctl,'cluster','readiness',configs[1]],env=env,text=True,capture_output=True,timeout=5)
            state=json.loads(result.stdout)
            if result.returncode==2 and state['quorum'] is False:break
            if time.monotonic()>deadline:raise RuntimeError('не подтверждена потеря quorum')
            time.sleep(.2)
        assert processes[1].pid==pid and processes[1].poll() is None
        print(json.dumps(dict(control='quorum-loss',status='PASS',pid=pid,readiness=state,seconds=round(time.monotonic()-began,3))),flush=True)
        for i in (2,3):start(i)
        ready();assert processes[1].pid==pid and processes[1].poll() is None
        write(2);ready()
        deadline=time.monotonic()+35
        while True:
            try:
                admin(2,'compact-state',2);break
            except sp.CalledProcessError:
                if time.monotonic()>deadline:raise
                time.sleep(.2)
        data=Path(json.loads(configs[2].read_text())['state_dir'])/'2'
        read=lambda name:(data/name).read_bytes()
        image=snapshot(read);records,archived=ordered_records(image,old,read)
        expected,result=reconcile(initial,attempts,records,archived)
        assert all(rows(i)==expected for i in (1,2,3))
        for commit in result['committed_attempts'].values():
            decision=records[commit['position']]
            events=[json.loads(line) for line in (work/f"quorum-runtime-{commit['member']}.log").open() if line.startswith('{')]
            assert any(e.get('msg')=='split_floor_ack' and e.get('transaction')==decision['ID'] and e.get('xid')==commit['xid'] for e in events)
        print(json.dumps(dict(control='quorum-restored',status='PASS',pid=pid,release=[old,image['Transactions']['Floor']],reconciliation=result,seconds=round(time.monotonic()-began,3))),flush=True)
    finally:
        for i in list(processes):
            if processes[i].poll() is None:stop(i)

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--prefix',required=True);p.add_argument('--work',required=True)
    main(p.parse_args())
