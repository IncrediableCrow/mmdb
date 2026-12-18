#!/usr/bin/env python3
"""Три независимых runtime из установленного RPM, отдельный loopback fixture."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess as sp
import sys
import time
import uuid

REPO=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(REPO/'tests/integration'))
from reconcile import snapshot, ordered_records, reconcile


def main(args):
    if os.getuid()==0:
        raise SystemExit('Запустите выделенным непривилегированным пользователем')
    work=Path(args.work).resolve();work.mkdir(mode=0o700)
    prefix=Path(args.prefix).resolve(strict=True)
    ctl=prefix/'bin/mmdbctl';psql=prefix/'pg/bin/psql'
    cert=work/'cert'
    sp.run([sys.executable,'-B',REPO/'packaging/rpm/prepare-three-nodes.py',cert,'rpm-cluster-test','127.0.0.11','127.0.0.12','127.0.0.13'],check=True)
    env={k:v for k,v in os.environ.items() if not k.startswith('MMDB_') and not k.startswith('PG')}
    env.pop('LD_LIBRARY_PATH',None)
    env['MMDB_BOOTSTRAP_PASSWORD']=(cert/'bootstrap-password').read_text().strip()
    configs={}
    workers={}
    def ctlcall(i,action,*extra):
        return sp.check_output([ctl,'cluster',action,configs[i],*map(str,extra)],env=env,text=True,timeout=60)
    def admin(i,action,*extra):
        return json.loads(ctlcall(i,action,*extra))
    for i in (1,2,3):
        p=cert/f'node-{i}'/'config.json';config=json.loads(p.read_text())
        config.update(state_dir=str(work/f's{i}'),ipc_dir=str(work/f'i{i}'),postgres_prefix=str(prefix/'pg'))
        for m in config['members']:
            m['port']=args.port_base+m['id'];m['peer']=m['peer'].rsplit(':',1)[0]+':'+str(args.port_base)
        config['node'].update(ca=str(p.parent/'ca.pem'),certificate=str(p.parent/'node.pem'),key=str(p.parent/'node.key'))
        p.write_text(json.dumps(config));configs[i]=p
        ctlcall(i,'validate');ctlcall(i,'bootstrap')
    del env['MMDB_BOOTSTRAP_PASSWORD']
    def ready(members=(1,2,3)):
        deadline=time.monotonic()+70
        while time.monotonic()<deadline:
            try:
                states=[admin(i,'status') for i in members]
                if all(s['Quorum'] and any(m['Eligible'] and m['Member']['id']==i for m in s['Members']) for i,s in zip(members,states)):
                    return
            except (sp.SubprocessError,json.JSONDecodeError):pass
            time.sleep(.2)
        raise RuntimeError('не достигнута READY')
    def start():
        for i in (1,2,3):
            with (work/f'runtime-{i}.log').open('a') as log:
                workers[i]=sp.Popen([ctl,'cluster','run',configs[i]],env=env,stdout=log,stderr=log)
        ready()
    def stop():
        errors=[]
        for i,p in list(workers.items()):
            try:
                if p.poll() is None:ctlcall(i,'stop')
                if p.wait(timeout=45)!=0:errors.append(i)
            except BaseException:
                p.terminate();p.wait(timeout=45);errors.append(i)
            finally:workers.pop(i)
        if errors:raise RuntimeError(f'нештатный stop: {errors}')
    def sql(i,statement):
        return sp.check_output([psql,'-XAt','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',str(args.port_base+i),'-U','mmdb_user','-d','probe','-f','-'],input=statement,text=True,timeout=60,env=dict(env,PGPASSFILE=str(work/f's{i}/client.pgpass'),PGSSLMODE='require')).splitlines()
    def seed(statement):
        # Только первоначальное административное создание archive baseline.
        key=secrets.token_hex(16);intent=secrets.token_hex(32)
        sql(1,f"SELECT mmdb_client.register_transaction('{key}','{intent}');\n/*mmdb:key={key}*/ BEGIN;\n{statement};\nCOMMIT;\n")
        ready()
    def prepare(operation):
        cp=admin(1,'checkpoint-v3',1)['Manifest']['ID']
        for i in (2,3):admin(i,'checkpoint-v3',i,cp)
        for i in (1,2,3):admin(i,'retention-baseline',i,cp)
        admin(1,'retention-start',cp,operation,admin(1,'retention-status')['Epoch'])
    def compact(i):
        deadline=time.monotonic()+35
        while True:
            try:
                admin(i,'compact-state',i)
                return
            except sp.CalledProcessError:
                if time.monotonic()>=deadline:raise
                time.sleep(.2)
    def rows(i):
        # Полная physical сверка через существующую внутреннюю роль.
        # Ordinary client остаётся в подтверждённом SQL profile.
        lines=sp.check_output([psql,'-XAt','-v','ON_ERROR_STOP=1','-h',str(work/f'i{i}'/str(i)),'-p',str(args.port_base+i),'-U','mmdb_apply_worker','-d','probe','-c',"SELECT id,amount,coalesce(token::text,'') FROM accounts ORDER BY id;"],text=True,timeout=60,env=env).splitlines()
        return {int(k):(int(v),token or None) for k,v,token in (r.split('|') for r in lines)}
    try:
        start()
        seed('INSERT INTO accounts(id,shard,amount) VALUES(1001,1,20),(1002,1,10)')
        prepare('p13-base')
        deadline=time.monotonic()+40
        while not all(admin(i,'retention-status')['Local'].get('Published') for i in (1,2,3)):
            if time.monotonic()>deadline:raise RuntimeError('baseline не опубликован')
            time.sleep(.2)
        for i in (1,2,3):admin(i,'archive-stage',i)
        admin(1,'archive-retire',1);admin(1,'archive-anchor',1)
        seed('UPDATE accounts SET amount=21 WHERE id=1001')
        prepare('p13-incremental');admin(1,'archive-delta-stage',1)
        for i in (1,2,3):admin(i,'archive-delta-ack',i)
        assert admin(1,'archive-retire',1)['ActiveArchiveVersion']==2
        for i in (1,2,3):compact(i)
        stop()
        env.update(MMDB_ATOMIC_AUTO_TRIAL='1',MMDB_RELEASE_FRESHNESS_TRIAL='1',MMDB_P122D_EXECUTION='1',MMDB_P122E_COMMIT='1')
        start()
        old=admin(1,'status')['Global']['RequiredWatermark'];initial=rows(1)
        assert sql(1,"SELECT amount FROM accounts WHERE id=1001;\n")==[str(initial[1001][0])]
        attempts=[]
        for member,key,n in ((2,1001,1),(3,1002,3)):
            token=str(uuid.uuid4());update=f"UPDATE accounts SET amount=amount+1,token='{token}' WHERE id={key};\n"
            statement=update if n==1 else 'BEGIN;\n'+update*n+'COMMIT;\n'
            assert sql(member,statement)==(['UPDATE 1'] if n==1 else ['BEGIN','UPDATE 1','UPDATE 1','UPDATE 1','COMMIT'])
            attempts.append(dict(member=member,key=key,token=token,increments=n,sent=True,classification='ack'))
            ready()
        for i in (1,2,3):compact(i)
        read=lambda name:(work/'s2/2'/name).read_bytes()
        image=snapshot(read);record,archived=ordered_records(image,old,read)
        expected,result=reconcile(initial,attempts,record,archived)
        assert all(rows(i)==expected for i in (1,2,3))
        for outcome in result['committed_attempts'].values():
            decision=record[outcome['position']]
            events=[]
            for line in (work/f"runtime-{outcome['member']}.log").open():
                if line.startswith('{'):
                    event=json.loads(line)
                    if event.get('msg')=='split_floor_ack':events.append(event)
            assert any(e.get('transaction')==decision['ID'] and e.get('xid')==outcome['xid'] for e in events), 'нет original-XID ACK'
        print(json.dumps(dict(profile='A',release=[old,image['Transactions']['Floor']],reconciliation=result,rows=expected),ensure_ascii=False),flush=True)
        stop();start();assert all(rows(i)==expected for i in (1,2,3))
        assert admin(1,'status')['Global']['RequiredWatermark']==image['Transactions']['Floor']
        print('PASS restart of installed RPM fixture',flush=True)
    finally:stop()

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prefix',required=True);parser.add_argument('--work',required=True);parser.add_argument('--port-base',type=int,required=True)
    main(parser.parse_args())
