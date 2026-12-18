#!/usr/bin/env python3
"""Три независимых runtime из установленного RPM, отдельный loopback fixture."""
import argparse
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import shutil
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
    results=[]
    def record(control, started, **evidence):
        row=dict(control=control,status='PASS',seconds=round(time.monotonic()-started,3),evidence=evidence)
        results.append(row)
        print(json.dumps(row,ensure_ascii=False),flush=True)
    def managed_env():
        return dict(env,MMDB_SERVICE_MANAGED='1') if args.lifecycle else env
    def health(i, check='health'):
        p=sp.run([ctl,'cluster',check,configs[i]],env=env,text=True,capture_output=True,timeout=5)
        return p.returncode,json.loads(p.stdout)
    def wait_health(i,postgres=False):
        deadline=time.monotonic()+70
        while time.monotonic()<deadline:
            code,state=health(i)
            if code==0 and state['runtime_initialized'] and (not postgres or any(m['postgresql_observed_online'] for m in state['members'])):return state
            time.sleep(.2)
        raise RuntimeError('health IPC не запущен')
    def start_one(i):
        with (work/f'runtime-{i}.log').open('a') as log:
            workers[i]=sp.Popen([ctl,'cluster','service-run' if args.lifecycle else 'run',configs[i]],env=managed_env(),stdout=log,stderr=log)
    def assert_pg_stopped(i):
        p=sp.run([prefix/'pg/bin/pg_ctl','-D',work/f's{i}'/str(i)/'data','status'],capture_output=True,timeout=5)
        assert p.returncode==3,p.stderr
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
        if args.lifecycle and i==1:
            for label,path in (('S03',work/'missing.json'),('S04',work/'invalid.json')):
                if label=='S04':path.write_text('{invalid')
                began=time.monotonic()
                result=sp.run([ctl,'cluster','run',path],env=managed_env(),capture_output=True,timeout=10)
                assert result.returncode==78,result.stderr
                record(label,began,exit=result.returncode)
            began=time.monotonic()
            virgin=work/'uninitialized';virgin.mkdir(mode=0o700)
            virgin_config=work/'uninitialized.json'
            virgin_config.write_text(json.dumps(dict(config,state_dir=str(virgin))))
            result=sp.run([ctl,'cluster','service-run',virgin_config],env=env,capture_output=True,timeout=10)
            assert result.returncode==78 and not (virgin/'installation.json').exists()
            assert not (virgin/'1'/'data').exists()
            record('startup-uninitialized',began,exit=result.returncode)
        ctlcall(i,'validate');ctlcall(i,'bootstrap')
        if args.lifecycle and i==1:
            began=time.monotonic()
            bad=work/'bad-abi';(bad/'bin').mkdir(parents=True)
            shutil.copy2(ctl,bad/'bin/mmdbctl')
            (bad/'postgres-build.json').write_text('{"patch":{"hook_abi":99}}')
            bad_config=work/'bad-abi.json'
            bad_config.write_text(json.dumps(dict(config,postgres_prefix=str(bad/'pg'))))
            rejected=sp.run([bad/'bin/mmdbctl','cluster','run',bad_config],env=managed_env(),capture_output=True,timeout=10)
            assert rejected.returncode==78,rejected.stderr
            record('S05',began,exit=rejected.returncode,error=rejected.stderr.decode().strip())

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
    def start(sequential=False):
        began=time.monotonic()
        if sequential:
            start_one(1)
            local=wait_health(1,postgres=True)
            code,state=health(1,'readiness')
            assert code==2 and not state['authoritative'] and workers[1].poll() is None,state
            record('S09',began,health=local,readiness=state)
            record('S11',began,local=local,authoritative=state)
            # Первый voter остаётся живым в течение наблюдаемого окна без quorum.
            until=time.monotonic()+8
            while time.monotonic()<until:
                assert workers[1].poll() is None
                assert health(1)[0]==0
                time.sleep(.2)
            duplicate=sp.run([ctl,'cluster','run',configs[1]],env=managed_env(),capture_output=True,timeout=10)
            assert duplicate.returncode!=0 and workers[1].poll() is None
            record('S15',began,exit=duplicate.returncode)
            for i in (2,3):start_one(i)
            ready()
            assert workers[1].poll() is None
            record('S08/S10',began,pid=workers[1].pid)
        else:
            for i in (1,2,3):start_one(i)
            ready()
            if args.lifecycle:record('S06/S07',began)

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
        result=sql(1,f"SELECT mmdb_client.register_transaction('{key}','{intent}');\n/*mmdb:key={key}*/ BEGIN;\n{statement};\nCOMMIT;\n")
        ready()
        assert len(result[0])==64,result
        return key,result[0]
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
        start(sequential=args.lifecycle)
        historical_key,historical_id=seed('INSERT INTO accounts(id,shard,amount) VALUES(1001,1,20),(1002,1,10)')
        prepare('p13-base')
        if args.lifecycle:
            began=time.monotonic()
            retention_before=admin(1,'retention-status')
            # Согласованный retention начат, archive-stage ещё не выполнялся.
            workers[3].send_signal(signal.SIGTERM)
            assert workers.pop(3).wait(timeout=45)==0
            assert_pg_stopped(3)
            start_one(3);ready()
            record('S21-direct',began,retention_before=retention_before)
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
        if args.lifecycle:
            began=time.monotonic()
            workers[3].send_signal(signal.SIGTERM)
            assert workers.pop(3).wait(timeout=45)==0
            assert_pg_stopped(3)
            ready((1,2))
            record('S12/S16',began)
            # Устаревший socket создан только в выделенном fixture.
            ipc=work/'i3'/'admin.sock'
            sock=socket.socket(socket.AF_UNIX)
            if ipc.exists():ipc.unlink()
            sock.bind(str(ipc));sock.close()
            start_one(3);ready()
            record('S13/S23',began)
            began=time.monotonic()
            workers[3].send_signal(signal.SIGTERM)
            assert workers.pop(3).wait(timeout=45)==0
            assert_pg_stopped(3)
            shutil.rmtree(work/'i3')
            start_one(3);ready()
            record('S23-runtime-directory',began)
            began=time.monotonic()
            admin(3,'postgres-stop',3);assert_pg_stopped(3)
            admin(3,'postgres-start',3);ready()
            record('S17-managed-command',began)
            began=time.monotonic()
            pgpid=int((work/'s3'/'3'/'data'/'postmaster.pid').read_text().splitlines()[0])
            admin(3,'gcs-restart',3);ready()
            assert int((work/'s3'/'3'/'data'/'postmaster.pid').read_text().splitlines()[0])==pgpid
            record('gcs-only-restart',began,postmaster=pgpid)
            began=time.monotonic()
            pid=int((work/'s3'/'3'/'data'/'postmaster.pid').read_text().splitlines()[0])
            os.kill(pid,signal.SIGQUIT)
            assert workers.pop(3).wait(timeout=45)!=0
            start_one(3);ready()
            record('S17/S18-direct',began)
            # Новая authority должна быть подтверждена отдельно от запуска процесса.
            deadline=time.monotonic()+35
            while time.monotonic()<deadline:
                code,state=health(3,'readiness')
                if code==0:break
                time.sleep(.2)
            else:raise RuntimeError('не достигнута authoritative readiness: '+str(state))
            record('S11-ready',began,state=state)
            # Открытый пользовательский UPDATE без COMMIT, затем SIGTERM runtime.
            began=time.monotonic()
            before=rows(1)
            sqlenv=dict(env,PGPASSFILE=str(work/'s3/client.pgpass'),PGSSLMODE='require')
            args_sql=[psql,'-XAt','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',str(args.port_base+3),'-U','mmdb_user','-d','probe','-f','-']
            transcript=work/'s19-client.log'
            with transcript.open('w') as stream:
                client=sp.Popen(args_sql,stdin=sp.PIPE,stdout=stream,stderr=stream,text=True,env=sqlenv)
                try:
                    client.stdin.write("BEGIN; UPDATE accounts SET amount=amount+9 WHERE id=1002;\n\\echo open_transaction\n")
                    client.stdin.flush()
                    deadline=time.monotonic()+20
                    while 'open_transaction' not in transcript.read_text():
                        assert client.poll() is None
                        if time.monotonic()>deadline:raise RuntimeError('нет открытой транзакции')
                        time.sleep(.1)
                    workers[3].send_signal(signal.SIGTERM)
                    assert workers.pop(3).wait(timeout=45)==0
                    assert_pg_stopped(3)
                    client.stdin.close()
                    client.wait(timeout=15)
                finally:
                    if client.poll() is None:client.kill();client.wait(timeout=5)
            start_one(3);ready()
            assert all(rows(i)==before for i in (1,2,3))
            record('S19',began)
            # Direct supervisor crash: cgroup manager недоступен. Проверяем
            # штатное присоединение прежнего postmaster без имитации KillMode.
            began=time.monotonic()
            data=work/'s3/3/data'
            old_pid=int((data/'postmaster.pid').read_text().splitlines()[0])
            workers[3].kill();assert workers.pop(3).wait(timeout=15)!=0
            try:
                start_one(3);ready()
                assert int((data/'postmaster.pid').read_text().splitlines()[0])==old_pid
                record('S16-crash-direct',began,reattached_postmaster=old_pid)
            except BaseException:
                # Только данный development fixture. Не оставляем orphan PG
                # после неуспешной попытки reattach без systemd cgroup.
                sp.run([prefix/'pg/bin/pg_ctl','-D',data,'-w','stop','-m','fast'],timeout=25)
                raise
            # Existing fixture hook фиксирует applied Decide до original COMMIT.
            began=time.monotonic()
            phase='p122e-after-decide'
            pgdata=work/'s3/3/data'
            hold=pgdata/(phase+'.hold');reached=pgdata/(phase+'.reached')
            hold.touch(exist_ok=False)
            token=str(uuid.uuid4())
            statement=f"BEGIN; UPDATE accounts SET amount=amount+1,token='{token}' WHERE id=1002; COMMIT;\n"
            client=sp.Popen(args_sql,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE,text=True,env=dict(sqlenv,PGAPPNAME=phase))
            try:
                client.stdin.write(statement);client.stdin.flush()
                deadline=time.monotonic()+20
                while not reached.exists():
                    assert client.poll() is None
                    if time.monotonic()>deadline:raise RuntimeError('нет точной post-Decide границы')
                    time.sleep(.05)
                pid=int((pgdata/'postmaster.pid').read_text().splitlines()[0])
                os.kill(pid,signal.SIGQUIT)
                assert workers.pop(3).wait(timeout=45)!=0
                client.stdin.close();client.stdin=None
                out,err=client.communicate(timeout=15)
                assert 'COMMIT' not in out.splitlines() and client.returncode!=0,(out,err)
                (work/'s20-client.log').write_text(out+'\n'+err)
                attempts.append(dict(member=3,key=1002,token=token,increments=1,sent=True,classification='unknown'))
            finally:
                hold.unlink(missing_ok=True)
                if client.poll() is None:client.kill();client.wait(timeout=5)
            ready((1,2));start_one(3);ready()
            record('S20-direct',began,client='UNKNOWN',postmaster=pid)
            token=str(uuid.uuid4())
            statement=f"UPDATE accounts SET amount=amount+1,token='{token}' WHERE id=1002;\n"
            assert sql(3,statement)==['UPDATE 1']
            attempts.append(dict(member=3,key=1002,token=token,increments=1,sent=True,classification='ack'))
            ready()
            record('S30',began)
        for i in (1,2,3):compact(i)
        read=lambda name:(work/'s2/2'/name).read_bytes()
        image=snapshot(read);records,archived=ordered_records(image,old,read)
        expected,result=reconcile(initial,attempts,records,archived)
        assert all(rows(i)==expected for i in (1,2,3))
        for attempt in attempts:
            if attempt['classification']=='unknown':
                assert attempt['token'] in result['committed_attempts'], 'agreed Decide потерян'
        for token,outcome in result['committed_attempts'].items():
            is_unknown=next(a for a in attempts if a['token']==token)['classification']=='unknown'
            decision=records[outcome['position']]
            events=[]
            for line in (work/f"runtime-{outcome['member']}.log").open():
                if line.startswith('{'):
                    event=json.loads(line)
                    if event.get('msg')=='split_floor_ack':events.append(event)
            assert any(e.get('transaction')==decision['ID'] and e.get('xid')==outcome['xid'] for e in events)!=is_unknown, 'несовместимое original-XID ACK evidence'
        print(json.dumps(dict(profile='A',release=[old,image['Transactions']['Floor']],reconciliation=result,rows=expected),ensure_ascii=False),flush=True)
        if args.lifecycle:
            began=time.monotonic()
            workers[3].send_signal(signal.SIGTERM)
            assert workers.pop(3).wait(timeout=45)==0
            assert_pg_stopped(3)
            data=work/'s3/3/data';saved=data.with_name('data-preserved')
            installation=(work/'s3/installation.json').read_bytes()
            data.rename(saved)
            try:
                failed=sp.run([ctl,'cluster','service-run',configs[3]],env=env,capture_output=True,timeout=25)
                assert failed.returncode!=0 and not data.exists(),failed.stderr
                assert (work/'s3/installation.json').read_bytes()==installation
                record('startup-missing-pgdata',began,exit=failed.returncode)
            finally:
                assert not data.exists()
                saved.rename(data)
            start_one(3);ready()
            assert all(rows(i)==expected for i in (1,2,3))
        began=time.monotonic();stop();start();assert all(rows(i)==expected for i in (1,2,3))
        assert admin(1,'status')['Global']['RequiredWatermark']==image['Transactions']['Floor']
        for i in (1,2,3):
            historical=json.loads(sql(i,f"SELECT mmdb_client.transaction_status('{historical_key}');\n")[0])
            assert historical['global_id']==historical_id and historical['completion']=='RELEASED',historical
        print(json.dumps(dict(control='historical_lookup',status='PASS',global_id=historical_id),ensure_ascii=False),flush=True)
        print('PASS restart of installed RPM fixture',flush=True)
        if args.lifecycle:record('S14/S26',began)
    finally:stop()

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lifecycle',action='store_true');parser.add_argument('--prefix',required=True);parser.add_argument('--work',required=True);parser.add_argument('--port-base',type=int,required=True)
    main(parser.parse_args())
