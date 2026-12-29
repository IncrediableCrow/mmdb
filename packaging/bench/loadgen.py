"""Постоянные соединения libpq. Измеряемые запросы выполняются однократно."""
import ctypes as ct
import threading
import concurrent.futures
import hashlib
import json
import re
import random
import select
import time
import uuid
from infra import ACTIVE, sample, NA

WORK = ("select","insert","update","delete","multi","mixed","conflict-update","conflict-insert")
WIDTH = 100000000
STOP = threading.Event()
INTERRUPTED = False


def interval(run):
    start=10**18+int.from_bytes(hashlib.sha256(run.encode()).digest()[:5],"big")%70000000000*WIDTH
    return start,start+WIDTH-1


class SqlError(Exception):
    def __init__(self,code,pre_decide=False,reason=None):
        self.reason=reason
        super().__init__(code)
        self.pre_decide=pre_decide


def library():
    path=ACTIVE/"pg/lib/libpq.so.5"
    pq=ct.CDLL(str(path) if path.exists() else "libpq.so.5")
    P,I,S=ct.c_void_p,ct.c_int,ct.c_char_p
    for name,t,args in [
        ("connectStart",P,[S]),("connectPoll",I,[P]),("setnonblocking",I,[P,I]),("socket",I,[P]),
        ("backendPID",I,[P]),("finish",None,[P]),("status",I,[P]),("sendQuery",I,[P,S]),("flush",I,[P]),("consumeInput",I,[P]),
        ("isBusy",I,[P]),("getResult",P,[P]),("cmdStatus",S,[P]),("resultErrorField",S,[P,I]),
        ("clear",None,[P]),("ntuples",I,[P]),("getvalue",S,[P,I,I]),("nfields",I,[P])]:
        f=getattr(pq,"PQ"+name)
        f.argtypes=args
        f.restype=t
        setattr(pq,name,f)
    pq.PQsetNoticeProcessor.restype=ct.c_void_p
    return pq


# Диагностические NOTICE не должны попадать в результаты или терминал.
NOTICE=ct.CFUNCTYPE(None,ct.c_void_p,ct.c_char_p)(lambda *_:None)


class Client:
    def __init__(self,pq,dsn,deadline=None):
        self.deadline=deadline
        self.p=pq
        t=time.monotonic()
        self.db=pq.connectStart(dsn.encode())
        if not self.db:
            raise SqlError("CONNECT")
        try:
            while True:
                state=pq.connectPoll(self.db)
                if state==3:
                    break
                if state not in (1,2):
                    raise SqlError("CONNECT")
                self.wait(state==2,min(t+8,deadline or t+8))
            pq.PQsetNoticeProcessor(ct.c_void_p(self.db),NOTICE,None)
            if pq.setnonblocking(self.db,1):
                raise SqlError("CONNECT")
            self.ms=(time.monotonic()-t)*1000
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.db:
            self.p.finish(self.db)
            self.db=None

    def wait(self,write,end):
        fd=self.p.socket(self.db)
        while fd>=0 and time.monotonic()<end and not STOP.is_set():
            r,w,_=select.select([] if write else [fd],[fd] if write else [],[],0.25)
            if r or w:
                return
        self.close()
        raise SqlError("TRANSPORT")

    def query(self,text):
        p,db=self.p,self.db
        end=time.monotonic()+45
        if self.deadline is not None:
            end=min(end,self.deadline)
            if end<=time.monotonic() or STOP.is_set():
                self.close()
                raise SqlError("TRANSPORT")
        if not db or not p.sendQuery(db,text.encode()):
            raise SqlError("TRANSPORT")
        while (pending:=p.flush(db))==1:
            self.wait(True,end)
        if pending<0:
            raise SqlError("TRANSPORT")
        code=None
        pre_decide=False
        reason=None
        tag=None
        rows=[]
        while True:
            while p.isBusy(db):
                self.wait(False,end)
                if not p.consumeInput(db):
                    raise SqlError("TRANSPORT")
            res=p.getResult(db)
            if not res:
                break
            try:
                error=p.resultErrorField(res,ord("C"))
                if error:
                    code=error.decode()
                    message=p.resultErrorField(res,ord("M"))
                    if code=="57P03":
                        reason={
                            "MMDB: finalization slot недоступен".encode():"finalization",
                            "MMDB: снимок не соответствует exact RELEASE".encode():"exact_snapshot",
                            "MMDB execution: согласованный домен недоступен".encode():"execution_domain",
                        }.get(message,"other")
                    pre_decide=(code=="57P03" and p.resultErrorField(res,ord("R"))==b"p122e_prepare"
                                and message=="MMDB: finalization slot недоступен".encode())
                tag=(p.cmdStatus(res) or b"").decode()
                for i in range(p.ntuples(res)):
                    rows.append(tuple(p.getvalue(res,i,j).decode() for j in range(p.nfields(res))))
            finally:
                p.clear(res)
        if code:
            raise SqlError(code if re.fullmatch("[0-9A-Z]{5}",code) else "TRANSPORT",pre_decide,reason)
        if not tag or p.status(db):
            raise SqlError("TRANSPORT")
        return tag,rows


def endpoints(a,c):
    if a.external:
        entries=json.loads(a.external.read_text())
        if not isinstance(entries,list) or len(entries)!=3 or len(set(entries))!=3 or not all(re.fullmatch("[a-zA-Z0-9_-]{1,48}",s) for s in entries):
            raise ValueError("service")
        return {i:"service="+s+" sslmode=verify-full" for i,s in enumerate(entries,1)}
    if not c or c["profile"]!="multimaster":
        raise ValueError("profile")
    passwd=str(c["state"]/"client.pgpass")
    if not re.fullmatch(r"/[a-zA-Z0-9_./-]+",passwd) or not 1<=int(c["port"])<=65535:
        raise ValueError("config")
    return {c["node"]:f"dbname=probe hostaddr=127.0.0.1 host=127.0.0.1 sslmode=require user=mmdb_user port={int(c['port'])} passfile={passwd}"}


def insert(k,token):
    return f"INSERT INTO public.accounts(id,shard,amount,token) VALUES({k},1,1,'{token}')"


def transaction(client,body,event):
    begin=time.monotonic()
    stage="begin"
    try:
        for stage,commands in [("begin",["BEGIN"]),("sql",body),("commit",["COMMIT"])]:
            t=time.monotonic()
            try:
                for sql in commands:
                    tag,_=client.query(sql)
                    if tag not in ("BEGIN","COMMIT","UPDATE 1","DELETE 1","INSERT 0 1","SELECT 1","SELECT 0"):
                        raise SqlError("ROW_COUNT")
            finally:
                event[stage+"_ms"]=(time.monotonic()-t)*1000
        event.update(code="00000",outcome="ACK")
    except SqlError as exc:
        if exc.reason:
            event["refusal_reason"]=exc.reason
        if exc.pre_decide:
            event["pre_decide"]=True
        code=str(exc)
        unknown=code=="40003" or stage=="commit" and (code=="TRANSPORT" or code.startswith(("08","57P01")))
        event.update(code=code,stage=stage,outcome="UNRESOLVED" if unknown else "ERROR")
        if client.db and code!="TRANSPORT":
            try:
                client.query("ROLLBACK")
            except SqlError:
                client.close()
        else:
            client.close()
    event.update(total_ms=(time.monotonic()-begin)*1000,end=time.time())


def getrows(client,base,last):
    _,rows=client.query(f"SELECT id,amount,token FROM public.accounts ORDER BY id")
    return [(int(k)-base,int(amount),token) for k,amount,token in rows if base<=int(k)<=last]


class PrepError(Exception):
    def __init__(self,phase,stage,operation,reason,code=None):
        self.details=dict(phase=phase,stage=stage,operation=operation,condition=reason,sqlstate=code)
        super().__init__(reason)


def plan(a,node):
    return dict(node=node,workload=a.workload,clients=a.clients,attempts=a.attempts,
                duration=a.duration,rate=a.rate,target=a.commits,seed_rows=a.seed_rows,
                external=bool(a.external),only=a.only,suite=a.suite)


def binding(a,c):
    identity=(json.loads(c["internal"].read_text())["cluster_id"] if c else
              hashlib.sha256(a.external.read_bytes()).hexdigest())
    return hashlib.sha256((a.run_id+":"+identity).encode()).hexdigest()


def validate_ready(a,node,previous):
    tickets=[json.loads(path.read_text()) for path in a.ready_files]
    own=[e["ticket"] for e in previous if e["event"]=="ready"]
    for i in (1,2,3):
        matches=[e for e in tickets if e.get("run")==a.run_id and e.get("binding")==a.binding
                 and e.get("plan")==plan(a,i) and re.fullmatch("[0-9a-f]{32}",str(e.get("ticket")))]
        if len(matches)!=1 or i==node and (not own or own[-1]!=matches[0]["ticket"]):
            raise PrepError("preflight","ready_files",i,"missing_or_mismatched")


def history(a,node,events):
    # Старые версии не фиксировали намерение до отправки INSERT.
    reserved=[e for e in events if e["event"]=="reserved"]
    if not a.resume_prepare:
        if reserved:
            raise FileExistsError()
        return {}
    if (len(reserved)!=1 or reserved[0].get("plan")!=plan(a,node)
            or any(e["event"] in ("window","attempt","finish") for e in events)):
        raise PrepError("preflight","journal",0,"unsafe_resume")
    prior={}
    for e in events:
        if e["event"] in ("intent","seed"):
            prior[e["offset"]]=e
    return prior


class Preparation:
    """Журнал до отправки. Отсутствие строки после UNKNOWN не разрешает повтор."""
    def __init__(self,a,emit,clients,layout,reopen):
        self.a,self.emit,self.clients,self.layout=a,emit,clients,layout
        self.reopen=reopen
        self.base,self.last=interval(a.run_id)
        self.token=str(uuid.uuid5(uuid.NAMESPACE_OID,a.run_id))
        self.start=time.monotonic()
        self.end=self.start+a.prepare_budget
        if a.start_at:
            self.end=min(self.end,self.start+a.start_at-time.time()-3)
        self.operation=0
        self.stage="range_select"
        self.last_code=None
        self.counts=dict(attempts=0,refusals=0,seed_ack=0,seed_unknown=0,
                         seed_reused=0,seed_resolved=0,read_attempts=0)
        self.prior=a.prior
        self.uncertain=False

    def fail(self,reason):
        raise PrepError("prepare",self.stage,self.operation,reason,self.last_code)

    def check(self):
        if STOP.is_set():
            self.fail("interrupted")
        if time.monotonic()>=self.end:
            self.fail("budget_exhausted")

    def pause(self,n):
        self.check()
        delay=min(1.5,0.08*2**min(n,5))*random.uniform(0.7,1.3)
        STOP.wait(min(delay,max(0,self.end-time.monotonic())))
        self.check()

    def connection(self,i):
        self.check()
        if not self.clients[i].db:
            self.clients[i]=self.reopen(i,self.end)
        self.clients[i].deadline=self.end
        return self.clients[i]

    def read(self,i,stage):
        self.stage=stage
        for n in range(10):
            self.check()
            self.counts["attempts"]+=1
            self.counts["read_attempts"]+=1
            try:
                rows=getrows(self.connection(i),self.base,self.last)
                self.check()
                found={}
                for offset,value,token in rows:
                    if token!=self.token or offset in found or value!=1:
                        self.fail("foreign_or_modified")
                    found[offset]=value
                return found
            except SqlError as exc:
                self.last_code=str(exc)
                self.counts["refusals"]+=1
                self.emit(dict(event="prepare_error",stage=stage,operation=self.operation,
                               node=self.layout[i],code=self.last_code))
                if self.last_code not in ("57P03","55P03","40001","CONNECT","TRANSPORT","57P01") and not self.last_code.startswith("08"):
                    self.fail("read_rejected")
                self.clients[i].close()
                self.pause(n)
        self.fail("read_limit")

    def resolve(self,i,k):
        self.uncertain=True
        for n in range(8):
            if k in self.read(i,"resolve_seed"):
                self.emit(dict(event="seed_observed",offset=k,node=self.layout[i],operation=self.operation))
                self.counts["seed_resolved"]+=1
                self.uncertain=False
                return
            self.pause(n)
        self.fail("unresolved_seed")

    def seed(self,i,k,exists):
        prior=self.prior.get(k)
        if prior and (prior["event"]=="intent" or prior.get("outcome")=="UNRESOLVED"):
            self.last_code=prior.get("code")
            return self.resolve(i,k)
        if exists:
            if not prior or prior.get("outcome")!="ACK":
                self.fail("unowned_seed")
            self.counts["seed_reused"]+=1
            return
        if prior and not prior.get("safe_retry"):
            self.fail("missing_ack_or_permanent_refusal")
        for n in range(8):
            if n:
                self.pause(n)
                if k in self.read(i,"before_retry"):
                    self.fail("unexpected_effect")
            self.stage="seed_insert"
            self.check()
            # Не начинать запись на последних миллисекундах клиентского бюджета.
            if self.end-time.monotonic()<1:
                self.fail("seed_budget")
            try:
                client=self.connection(i)
            except SqlError as exc:
                self.last_code=str(exc)
                self.fail("seed_connection")
            common=dict(node=self.layout[i],operation=self.operation,offset=k,retry=n)
            self.emit(dict(event="intent",**common))
            self.check()
            ev=dict(event="seed",**common)
            self.counts["attempts"]+=1
            transaction(client,[insert(self.base+k,self.token)],ev)
            self.last_code=ev["code"]
            self.stage="seed_"+ev.get("stage","commit")
            # Для отказа COMMIT требуется точная ветка до Decide или подтверждённый ABORT.
            safe=(ev["code"] in ("57P03","55P03","40001") and
                  (ev.get("stage") in ("begin","sql") or ev.get("pre_decide") or ev["code"]=="40001"))
            ev["safe_retry"]=bool(safe)
            if ev["outcome"]=="ACK":
                self.counts["seed_ack"]+=1
                self.emit(ev)
                return
            if ev["outcome"]=="UNRESOLVED" or ev["code"]=="TRANSPORT" or ev["code"].startswith("08") or (ev["stage"]=="commit" and not safe):
                ev["outcome"]="UNRESOLVED"
                self.counts["seed_unknown"]+=1
                self.emit(ev)
                return self.resolve(i,k)
            self.counts["refusals"]+=1
            self.emit(ev)
            if not safe:
                self.fail("seed_rejected")
        self.fail("seed_limit")

    def execute(self,count,shared):
        size=len(self.layout)
        nodes=set(self.layout)
        initial={}
        for number,node in enumerate(sorted(nodes),1):
            self.operation=number
            initial[node]=self.read(self.layout.index(node),"range_select")
        expected={0} if self.a.workload=="conflict-update" else {
            self.layout[j%size]*20000000+j for j in range(count)}
        for node,rows in initial.items():
            owned={k for k in rows if k//20000000==node or k<20000000}
            if owned-expected:
                self.fail("occupied")
        if not shared or 1 in nodes:
            for j in range(count):
                self.operation=j+1
                self.last_code=None
                i=j%size
                k=0 if self.a.workload=="conflict-update" else self.layout[i]*20000000+j
                self.seed(i,k,k in initial[self.layout[i]])
        if (self.a.all_voters or self.a.ready_files) and count and not shared:
            expected={node*20000000+j for node in (1,2,3) for j in range(count)}
        for node in sorted(nodes):
            self.operation=count+1
            self.last_code=None
            polls=0
            while True:
                observed=self.read(self.layout.index(node),"ready_select")
                # Проверяем занятость ещё раз, в том числе у INSERT без seed.
                if any(k not in expected and (k//20000000 in nodes or k<20000000)
                       for k in observed):
                    self.fail("occupied")
                if expected.issubset(observed):
                    break
                self.pause(polls)
                polls+=1
        self.check()

    def run(self,count,shared):
        ready=False
        self.emit(dict(event="phase",phase="prepare"))
        try:
            self.execute(count,shared)
            ready=True
        finally:
            for client in self.clients:
                client.deadline=None
            self.emit(dict(event="preparation",version=2,ready=ready,duration_ms=(time.monotonic()-self.start)*1000,
                           unresolved=self.uncertain,**self.counts))


def run(a,c,emit):
    pq=library()
    urls=endpoints(a,c)
    if a.only:
        urls={a.only:urls[a.only]}
    base,last=interval(a.run_id)
    token=str(uuid.uuid5(uuid.NAMESPACE_OID,a.run_id))
    kind=a.workload
    clients=[]
    layout=[i for i in urls for _ in range(a.clients)]
    size=len(layout)
    if a.start_at and not 0<a.start_at-time.time()<=3600:
        raise PrepError("preflight","start_at",0,"invalid_start")
    if a.attempts and a.attempts<size:
        raise ValueError("attempts")
    try:
        for node in layout:
            if STOP.is_set():
                return False
            try:
                client=Client(pq,urls[node])
            except SqlError as exc:
                raise PrepError("preflight","connect",len(clients)+1,"connect_failed",str(exc)) from exc
            clients.append(client)
            emit(dict(event="connect",node=node,connect_ms=client.ms))
        shared=kind=="conflict-update" and not a.external and not a.only
        if shared and not (a.start_at or a.prepare_only):
            raise PrepError("preflight","start_at",0,"invalid_start")
        count=0
        if kind in ("update","mixed","delete","conflict-update"):
            count=(a.attempts or a.seed_rows) if kind=="delete" else 1 if kind=="conflict-update" else size
            if not count or count>100000:
                raise ValueError("seed")
        prep=Preparation(a,emit,clients,layout,lambda i,end:Client(pq,urls[layout[i]],end))
        prep.run(count,shared)
        if a.prepare_only:
            return True
        emit(dict(event="phase",phase="wait"))
        while a.start_at and time.time()<a.start_at-2:
            if STOP.wait(0.1):
                return False
        emit(dict(event="sample",snapshot=sample(c)))
        start=a.start_at or time.time()+0.2
        zero=time.monotonic()+start-time.time()
        limit=a.duration or (86400 if a.commits else 7200)
        if zero<time.monotonic():
            raise PrepError("wait","start_at",0,"late")
        emit(dict(event="phase",phase="measured"))
        emit(dict(event="window",start=start,seconds=limit,clients=size,kind=kind,target=a.commits,attempts=a.attempts,rate=a.rate))
        lock=threading.Lock()
        total=0
        done=threading.Event()

        def monitor():
            while not done.wait(15):
                emit(dict(event="sample",snapshot=sample(c)))

        def worker(x):
            nonlocal total
            client=clients[x]
            node=layout[x]
            j=x
            while not STOP.is_set() and (not a.attempts or j<a.attempts):
                due=zero+(j/a.rate if a.rate else 0)
                if due>=zero+limit:
                    break
                while time.monotonic()<due and not STOP.is_set():
                    STOP.wait(min(0.25,max(0,due-time.monotonic())))
                if STOP.is_set() or time.monotonic()>=zero+limit or a.commits and total>=a.commits:
                    break
                if kind=="delete" and j>=count:
                    STOP.set()
                    break
                offset=node*20000000+j
                if kind in ("update","mixed"):
                    offset=node*20000000+x
                if kind=="conflict-insert":
                    offset=j//size
                if kind=="conflict-update":
                    offset=0
                if j>=19999999:
                    raise ValueError("limit")
                k=base+offset
                where=f"id={k}"
                if kind=="select":
                    body=[f"SELECT amount FROM public.accounts WHERE id={k}"]
                elif kind in ("update","conflict-update","mixed"):
                    body=([f"SELECT amount FROM public.accounts WHERE id={k}"] if kind=="mixed" else [])+[f"UPDATE public.accounts SET amount=amount+1 WHERE {where}"]
                elif kind=="delete":
                    body=[f"DELETE FROM public.accounts WHERE {where}"]
                else:
                    body=[insert(k,token)]
                    if kind=="multi":
                        body.append(f"UPDATE public.accounts SET amount=amount+1 WHERE {where}")
                ev=dict(event="attempt",node=node,offset=offset,ordinal=j,start=time.time(),
                        lag_ms=max(0,(time.monotonic()-due)*1000) if a.rate else NA)
                if getattr(a,"link_backend",False):
                    ev["backend_pid"]=client.p.backendPID(client.db)
                transaction(client,body,ev)
                ev["late"]=time.monotonic()>zero+limit
                emit(ev)
                if ev["outcome"]=="ACK":
                    with lock:
                        total+=1
                if not client.db or ev["code"]=="ROW_COUNT":
                    STOP.set()
                    break
                j+=size

        t=threading.Thread(target=monitor)
        t.start()
        def guarded(x):
            try:
                worker(x)
            except BaseException:
                STOP.set()
                raise
        try:
            with concurrent.futures.ThreadPoolExecutor(size) as pool:
                list(pool.map(guarded,range(size)))
        finally:
            done.set()
            t.join()
        emit(dict(event="finish",time=time.time(),acks=total))
        emit(dict(event="phase",phase="drain"))
        snapshot=sample(c)
        emit(dict(event="sample",snapshot=snapshot))
        # После локальных клиентов это только наблюдение. Общую границу проверяет verify.
        keys=("mmdb_execution_domains_in_use","mmdb_finalization_slot_occupied",
              "mmdb_release_lag_positions","mmdb_immutable_pending")
        emit(dict(event="drain",observed={k:snapshot["metrics"].get(k,NA) for k in keys}))
        return not STOP.is_set() and (not a.commits or total>=a.commits) and (not a.attempts or time.monotonic()<zero+limit) and total>0
    finally:
        for client in clients:
            client.close()


def verify(a,c):
    pq=library()
    base,last=interval(a.run_id)
    token=str(uuid.uuid5(uuid.NAMESPACE_OID,a.run_id))
    result={}
    for i,dsn in endpoints(a,c).items():
        client=Client(pq,dsn)
        try:
            rows=getrows(client,base,last)
            result[str(i)]=dict(effects=[[k,v] for k,v,t in rows if t==token],foreign=sum(t!=token for _,_,t in rows),
                                duplicates=len(rows)-len({r[0] for r in rows}))
        finally:
            client.close()
    return result
