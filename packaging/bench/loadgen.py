"""Постоянные соединения libpq. Повтор SQL после ошибки запрещён."""
import ctypes as ct
import threading
import concurrent.futures
import hashlib
import json
import re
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
    pass


def library():
    path=ACTIVE/"pg/lib/libpq.so.5"
    pq=ct.CDLL(str(path) if path.exists() else "libpq.so.5")
    P,I,S=ct.c_void_p,ct.c_int,ct.c_char_p
    for name,t,args in [
        ("connectStart",P,[S]),("connectPoll",I,[P]),("setnonblocking",I,[P,I]),("socket",I,[P]),
        ("finish",None,[P]),("status",I,[P]),("sendQuery",I,[P,S]),("flush",I,[P]),("consumeInput",I,[P]),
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
    def __init__(self,pq,dsn):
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
                self.wait(state==2,t+8)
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
        if not db or not p.sendQuery(db,text.encode()):
            raise SqlError("TRANSPORT")
        while (pending:=p.flush(db))==1:
            self.wait(True,end)
        if pending<0:
            raise SqlError("TRANSPORT")
        code=None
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
                tag=(p.cmdStatus(res) or b"").decode()
                for i in range(p.ntuples(res)):
                    rows.append(tuple(p.getvalue(res,i,j).decode() for j in range(p.nfields(res))))
            finally:
                p.clear(res)
        if code:
            raise SqlError(code if re.fullmatch("[0-9A-Z]{5}",code) else "TRANSPORT")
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
        raise ValueError("start")
    if a.attempts and a.attempts<size:
        raise ValueError("attempts")
    try:
        for node in layout:
            if STOP.is_set():
                return False
            client=Client(pq,urls[node])
            clients.append(client)
            emit(dict(event="connect",node=node,connect_ms=client.ms))
        for node in urls:
            # До общей границы старта каждый локальный генератор проверяет свою полосу.
            n=node*20000000
            if getrows(clients[layout.index(node)],base+n,base+n+19999999):
                raise ValueError("occupied")
        shared=kind=="conflict-update" and not a.external and not a.only
        if shared and not a.start_at:
            raise ValueError("start")
        follower=shared and 1 not in urls
        if kind.startswith("conflict") and not follower and getrows(clients[0],base,base+19999999):
            raise ValueError("occupied")
        if kind in ("update","mixed","delete","conflict-update"):
            if follower:
                while not STOP.is_set() and time.time()<a.start_at:
                    observed=getrows(clients[0],base,base)
                    if observed==[(0,1,token)]:
                        break
                    if observed:
                        raise ValueError("seed")
                    STOP.wait(1)
                else:
                    raise ValueError("seed")
            count=(a.attempts or a.seed_rows) if kind=="delete" else 1 if kind=="conflict-update" else size
            if not count or count>100000:
                raise ValueError("seed")
            for j in range(0 if follower else count):
                if STOP.is_set():
                    return False
                x=j%size
                key=0 if kind=="conflict-update" else layout[x]*20000000+j
                ev=dict(event="seed",node=layout[x],offset=key)
                transaction(clients[x],[insert(base+key,token)],ev)
                emit(ev)
                if ev["outcome"]!="ACK":
                    raise SqlError(ev["code"])
        if a.start_at and not 0<a.start_at-time.time()<=3600:
            raise ValueError("start")
        while a.start_at and time.time()<a.start_at-2:
            if STOP.wait(0.1):
                return False
        emit(dict(event="sample",snapshot=sample(c)))
        start=a.start_at or time.time()+0.2
        zero=time.monotonic()+start-time.time()
        limit=a.duration or (86400 if a.commits else 7200)
        if zero<time.monotonic():
            raise ValueError("late")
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
        emit(dict(event="sample",snapshot=sample(c)))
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
