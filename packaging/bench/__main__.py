"""Локальная диагностика и испытания выделенного стенда MMDB."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import sys
import threading
import time
import uuid
import zipfile

import infra
import loadgen
import reports


def parse():
    p=argparse.ArgumentParser(prog="mmdb-bench",description=__doc__,epilog="Руководство по установке и примеры доступны через mmdb-bench guide")
    p.add_argument("action",choices="guide profile inspect preflight network storage smoke run verify collect report compare trace".split())
    p.add_argument("--run-id",help="общий идентификатор одной серии")
    p.add_argument("--out",type=Path,default=Path("bench-results"),help="закрытый каталог результатов")
    p.add_argument("--conf",type=Path,default=Path("/etc/mmdb/mmdb.conf"),help="конфигурация текущего voter")
    p.add_argument("--node",type=int,choices=(1,2,3),help="номер узла до init")
    p.add_argument("--rpm",type=Path,help="исходный файл RPM для проверки SHA256")
    p.add_argument("--no-ssh",action="store_true",help="дополнительно требовать отсутствие SSH")
    p.add_argument("--profile",choices=list("ABCDE"),default="A",help="показать переменные для runtime.conf")
    p.add_argument("--samples",type=int,help="число измерений сети или диска")
    p.add_argument("--scratch",type=Path,default=Path("/var/lib/mmdb-bench"),help="отдельный каталог на том же разделе")
    p.add_argument("--external",type=Path,help="JSON с тремя именами сервисов libpq")
    p.add_argument("--only",type=int,choices=(1,2,3),help="один voter")
    p.add_argument("--suite",choices=["baseline","concurrency","sustained"],default="baseline")
    p.add_argument("--isolated",action="store_true",help="подтверждаю выделенный пустой диапазон на тестовом стенде")
    p.add_argument("--clients",type=int,choices=[1,2,4,8,16,32],help="соединений на voter")
    p.add_argument("--workload",choices=loadgen.WORK,default="insert")
    p.add_argument("--rate",type=float,help="плановая интенсивность на генератор, запросов/с")
    p.add_argument("--seed-rows",type=int,help="запас строк для DELETE по времени")
    p.add_argument("--prepare-budget",type=int,default=90,help="лимит подготовки в секундах до границы старта")
    p.add_argument("--resume-prepare",action="store_true",help="продолжить только незапущенную серию по журналу")
    p.add_argument("--prepare-only",action="store_true",help="подготовить данные и сохранить ready.json без нагрузки")
    p.add_argument("--ready-files",nargs=3,type=Path,help="три файла готовности одной серии")
    p.add_argument("--all-voters",action="store_true",help="ожидать строки трёх узлов для mixed, update, delete")
    p.add_argument("--start-at",type=int,help="согласованная секунда Unix UTC")
    g=p.add_mutually_exclusive_group()
    g.add_argument("--attempts",type=int,help="число попыток на генератор")
    g.add_argument("--duration",type=int,help="длительность в секундах")
    g.add_argument("--commits",type=int,help="нижняя граница по ACK записей на генератор")
    p.add_argument("--identity",nargs=3,metavar=("ID","GRANT","ALLOCATION"),help="точный outcome при verify")
    p.add_argument("--inputs",nargs="+",type=Path,help="архивы для общего отчёта")
    p.add_argument("--json",action="store_true",help="ответ в формате JSON")
    p.add_argument("--link-backend",action="store_true",help="записать PID соединения для локальной сверки трассы")
    a=p.parse_args()
    if a.action=="trace" and (not a.node or len(a.inputs or [])!=1 or not a.run_id):
        p.error("нужны --run-id, --node и один локальный JSONL через --inputs")
    if a.action in ("guide","profile"):
        return a
    if a.action=="compare" and not a.inputs:
        p.error("нужны --inputs")
    if (a.prepare_only or a.resume_prepare or a.all_voters) and (not a.run_id or a.action not in ("run","smoke")):
        p.error("нужны run или smoke с явным --run-id")
    if not a.run_id:
        if a.action in ("verify","report","collect"):
            p.error("нужен --run-id")
        a.run_id=uuid.uuid4().hex
    if not re.fullmatch("[a-zA-Z0-9_][a-zA-Z0-9_-]{0,47}",a.run_id):
        p.error("недопустимый идентификатор")
    if a.identity and (not re.fullmatch("[a-f0-9]{64}",a.identity[0]) or not all(re.fullmatch("[1-9][0-9]{0,19}",v) for v in a.identity[1:])):
        p.error("неверная identity")
    a.samples=a.samples if a.samples is not None else (10 if a.action=="network" else 100)
    for value,limit in [(a.attempts,500000),(a.duration,86400),(a.commits,100000),(a.samples,100 if a.action=="network" else 1000),(a.rate,100000)]:
        if value is not None and not 0<value<=limit:
            p.error("значение вне допустимого диапазона")
    if not 1<=a.prepare_budget<=86400:
        p.error("бюджет подготовки 1..86400 секунд")
    if a.all_voters and (not a.start_at or a.external or a.only or a.workload not in ("mixed","update","delete")):
        p.error("--all-voters требует локальную синхронную серию mixed, update или delete")
    if a.ready_files and (not a.resume_prepare or not a.start_at or a.external or a.only or a.prepare_only):
        p.error("--ready-files требует локальные --resume-prepare и --start-at")
    if a.action in ("smoke","run"):
        if not a.isolated:
            p.error("для записи нужен --isolated")
        if a.commits and a.workload in ("select","delete"):
            p.error("неприменимая цель")
        a.clients=a.clients or (4 if a.suite=="concurrency" else 1)
        if not (a.attempts or a.duration or a.commits):
            if a.suite=="sustained":
                a.duration=600
            else:
                a.attempts={"baseline":30,"concurrency":1200 if a.external else 400}[a.suite]
        if a.action=="smoke":
            a.clients,a.attempts,a.duration,a.commits=1,3 if a.external and not a.only else 1,None,None
        if a.workload=="delete" and not a.attempts and not (a.seed_rows and 0<a.seed_rows<=100000):
            p.error("DELETE требует --attempts либо --seed-rows")
    return a


def main():
    os.umask(0o077)
    a=parse()
    if a.action=="guide":
        if zipfile.is_zipfile(sys.argv[0]):
            with zipfile.ZipFile(sys.argv[0]) as z:
                print(z.read("QUICKSTART.txt").decode())
        else:
            print(Path(__file__).with_name("QUICKSTART.txt").read_text())
        return 0
    if a.action=="profile":
        for key,value in infra.profile(a.profile).items():
            print(key+"="+value)
        return 0
    a.out.mkdir(mode=0o700,parents=True,exist_ok=True)
    root=a.out/a.run_id
    root.mkdir(mode=0o700,exist_ok=True)
    for path in (a.out,root):
        if path.is_symlink() or path.stat().st_uid!=os.geteuid() or path.stat().st_mode&0o077:
            raise PermissionError()
    job=uuid.uuid4().hex
    out=root/job
    out.mkdir()
    if a.action=="trace":
        import pathtrace
        try:
            result=pathtrace.capture(a.inputs[0],out,a.node)
        except (OSError,ValueError):
            print(json.dumps({"status":"BLOCKED","reason":"ошибка чтения или записи трассы"},ensure_ascii=False))
            return 3
        status="BLOCKED" if not result["written"] else "WARNING" if any(result[k] for k in ("invalid","dropped","truncated")) else "PASS"
        print(json.dumps(dict(status=status,directory=str(out),result=result),ensure_ascii=False))
        return 3 if status=="BLOCKED" else 0
    status="PASS"
    details={}
    node=0
    lock=threading.Lock()
    action=a.action
    with (out/"events.jsonl").open("x",buffering=1) as stream:
        synced=[False]
        def emit(row):
            with lock:
                print(json.dumps(dict(row,stamp=time.time(),source=node,run=a.run_id),allow_nan=False),file=stream)
                if row["event"] in ("intent","seed","reserved","window","ready"):
                    os.fsync(stream.fileno())
                    if row["event"] in ("reserved","window","intent") and not synced[0]:
                        for path in (out,root,a.out):
                            fd=os.open(path,os.O_DIRECTORY)
                            try:
                                os.fsync(fd)
                            finally:
                                os.close(fd)
                        synced[0]=True
        try:
            if action in ("smoke","run","storage"):
                binary=os.open(a.conf if not a.external else sys.argv[0],os.O_RDONLY)
                fcntl.flock(binary,fcntl.LOCK_EX|fcntl.LOCK_NB)
            if action in ("smoke","run","storage","collect","verify","report"):
                guard=os.open(a.out,os.O_DIRECTORY)
                fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
            c=None
            if action not in ("report","collect","compare") and not a.external:
                try:
                    c=infra.config(a)
                    node=c["node"]
                except (OSError,ValueError,KeyError):
                    if action not in ("inspect","preflight"):
                        raise
            if action in ("inspect","preflight"):
                details=infra.inspect(a,c)
                states=details["checks"].values()
                status=next((x for x in ("BLOCKED","WARNING") if x in states),"PASS")
            elif action=="storage":
                details=infra.storage(a,c)
                if not details["mode_preserved"] or not details["inode_stable"] or details["pg_test_fsync"]=="WARNING":
                    status="WARNING"
            elif action=="network":
                details=infra.network(a,c)
                if any(x["failed"] or x["peer_tcp"]!="PASS" for x in details.values()):
                    status="BLOCKED"
                elif any(x["rtt_ms"]==infra.NA for x in details.values()):
                    status="WARNING"
            elif action in ("run","smoke"):
                previous=sorted(reports.records(root),key=lambda e:e["stamp"])
                a.prior=loadgen.history(a,node,previous)
                a.binding=loadgen.binding(a,c)
                if a.resume_prepare:
                    if not any(e.get("binding")==a.binding and e["event"]=="reserved" for e in previous):
                        raise loadgen.PrepError("preflight","journal",0,"cluster_changed")
                else:
                    emit(dict(event="reserved",suite=a.suite,kind=a.workload,plan=loadgen.plan(a,node),binding=a.binding))
                emit(dict(event="phase",phase="preflight"))
                if a.ready_files:
                    loadgen.validate_ready(a,node,previous)

                if c:
                    emit(dict(event="profile",data=infra.inspect(a,c)))
                def interrupt(*_):
                    loadgen.INTERRUPTED=True
                    loadgen.STOP.set()
                for sig in (signal.SIGINT,signal.SIGTERM):
                    signal.signal(sig,interrupt)
                ok=loadgen.run(a,c,emit)
                details=reports.aggregate(list(reports.records(root)))["summary"]
                details.pop("assessment",None)
                if a.prepare_only and ok:
                    info=dict(run=a.run_id,binding=a.binding,plan=loadgen.plan(a,node),ticket=job)
                    emit(dict(event="ready",ticket=job))
                    with (out/"ready.json").open("x") as f:
                        json.dump(info,f)
                    details["ready_file"]=str(out/"ready.json")
                if details["unknown"] or details["seed_unknown"]:
                    status="WARNING"
                if not ok:
                    status="INTERRUPTED" if loadgen.INTERRUPTED else "PARTIAL"
            elif action=="verify":
                emit(dict(event="phase",phase="verify"))
                drained=infra.sample(c)
                rows=loadgen.verify(a,c)
                details=dict(rows=rows,authority=infra.authority(c,a.identity),snapshot=drained)
                verdict=reports.verification(rows,details["authority"])
                details.update(verdict)
                if verdict["cross_voter"]=="CROSS_VOTER_PENDING" or verdict["evidence"]!="OBSERVED":
                    status="WARNING"
                if verdict["local"]!="PASS-local" or verdict["cross_voter"]=="RECONCILIATION_MISMATCH":
                    status="FAIL"
            elif action=="compare":
                details=reports.compare(a.inputs,out)
            elif action=="collect":
                dest=out/("mmdb-benchmark-"+a.run_id+".tar.zst")
                details=dict(sha256=reports.pack(root,dest),archive=str(dest))
            else:
                details=reports.report(root,a,out)
                status=details["assessment"]
            if action not in ("collect","report","compare","run","smoke"):
                emit(dict(event=action,data=details))
        except (Exception,KeyboardInterrupt) as exc:
            status="INTERRUPTED" if isinstance(exc,KeyboardInterrupt) or loadgen.STOP.is_set() else "BLOCKED"
            details=dict(reason=type(exc).__name__)
            if isinstance(exc,ValueError) and str(exc) in ("seed","late","start","occupied","profile","filesystem","scratch","node","duplicate","service","run","size","sha256","tar","zstd"):
                details["condition"]=str(exc)
            if action=="collect":
                details=dict(reason=details.get("condition","archive_io"),event_type="unknown",line=0,field_type="archive")
                if isinstance(exc,reports.CollectError):
                    details.update(exc.details)
            if action=="verify":
                details["local"]="VERIFICATION_FAILURE"
            if isinstance(exc,loadgen.PrepError):
                details.update(exc.details)
            if action in ("run","smoke"):
                details.setdefault("phase","preflight")
                details.setdefault("stage","configuration")
                details.setdefault("operation",0)
                details.update(reports.preparation(list(reports.records(root))))
            if isinstance(exc,FileExistsError):
                details["condition"]="run_id_used"
            if isinstance(exc,loadgen.SqlError):
                details["sqlstate"]=str(exc)
        if action not in ("collect","report","compare"):
            emit(dict(event="result",action=action,status=status,reason=details.get("reason"),
                      diagnostic={k:details[k] for k in ("phase","stage","operation","condition","sqlstate") if k in details},
                      tool_sha256=infra.sha(sys.argv[0]) if Path(sys.argv[0]).is_file() else infra.NA))
    if action=="verify" and "rows" in details:
        details=dict(details,rows={k:len(v["effects"]) for k,v in details["rows"].items()},snapshot="см. events.jsonl")
    output=dict(run_id=a.run_id,status=status,directory=str(out),result=details)
    if a.json:
        print(json.dumps(output,ensure_ascii=False))
    else:
        print("Результат",status,"·",a.run_id,"·",out)
        print(json.dumps(details,indent=2,ensure_ascii=False))
    return {"PASS":0,"WARNING":0,"BLOCKED":3,"FAIL":4,"PARTIAL":5,"INTERRUPTED":130}[status]


if __name__=="__main__":
    try:
        sys.exit(main())
    except OSError as exc:
        print("Недоступен каталог результатов",type(exc).__name__,file=sys.stderr)
        sys.exit(3)
