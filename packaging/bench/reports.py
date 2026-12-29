"""Агрегация наблюдений. Архивы никогда не распаковываются в дерево оператора."""
import collections
import csv
import hashlib
import io
import json
import math
import re
import subprocess
import tarfile
from infra import NA, stats

LIMIT=256<<20


EVENTS={"drain","phase","intent","prepare_error","preparation","ready","seed_observed","attempt","seed","sample","reserved","profile","inspect","preflight","verify","storage","network","connect","window","finish","result"}
PRIVATE=re.compile(rb'-----BEGIN |"(?:password|passwd|passfile|secret|sql|payload|private_key|node\.key|token|dsn)"\s*:',re.I)


class CollectError(ValueError):
    def __init__(self,reason,event,line,field):
        super().__init__(reason)
        self.details=dict(reason=reason,event_type=event,line=line,field_type=field)


def unique_pairs(items):
    result={}
    for k,v in items:
        if k in result:
            raise ValueError("duplicate")
        result[k]=v
    return result


def entries(root):
    for p in sorted(root.glob("*/events.jsonl")):
        if p.is_symlink() or p.parent.is_symlink() or not re.fullmatch("[a-f0-9]{32}",p.parent.name):
            continue
        with p.open("rb") as f:
            for number,line in enumerate(f,1):
                if not line.endswith(b"\n"):
                    continue
                try:
                    item=json.loads(line,object_pairs_hook=unique_pairs)
                except (ValueError,RecursionError):
                    raise CollectError("invalid_json","unknown",number,"record") from None
                event=item.get("event") if isinstance(item,dict) else None
                if not isinstance(event,str) or event not in EVENTS:
                    raise CollectError("invalid_event","unknown",number,"record")
                if item.get("run")!=root.name:
                    raise CollectError("run_mismatch",event,number,"run")
                yield number,item


def records(root):
    for _,item in entries(root):
        yield item


def export_record(r,number):
    event=r["event"]
    data=r.get("data")
    checks=data.get("checks") if isinstance(data,dict) else None
    if event in ("inspect","preflight","profile") and isinstance(checks,dict):
        keys=[k for k in ("node.key","node_key_permissions") if k in checks]
        if len(keys)>1:
            raise CollectError("conflicting_fields",event,number,"key_permissions")
        if keys:
            if checks[keys[0]] not in ("PASS","BLOCKED"):
                raise CollectError("invalid_status",event,number,"key_permissions")
            normalized=checks.copy()
            normalized["node_key_permissions"]=normalized.pop(keys[0])
            r=dict(r,data=dict(data,checks=normalized))
    try:
        body=json.dumps(r,separators=(",",":"),allow_nan=False).encode()+b"\n"
    except (ValueError,RecursionError):
        raise CollectError("invalid_json",event,number,"record") from None
    if PRIVATE.search(body):
        raise CollectError("private",event,number,"pem" if b"-----BEGIN " in body.upper() else "restricted_field")
    return body


def pack(root,dest):
    data=bytearray()
    for number,r in entries(root):
        data.extend(export_record(r,number))
        if len(data)>LIMIT:
            raise CollectError("size",r["event"],number,"record")
    if not data:
        raise CollectError("empty","unknown",0,"archive")
    digest=hashlib.sha256(data).hexdigest()
    with dest.open("xb") as out:
        proc=subprocess.Popen(["zstd","-q","-c"],stdin=subprocess.PIPE,stdout=out)
        try:
            with tarfile.open(mode="w|",fileobj=proc.stdin) as t:
                for name,body in [("events.jsonl",data),("manifest.json",json.dumps(dict(format=1,sha256=digest,bytes=len(data))).encode())]:
                    info=tarfile.TarInfo(name)
                    info.mode=0o600
                    info.size=len(body)
                    t.addfile(info,io.BytesIO(body))
            proc.stdin.close()
            if proc.wait(timeout=90):
                raise ValueError("zstd")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    if unpack(dest)!=data:
        raise ValueError("verify")
    return hashlib.sha256(dest.read_bytes()).hexdigest()


def unpack(path):
    if not path.is_file() or path.stat().st_size>LIMIT:
        raise ValueError("file")
    with path.open("rb") as f:
        proc=subprocess.Popen(["zstd","-q","-dc","-M128MB"],stdin=f,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
        try:
            raw=proc.stdout.read(LIMIT+65536)
            if len(raw)>=LIMIT+65536 or proc.wait(timeout=90):
                raise ValueError("zstd")
        finally:
            proc.stdout.close()
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    with tarfile.open(fileobj=io.BytesIO(raw),mode="r:") as t:
        items=t.getmembers()
        if [m.name for m in items]!=["events.jsonl","manifest.json"] or not all(m.isreg() and not m.sparse and 0<m.size<=LIMIT for m in items):
            raise ValueError("tar")
        data,meta=[t.extractfile(m).read() for m in items]
        if json.loads(meta)!=dict(format=1,sha256=hashlib.sha256(data).hexdigest(),bytes=len(data)):
            raise ValueError("sha256")
        return data


def counters(series):
    a,b=series[0],series[-1]
    first,last=a["metrics"],b["metrics"]
    restart=last.get("mmdb_runtime_uptime_seconds",0)<first.get("mmdb_runtime_uptime_seconds",0)
    def delta(k):
        if restart or k not in first or k not in last or last[k]<first[k]:
            return NA
        return last[k]-first[k]
    stages={}
    for s in ("admission","exact_snapshot","finalization","decide","origin_wal_window","completion_ipc","release","release_to_ack_ipc","grant_to_slot_exit","domain_hold",
              "retention_soft_gate","retention_drain","checkpoint_capture","checkpoint_copy","checkpoint_validation","checkpoint_adopt","retirement","archive_build","archive_holder_ack","archive_activation","recovery_publish","retention_first_permission","retention_first_ack"):
        name='mmdb_transaction_stage_duration_seconds_'
        n=delta(name+'count{stage="'+s+'"}')
        total=delta(name+'sum{stage="'+s+'"}')
        buckets={}
        for key in last:
            if key.startswith(name+'bucket{stage="'+s+'",le="'):
                buckets[key.split('"')[3]]=delta(key)
        stages[s]=NA
        if n!=NA and n and total!=NA:
            stages[s]=dict(n=n,mean_ms=1000*total/n,maximum=NA)
            for q in (50,95,99):
                stages[s]["p%d_upper_ms"%q]=next((float(k)*1000 for k in sorted(buckets,key=float) if math.isfinite(float(k)) and buckets[k]!=NA and buckets[k]>=n*q/100),NA)
    d=[y-x for x,y in zip(map(int,a["cpu"].split()[1:9]),map(int,b["cpu"].split()[1:9]))]
    rss=[x["runtime_rss_kib"] for x in series if x["runtime_rss_kib"]!=NA]
    changes=sum(x["metrics"].get("mmdb_raft_is_leader")!=y["metrics"].get("mmdb_raft_is_leader") for x,y in zip(series,series[1:]))
    def throttled(snapshot):
        cpu=snapshot["service"]
        if cpu!=NA:
            return dict(r.split() for r in cpu["cpu.stat"].splitlines() if len(r.split())==2).get("throttled_usec")
    t0,t1=throttled(a),throttled(b)
    return dict(stages=stages,throttled_us=int(t1)-int(t0) if t0 and t1 else NA,
                leader_at_start=first.get("mmdb_raft_is_leader",NA),
                leader_at_end=last.get("mmdb_raft_is_leader",NA),role_changes=changes if "mmdb_raft_is_leader" in first else NA,
                host_cpu_pct=100*(1-(d[3]+d[4])/sum(d)) if sum(d)>0 else NA,rss_peak_kib=max(rss,default=NA),
                used_growth=a["free"]-b["free"] if NA not in (a["free"],b["free"]) else NA,
                retrans=b["tcp_retrans"]-a["tcp_retrans"] if NA not in (a["tcp_retrans"],b["tcp_retrans"]) else NA,
                disk_bytes={k:[512*(v-u) for u,v in zip(a["disks_sectors"][k],b["disks_sectors"][k])] for k in a["disks_sectors"].keys() & b["disks_sectors"].keys() if a["disks_sectors"][k]!=b["disks_sectors"][k]},
                deltas={k:delta(k) for k in last if "_total" in k and delta(k)!=0},
                commits=delta('mmdb_transaction_decisions_total{decision="commit"}'),
                proposals=delta('mmdb_raft_proposals_total{route="local"}'),
                forwarded=delta('mmdb_raft_proposals_total{route="forwarded"}'),
                retention=delta("mmdb_retention_cycles_total"),
                compactions=delta('mmdb_gcs_wal_compactions_total{result="ok"}'))


def reconcile(events,kind):
    expected={}
    unknown=[]
    actual={}
    errors=[]
    for e in events:
        if e["event"]=="seed_observed":
            expected[e["offset"]]=1
        if e["event"] in ("attempt","seed"):
            k=e["offset"]
            if e["event"]=="attempt" and e["outcome"]=="UNRESOLVED":
                unknown.append(dict(phase=e["event"],node=e["node"],ordinal=e.get("ordinal"),stage=e["stage"],status="UNRESOLVED",observed_at=e.get("end"),sqlstate=e.get("code")))
            if e["outcome"]!="ACK" or kind=="select":
                continue
            if e["event"]=="seed" or kind.endswith("insert") or kind=="multi":
                if k in expected:
                    errors.append("duplicate_ack")
                expected[k]=2 if kind=="multi" else 1
            elif kind=="delete":
                if expected.pop(k,None)!=1:
                    errors.append("delete_without_seed")
            else:
                expected[k]=expected.get(k,0)+1
        if e["event"]=="verify":
            for node,v in e["data"]["rows"].items():
                actual[node]=v
    matches={k:(not v["foreign"] and not v["duplicates"] and dict(v["effects"])==expected) for k,v in actual.items()}
    drain={}
    for e in events:
        if e["event"]=="verify":
            metrics=e["data"]["snapshot"]["metrics"]
            drain[e["source"]]={k:metrics.get("mmdb_"+k,NA) for k in (
                "execution_domains_in_use","finalization_slot_occupied","maintenance_active",
                "recovery_pins","pending_decisions","immutable_pending","release_lag_positions","release_position")}
    states=[x["data"]["authority"] for x in events if x["event"]=="verify" and x["data"]["authority"]!=NA]
    pending=any(s.get("outstanding",0) not in (0,NA) or s.get("active") or s.get("maintenance") or s.get("pins") or s.get("sequence")!=s.get("watermark") for s in states)
    pending=pending or any(v not in (0,NA) for row in drain.values() for k,v in row.items() if k!="release_position")
    if len({s["watermark"] for s in states if "watermark" in s})>1:
        pending=True
    return dict(pending=pending,drain=drain,unknown=unknown,expected_rows=len(expected),matches_ack=matches,errors=errors,
                scope="THREE_SQL_VIEWS" if len(matches)==3 else "PARTIAL",authoritative="PARTIAL",
                outcome_lookup=[e["data"]["authority"] for e in events if e["event"]=="verify"])


def verification(rows,authority):
    failed=not rows or any(v["foreign"] or v["duplicates"] for v in rows.values())
    different=len({tuple(sorted(map(tuple,v["effects"]))) for v in rows.values()})>1
    unavailable=not isinstance(authority,dict) or not {"sequence","watermark","active","maintenance","pins","outstanding"}<=authority.keys() or authority["outstanding"]==NA
    pending=not unavailable and (authority["sequence"]!=authority["watermark"] or any(
        authority[k] for k in ("active","maintenance","pins","outstanding")))
    cross="RECONCILIATION_MISMATCH" if different else "CROSS_VOTER_PENDING" if len(rows)<3 else "VIEWS_EQUAL"
    return dict(local="VERIFICATION_FAILURE" if failed else "PASS-local",cross_voter=cross,
                evidence="AUTHORITATIVE_UNAVAILABLE" if unavailable else "PENDING" if pending else "OBSERVED")


def preparation(events):
    phases=[e for e in events if e["event"]=="preparation"]
    durations=collections.Counter()
    for e in phases:
        durations[e["source"]]+=e["duration_ms"]
    return dict(preparation_attempts=sum(e["attempts"] for e in phases),
                preparation_reads=sum(e["read_attempts"] for e in phases),
                seed_attempts=sum(e["attempts"]-e["read_attempts"] for e in phases),
                preparation_refusals=sum(e["refusals"]-(0 if e.get("version")==2 else e["seed_unknown"]) for e in phases),
                preparation_duration_ms=max(durations.values(),default=NA),
                seed_ack=sum(e["seed_ack"] for e in phases),
                seed_unknown=sum(e["seed_unknown"] for e in phases),
                seed_reused=sum(e["seed_reused"] for e in phases),
                seed_resolved=sum(e["seed_resolved"] for e in phases))


def aggregate(events):
    by=collections.defaultdict(list)
    for e in events:
        by[e["event"]].append(e)
    windows=by["window"]
    if len({e["source"] for e in windows})!=len(windows) or len({e["kind"] for e in windows})>1 or (len(windows)>1 and any(e["source"]==0 for e in windows)):
        raise ValueError("duplicate")
    kind=windows[0]["kind"] if windows else next((r["kind"] for r in by["reserved"]),NA)
    rows=by["attempt"]
    seen=set()
    for row in rows:
        key=row.get("source",row["node"]),row["ordinal"]
        if key in seen:
            raise ValueError("duplicate attempt")
        seen.add(key)
    starts=[e["start"] for e in windows]
    start=min(starts,default=0)
    end=max([e["end"] for e in rows]+[start])
    seconds=end-start
    ack=[e for e in rows if e["outcome"]=="ACK"]
    voters=sorted({e["node"] for e in by["connect"]})
    counts=[sum(e["node"]==i for e in ack) for i in voters]
    gaps={}
    for i in voters:
        boundaries=[start]+sorted(e["end"] for e in ack if e["node"]==i)+[end]
        gaps[i]=max(b-a for a,b in zip(boundaries,boundaries[1:]))
    perf=dict(workload=kind,clients=sum(e["clients"] for e in windows),attempts=len(rows),seconds=seconds,ack=len(ack),
              late=sum(e["late"] for e in rows),ack_per_s=len(ack)/seconds if seconds>0 else NA,
              attempts_per_s=len(rows)/seconds if seconds>0 else NA,
              jain=sum(counts)**2/(len(counts)*sum(n*n for n in counts)) if sum(counts) else NA,
              unknown=sum(e["outcome"]=="UNRESOLVED" for e in rows),
              agreed_commits_per_s=NA,proposals_per_commit=NA)
    missing=0
    if windows and all(w.get("attempts") for w in windows):
        expected={w["source"]:w["attempts"] for w in windows}
        for source,ordinal in seen:
            if source not in expected or not 0<=ordinal<expected[source]:
                raise ValueError("attempt outside window")
        missing=sum(expected.values())-len(rows)
    perf["missing_results"]=missing if windows and all(w.get("attempts") for w in windows) else NA
    snapshots=collections.defaultdict(list)
    sections=collections.defaultdict(dict)
    for e in events:
        if e["event"]=="sample":
            snapshots[e["source"]].append(e["snapshot"])
        elif e["event"] in ("preflight","inspect","network","storage","profile"):
            sections[e["event"]][e["source"]]=e["data"]
    resources={k:counters(v) for k,v in snapshots.items() if len(v)>1}
    # Конец общей серии фиксируется после остановки всех генераторов до сверки.
    closing={}
    for e in by["verify"]:
        final=e["data"]["snapshot"]
        k=e["source"]
        if final["time"]>=end and k in snapshots and k not in closing:
            closing[k]=counters([snapshots[k][0],final])
    totals=[v["commits"] for v in closing.values()]
    starts_ok=all(snapshots[k][0]["time"]<=start for k in snapshots)
    perf["applied_commits"]=NA
    checks=reconcile(events,kind)
    complete=bool(windows) and not missing and len(by["finish"])==len(windows) and not any(
        e["status"] in ("BLOCKED","FAIL","PARTIAL","INTERRUPTED") and e["action"] in ("smoke","run")
        for e in by["result"])
    # Запоздалая сверка после чужой серии не позволяет приписать её решения текущей.
    consistent=(complete and set(closing)=={1,2,3} and starts_ok and len(set(totals))==1
                and totals[0]==len(ack) and not checks["unknown"] and not checks["pending"]
                and checks["scope"]=="THREE_SQL_VIEWS" and all(checks["matches_ack"].values()))
    if consistent and seconds>0 and kind in ("insert","conflict-insert","multi"):
        perf["applied_commits"]=totals[0]
        perf["agreed_commits_per_s"]=totals[0]/seconds
        proposals=[v[k] for v in closing.values() for k in ("proposals","forwarded")]
        if totals[0] and set(closing)=={1,2,3} and NA not in proposals:
            perf["proposals_per_commit"]=sum(proposals)/totals[0]
    perf["start_skew_s"]=max(starts)-min(starts) if starts else NA
    perf["ack_in_window"]=sum(not e["late"] for e in ack)
    finished={e["source"]:e["time"] for e in by["finish"]}
    if complete and len({(w["start"],w["seconds"]) for w in windows})==1 and all(not w["attempts"] and not w["target"] and
                        finished.get(w["source"],0)>=w["start"]+w["seconds"] for w in windows):
        perf["fixed_ack_per_s"]=perf["ack_in_window"]/max(w["seconds"] for w in windows)
    reasons=collections.Counter(e["code"] for e in rows)
    incomplete=bool(missing) or not windows or len(by["finish"])!=len(windows) or any(e["status"] in ("BLOCKED","FAIL","PARTIAL","INTERRUPTED") for e in by["result"])
    unavailable=any(v==NA for v in checks["outcome_lookup"]) or any(
        NA in item.values() for item in checks["drain"].values())
    caution=incomplete or checks["scope"]=="PARTIAL" or checks["unknown"] or checks["pending"] or unavailable
    checks["verification"]=("VERIFICATION_FAILURE" if checks["errors"] else
        "CROSS_VOTER_PENDING" if checks["scope"]=="PARTIAL" else
        "RECONCILIATION_MISMATCH" if False in checks["matches_ack"].values() else
        "AUTHORITATIVE_UNAVAILABLE" if unavailable else "PENDING" if checks["pending"] or checks["unknown"] else "MATCH")
    perf["assessment"]="WARNING" if caution else "PASS"
    if checks["errors"] or (False in checks["matches_ack"].values() and checks["scope"]!="PARTIAL"):
        perf["assessment"]="FAIL"
    perf.update(preparation(events))
    perf["success_rate"]=len(ack)/len(rows) if rows else NA
    perf["minimum_ack_ms"]=min((e["total_ms"] for e in ack),default=NA)
    perf["minimum_commit_ms"]=min((e["commit_ms"] for e in ack),default=NA)
    return dict(summary=perf,preparation=by["preparation"],through_verification=closing,
                preparation_errors=by["prepare_error"]+[r for r in by["seed"] if r["outcome"]!="ACK"],
                observed_seeds=by["seed_observed"],drain=by["drain"],
                refusal_reasons=collections.Counter(r.get("refusal_reason","other") for r in rows if r["code"]=="57P03"),ack_by_node=dict(zip(voters,counts)),max_gap_s=gaps,sqlstate=reasons,
                latency_ms={k:stats([r[k] for r in rows+by["connect"] if r.get(k,NA)!=NA]) for k in ("connect_ms","begin_ms","sql_ms","commit_ms","total_ms","lag_ms")},
                resources=resources,reconciliation=checks,environment=sections,
                outcomes=by["result"],
                partial=incomplete,
                limitations="Снимки относятся к узлу целиком. ACK измерен у клиента. Сверка строк не доказывает исход UNKNOWN. Перцентили серверных стадий ограничены верхом корзины. Пропуски не заменены нулём.")


def report(root,a,out):
    events=[]
    if a.inputs:
        for path in a.inputs:
            events.extend(json.loads(line) for line in unpack(path).splitlines())
    else:
        events=list(records(root))
    if not events or any(e["run"]!=a.run_id for e in events):
        raise ValueError("run")
    result=aggregate(sorted(events,key=lambda e:e["stamp"]))
    (out/"report.json").write_text(json.dumps(result,ensure_ascii=False,indent=2))
    with (out/"report.csv").open("x") as f:
        writer=csv.DictWriter(f,fieldnames=result["summary"])
        writer.writeheader()
        writer.writerow(result["summary"])
    with (out/"report.md").open("x") as f:
        print("# Измерения MMDB",a.run_id,"\n",result["limitations"],file=f)
        info=result["summary"]
        print("\n|Клиенты|Попытки|ACK|ACK/с|UNKNOWN|Jain ACK|\n|---:|---:|---:|---:|---:|---:|",file=f)
        print("|{clients}|{attempts}|{ack}|{ack_per_s}|{unknown}|{jain}|".format(**info),file=f)
        print("\n### Сеть, мс\n\n|Откуда|Куда|RTT p50|RTT p95|TCP p50|TLS p50|observe p50|\n|---|---|---|---|---|---|---|",file=f)
        for src,targets in result["environment"].get("network",{}).items():
            for dst,v in targets.items():
                values=[v[metric][q] if v[metric]!=NA else NA for metric,q in (("rtt_ms","p50"),("rtt_ms","p95"),("connect_ms","p50"),("tls_ms","p50"),("observe_ms","p50"))]
                print("",src,dst,*values,"",sep="|",file=f)
        for key,title in [("summary","Нагрузка и пропускная способность"),("preparation","Подготовка по генераторам"),("preparation_errors","Отказы и UNKNOWN подготовки"),("observed_seeds","Подтверждённые строки после неопределённости"),("refusal_reasons","Причины 57P03 в измеряемом окне"),("ack_by_node","Подтверждения по узлам"),("max_gap_s","Максимальная пауза без ACK, с"),("sqlstate","Коды SQLSTATE"),("latency_ms","Клиентские задержки, мс"),("reconciliation","Сверка и UNKNOWN"),("resources","Серверные стадии и ресурсы"),("through_verification","Счётчики до сверки"),("environment","Окружение, диски и сеть"),("outcomes","Результаты команд"),("partial","Неполные измерения или отказы")]:
            print("\n##",title,"\n\n```json\n",json.dumps(result[key],ensure_ascii=False,indent=2),"\n```",file=f)
    return result["summary"]


def compare(paths,out):
    """Отдельная строка на общий запуск. Несопоставимые серии не объединяются."""
    groups=collections.defaultdict(list)
    for path in paths:
        items=[json.loads(line) for line in unpack(path).splitlines()]
        ids={item["run"] for item in items}
        if len(ids)!=1 or not re.fullmatch("[a-zA-Z0-9_][a-zA-Z0-9_-]{0,47}",items[0]["run"]):
            raise ValueError("run")
        groups[items[0]["run"]].extend(items)
    rows=[]
    for run,events in groups.items():
        result=aggregate(sorted(events,key=lambda e:e["stamp"]))
        row=dict(run=run,**result["summary"])
        if row["workload"] not in ("select","insert","update","delete","multi","mixed","conflict-update","conflict-insert"):
            continue
        for key in ("total_ms","commit_ms","lag_ms"):
            for pct in ("minimum","p50","p95","p99","maximum"):
                obs=result["latency_ms"][key]
                row[key+"_"+pct]=obs[pct] if obs!=NA else NA
        for code in ("57P03","55P03","40001","40003","08006","57P01"):
            row[code]=result["sqlstate"][code]
        rows.append(row)
    if not rows:
        raise ValueError("run")
    rows.sort(key=lambda r:(r["workload"],r["clients"],r["run"]))
    (out/"comparison.json").write_text(json.dumps(rows,ensure_ascii=False,indent=2))
    with (out/"comparison.csv").open("x") as f:
        writer=csv.DictWriter(f,fieldnames=sorted({key for row in rows for key in row}))
        writer.writeheader()
        writer.writerows(rows)
    with (out/"comparison.md").open("x") as f:
        print("# Серии по числу клиентов\n\nПроверьте одинаковые профиль, топологию, роль лидера и продолжительность.\n",file=f)
        print("|Серия|Нагрузка|Клиенты|ACK/с|COMMIT p50, мс|Попытка p95, мс|UNKNOWN|Статус|\n|---|---|---:|---:|---:|---:|---:|---|",file=f)
        for row in rows:
            print("|{run}|{workload}|{clients}|{ack_per_s}|{commit_ms_p50}|{total_ms_p95}|{unknown}|{assessment}|".format(**row),file=f)
    return dict(series=len(rows))
