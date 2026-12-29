"""Локальная проекция JSONL runtime. Сырые сообщения никогда не копируются."""
import collections
import json
import os
import stat

MAX_ROWS=8192
MAX_INPUT=64<<20
MAX_OUTPUT=4<<20
STAGES=frozenset("""frontend admission_ipc permission read_authority exact_snapshot executor
guard_missing guard_lost snapshot_stale snapshot_ahead finalization key_capture
mws metadata_lock_check decide_ipc origin_wal_window post_commit completion_ipc marker""".split())
ADMISSION=frozenset("boundary boundary_done execute execute_done head open queue reserve reserve_done sent".split())


def numbers(d,keys):
    return {k:d[k] for k in keys.split() if type(d.get(k)) is int and 0<=d[k]<2**64}


def project(d,node):
    if not isinstance(d,dict):
        return
    msg=d.get("msg")
    voter=d.get("member",d.get("voter"))
    if voter is not None and (type(voter) is not int or voter!=node):
        return
    if msg=="backend_boundary":
        e=d.get("event")
        if not isinstance(e,dict) or not isinstance(e.get("Stage"),str) or e["Stage"] not in STAGES:
            return
        if e.get("Event") in ("begin","step","ack","error","insert"):
            return dict(source=msg,event=e["Event"],stage=e["Stage"],**numbers(e,
                "PID Postmaster BackendStart Attempt Allocation Runtime Domain Floor XID Grant Predecessor Position ElapsedUS StageUS Lost"))
    elif msg=="admission_boundary" and isinstance(d.get("stage"),str) and d["stage"] in ADMISSION:
        return dict(source=msg,stage=d["stage"],**numbers(d,"pid elapsed_us remaining_us domain allocation pending"))
    elif msg=="execution_permission_issued":
        return dict(source=msg,**numbers(d,"domain allocation runtime floor"))
    elif msg in ("split_floor_ack","split_floor_ack_delivery_failed","split_floor_finalize_granted",
                 "split_floor_completion_unconfirmed","execution_closed_after_abort"):
        return dict(source=msg,**numbers(d,"domain allocation xid grant_index elapsed_us predecessor decision_position receipts"))
    elif msg=="split_floor_decide":
        return dict(source=msg,**numbers(d,"allocation xid execution_floor predecessor sequence"))
    elif msg=="completion_applied" and d.get("operation") in ("decision","receipt","release"):
        return dict(source=msg,stage=d["operation"],**numbers(d,"index sequence count"))
    elif msg=="p12_command" and d.get("stage")=="applied" and d.get("phase")=="close" and type(d.get("execution")) is int and d["execution"] in (1,2) and d.get("rejection")=="" and type(d.get("allocation")) is int and 0<d["allocation"]<2**64:
        return dict(source="execution_close_applied",**numbers(d,"index allocation execution owner"))


def capture(path,out,node):
    totals=collections.Counter(written=0,dropped=0,invalid=0,ignored=0,bytes_in=0,bytes_out=0)
    stages=collections.defaultdict(list)
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("нужен локальный файл")
    with open(path,"rb",opener=lambda p,f:os.open(p,f|os.O_NOFOLLOW|os.O_NONBLOCK)) as src:
        if not stat.S_ISREG(os.fstat(src.fileno()).st_mode):
            raise ValueError("нужен локальный файл")
        with (out/"path.jsonl").open("xb") as dest:
            skip=False
            while totals["bytes_in"]<MAX_INPUT:
                line=src.readline(min(16384,MAX_INPUT-totals["bytes_in"]))
                if not line:
                    break
                totals["bytes_in"]+=len(line)
                previous,skip=skip,not line.endswith(b"\n")
                if previous or skip:
                    totals["invalid"]+=int(not previous)
                    continue
                try:
                    row=project(json.loads(line),node)
                except (ValueError,RecursionError):
                    totals["invalid"]+=1
                    continue
                if not row:
                    totals["ignored"]+=1
                    continue
                raw=(json.dumps(dict(node=node,**row),separators=(",",":"))+"\n").encode()
                if totals["written"]>=MAX_ROWS or totals["bytes_out"]+len(raw)>MAX_OUTPUT:
                    totals["dropped"]+=1
                    continue
                dest.write(raw)
                totals["written"]+=1
                totals["bytes_out"]+=len(raw)
                if "StageUS" in row:
                    stages[row["stage"]].append(row["StageUS"])
        truncated=bool(src.read(1))
    summary=dict(node=node,truncated=truncated,**totals,stage_us={
        k:dict(count=len(v),lower_p50=sorted(v)[(len(v)-1)//2],maximum=max(v)) for k,v in stages.items()})
    (out/"path-summary.json").write_text(json.dumps(summary,indent=2))
    return summary
