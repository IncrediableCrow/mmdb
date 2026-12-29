"""Локальные измерения без модификации runtime."""
import os
import ipaddress
import hashlib
import json
import platform
import pwd
import re
import socket
import ssl
import statistics
import subprocess
import shutil
import tempfile
import time
import urllib.request
from pathlib import Path

NA = "NOT_OBSERVED"
ACTIVE = Path("/etc/mmdb/active")
PACKAGES = {
    "0.1.0-0.22.p13.el10": "2eca0879d55ef11c6a92917753d52e0013020274edb2c32eaedea11cf0b6d340",
    "0.1.0-0.21.p13.el10": "ab89f970165da152fa0f4d9111e0a7f87dde7b2b8f756d652b9a1cefba19044c",
    "0.1.0-0.20.p13.el10": "4d170faf47fe5f51180f5454e5b6783889b1bb19fbf9c7ba189bf19a6676d632",
}
KEYS = "ADMISSION_MODE ADMISSION_QUEUE ADMISSION_MIN_MS FINALIZE_MODE INSERT_CERTIFICATION CONSENSUS_MODE P12_COMPLETION_REUSE COMPLETION_MODE".split()


def profile(name):
    values = ["event","16","400","fair","point","both" if name=="C" else "legacy",
              "1" if name in "CDE" else "0","both" if name in "CE" else "legacy"]
    return {"MMDB_"+k:v for k,v in zip(KEYS,values)} if name!="A" else {}


def read(path):
    try:
        return Path(path).read_text().strip()
    except (OSError,UnicodeError):
        return ""


def command(*args, timeout=8):
    try:
        p = subprocess.run(args,capture_output=True,timeout=timeout,stdin=subprocess.DEVNULL,
                           env=dict(os.environ,LC_ALL="C"))
        return p.stdout.decode(errors="replace").strip() if not p.returncode else ""
    except (OSError,subprocess.TimeoutExpired):
        return ""


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def stats(values):
    if not values:
        return NA
    v=sorted(values)
    return dict(n=len(v),minimum=min(v),maximum=max(v),mean=statistics.mean(v),
                **{"p"+str(i):v[(len(v)*i-1)//100] for i in (50,95,99)})


def config(a):
    c=json.loads(a.conf.read_text())
    root=Path(c["state_root"])
    internal=root/"initialization/config.json"
    d=json.loads(read(internal) or "{}")
    node=d.get("node",{}).get("member",a.node)
    if a.node and a.node!=node or node not in (1,2,3):
        raise ValueError("node")
    state=Path(d.get("state_dir",root/"state"))
    port=next((m["port"] for m in d.get("members",[]) if m["id"]==node),c.get("postgres_port",56431)+node-1)
    return dict(c,node=node,state=state,internal=internal,port=port,profile=json.loads(read(internal.with_name("complete.json")) or "{}").get("profile",NA))


def filesystems(c):
    result={}
    root=c["state"]/str(c["node"])
    for k in ("data","raft","outcome-archive"):
        path=root/k
        if not path.is_dir():
            result[k]=NA
            continue
        st=os.statvfs(path)
        fields=command("findmnt","-n","-T",str(path),"-o","FSTYPE,OPTIONS,MAJ:MIN").split()
        fs=fields[0] if fields else NA
        opts=fields[1].split(",") if len(fields)>1 else []
        result[k]=dict(fs=fs,device=fields[-1] if fields else NA,
                       options=sorted(set(opts)&set("ro rw noatime nodiratime nosuid nodev relatime sync dirsync nobarrier discard noexec".split())),
                       host_mount_hint=fs in ("virtiofs","9p","fuse","overlay","nfs","nfs4"),
                       free=st.f_bavail*st.f_frsize,inodes=st.f_favail)
    return result


def system():
    cg=Path("/sys/fs/cgroup")
    path=next((v[3:] for v in read("/proc/self/cgroup").splitlines() if v.startswith("0::")),"/")
    if ".." not in path and (cg/path.lstrip("/")/"cpu.max").exists():
        cg=cg/path.lstrip("/")
    service=command("systemctl","show","mmdb","-p","ControlGroup","--value")
    def limits(base):
        return {k:read(base/k) or NA for k in "cpu.max cpuset.cpus.effective cpu.stat memory.max memory.current memory.swap.max memory.swap.current".split()}
    snmp=[x.split() for x in read("/proc/net/snmp").splitlines() if x.startswith("Tcp:")]
    mem={x.split(":")[0]:int(x.split()[1]) for x in read("/proc/meminfo").splitlines()
         if x.startswith(("MemTotal:","MemAvailable:","SwapTotal:","SwapFree:"))}
    disks={r[0]+":"+r[1]:[int(r[5]),int(r[9])] for r in map(str.split,read("/proc/diskstats").splitlines()) if len(r)>10 and not r[2].startswith(("loop","ram"))}
    return dict(time=time.time(),load=os.getloadavg(),memory_kib=mem,disks_sectors=disks,
                cpu=read("/proc/stat").splitlines()[0],limits=limits(cg),
                service=limits(Path("/sys/fs/cgroup")/service.lstrip("/")) if service else NA,
                tcp_retrans=int(dict(zip(*snmp))["RetransSegs"]) if len(snmp)==2 else NA)


def sample(c):
    data=system()
    pid=command("systemctl","show","mmdb","-p","MainPID","--value")
    data["runtime_rss_kib"]=next((int(x.split()[1]) for x in read("/proc/"+pid+"/status").splitlines() if x.startswith("VmRSS:")),NA) if pid.isdigit() else NA
    data["free"]=shutil.disk_usage(c["state"]).free if c else NA
    metrics=(c or {}).get("metrics",{})
    data["metrics"]={}
    metrics=dict({"listen_address":"127.0.0.1","port":57433},**metrics)
    if metrics.get("enabled") and ipaddress.ip_address(metrics["listen_address"]).is_loopback:
        url="http://%s:%d/metrics"%(metrics["listen_address"],metrics["port"])
        class Local(urllib.request.HTTPRedirectHandler):
            def redirect_request(self,*args):
                return None
        try:
            with urllib.request.build_opener(urllib.request.ProxyHandler({}),Local).open(url,timeout=3) as f:
                for line in f.read(4<<20).decode().splitlines():
                    if re.fullmatch(r'mmdb_[a-z0-9_]+(?:\{(?:[a-z_]+="[a-zA-Z0-9._+-]+",?)*\})? [0-9.eE+-]+',line):
                        name,v=line.split()
                        if set(re.findall(r'(\w+)="',name))<=set("cause decision direction event kind phase reason result route sqlstate stage to type le".split()):
                            data["metrics"][name]=float(v)
        except (OSError,ValueError):
            data["metrics_error"]=True
    return data


def peers(c):
    p=c["bootstrap_peers"]
    nodes=sorted(p,key=ipaddress.IPv4Address)
    if len(nodes)!=3 or len(set(p.values()))!=3 or any(not re.fullmatch("[A-Za-z0-9.-]{1,253}",v) for v in p.values()):
        raise ValueError("peers")
    return nodes


def tls(c):
    d=Path(c["pki_root"])
    s=ssl.create_default_context(cafile=str(d/"ca.crt"))
    s.minimum_version=ssl.TLSVersion.TLSv1_3
    s.hostname_checks_common_name=False
    s.load_cert_chain(d/"node.crt",d/"node.key",password=lambda:"")
    return s


def inspect(a,c):
    osr=platform.freedesktop_os_release()
    virt=command("systemd-detect-virt")
    kind="unknown"
    if command("systemd-detect-virt","--container"):
        kind="container"
    elif command("systemd-detect-virt","--vm"):
        kind="vm"
    elif shutil.which("systemd-detect-virt") and read("/proc/1/comm")=="systemd":
        kind="physical_candidate"
    if any("qemu-" in read(path).lower() for path in ("/proc/1/maps","/proc/self/maps")):
        kind="emulation"
    pid=command("systemctl","show","mmdb","-p","MainPID","--value")
    env={}
    observed=False
    if pid.isdigit() and pid!="0":
        observed=bool(read("/proc/"+pid+"/environ"))
        for row in read("/proc/"+pid+"/environ").split("\0"):
            k,_,v=row.partition("=")
            if k=="MMDB_CHECKPOINT_VALIDATION":
                env[k]=v if v in ("row","batch") else "INVALID"
            elif k in ("MMDB_COMPLETION_WAKE","MMDB_RETENTION_RECHECK"):
                env[k]=v if v in ("event","off") else "INVALID"
            elif k in profile("B") or k in ("MMDB_P123_PENDING","MMDB_P12_WITNESS_WAIT","MMDB_P12_RELEASE_COORDINATION"):
                env[k]=v if re.fullmatch("legacy|fair|event|point|relation|index|closure|both|notify|second|[0-9]{1,5}",v) else "INVALID"
    provenance=json.loads(read(ACTIVE/"build-provenance.json") or "{}")
    version=command("rpm","-q","mmdb-runtime-p13")
    checks={}
    def check(key,value,bad="BLOCKED"):
        checks[key]="PASS" if value else bad
    check("ol10",osr["ID"]=="ol" and osr["VERSION_ID"].split(".")[0]=="10")
    check("x86_64",platform.machine()=="x86_64")
    check("systemd",read("/proc/1/comm")=="systemd")
    check("cgroup2",Path("/sys/fs/cgroup/cgroup.controllers").exists())
    check("clock",command("timedatectl","show","-p","NTPSynchronized","--value")=="yes","WARNING")
    check("environment",kind not in ("unknown","emulation"),"WARNING")
    active_version=ACTIVE.resolve().name
    expected=PACKAGES.get(active_version)
    check("completion_wake",env.get("MMDB_COMPLETION_WAKE","off") in
          (("off","event") if active_version in ("0.1.0-0.21.p13.el10","0.1.0-0.22.p13.el10") else ("off",)))
    scalable=active_version=="0.1.0-0.22.p13.el10"
    check("checkpoint_validation",env.get("MMDB_CHECKPOINT_VALIDATION","row") in (("row","batch") if scalable else ("row",)))
    check("retention_recheck",env.get("MMDB_RETENTION_RECHECK","off") in (("off","event") if scalable else ("off",)))
    check("runtime",bool(expected) and provenance.get("hook_abi")==5 and provenance.get("postgres_version")=="18.4")
    check("deps",all(shutil.which(x) for x in ("zstd","openssl","ip","findmnt","getent")))
    if a.no_ssh:
        check("ssh_absent",not any(shutil.which(x) for x in ("ssh","sshd","scp","sftp")))
    else:
        checks["ssh_absent"]="NOT_APPLICABLE"
    check("configuration",c)
    check("service_manager",command("systemctl","is-system-running")=="running","WARNING")
    check("openssl_runtime",bool(command("openssl","version")))
    if checks["runtime"]=="PASS":
        for key,path in (("extension_sha256","pg/lib/postgresql/mmdb.so"),("server_sha256","pg/bin/postgres"),("controller_sha256","bin/mmdbctl")):
            check(key,(ACTIVE/path).is_file() and sha(ACTIVE/path)==provenance.get(key))
    if a.rpm:
        check("rpm_sha256",sha(a.rpm)==expected)
    if c:
        check("service_env",observed,"WARNING")
        check("variant_a",env.get("MMDB_P123_PENDING")!="1")
        if c["profile"]=="multimaster":
            check("sql_passfile",(c["state"]/"client.pgpass").is_file() and (c["state"]/"client.pgpass").stat().st_mode&0o077==0)
            check("libpq",(ACTIVE/"pg/lib/libpq.so.5").is_file())
        if c["profile"]=="multimaster" and a.action=="preflight":
            check("ready",json.loads(command("mmdbctl","status","--json",timeout=20) or "{}").get("state")=="READY")
            check("metrics",bool(sample(c)["metrics"]),"WARNING")
        check("initialized",c["profile"]=="multimaster","WARNING")
        check("paths",all(v!=NA and v["free"]>67108864 and v["inodes"]>16 for v in filesystems(c).values()),"WARNING")
        try:
            hosts=peers(c)
            addr=hosts[c["node"]-1]
            local=[i["local"] for n in json.loads(command("ip","-j","-4","addr") or "[]") for i in n["addr_info"]]
            check("address",addr in local and c.get("advertised_address") in ("",None,addr) and (len([i for i in local if not i.startswith("127.")])==1 or c.get("advertised_address")==addr))
            for i,h in enumerate(hosts,1):
                name=c["bootstrap_peers"][h]
                check("dns_"+str(i),{v.split()[0] for v in command("getent","ahostsv4",name).splitlines()}=={h})
            name=c["bootstrap_peers"][addr]
            d=Path(c["pki_root"])
            check("pki_files",all((d/f).is_file() for f in ("node.crt","node.key","ca.crt")))
            tls(c)
            checks["key_pair"]="PASS"
            cert=ssl._ssl._test_decode_cert(str(d/"node.crt"))
            san=cert.get("subjectAltName",[])
            check("identity",(("DNS",name) in san or (name==addr and ("IP Address",addr) in san)) and not any(k=="URI" for k,v in san) and len({v for k,v in san if v in c["bootstrap_peers"].values()})==1)
            user=pwd.getpwnam("mmdb-preview")
            for f in ("ca.crt","node.crt","node.key"):
                st=(d/f).lstat()
                check("node_key_permissions" if f=="node.key" else f,(st.st_uid,st.st_gid,st.st_mode&0o7777)==(user.pw_uid if f=="node.key" else 0,user.pw_gid,0o600 if f=="node.key" else 0o640))
            eku=command("openssl","x509","-in",d/"node.crt","-noout","-ext","extendedKeyUsage")
            for role in ("server","client"):
                check(role,"TLS Web "+role.title()+" Authentication" in eku and command("openssl","verify","-CAfile",d/"ca.crt","-untrusted",d/"node.crt","-purpose","ssl"+role,"-verify_ip" if name==addr else "-verify_hostname",name,d/"node.crt"))
            check("valid_7d",ssl.cert_time_to_seconds(cert["notAfter"])>time.time()+604800,"WARNING")
        except (KeyError,ValueError,OSError,ssl.SSLError):
            checks["pki_or_peers"]="BLOCKED"
    versions={"postgres_version","hook_abi","extension_sha256","server_sha256"}
    return dict(checks=checks,profile=c["profile"] if c else NA,environment=kind,
                virtualization=virt or NA,os=osr["ID"],release=osr["VERSION_ID"],
                kernel=platform.release(),arch=platform.machine(),cpu_model=next((l.split(":")[1].strip() for l in read("/proc/cpuinfo").splitlines() if l.startswith("model name")),NA),
                cpus=os.cpu_count(),available=len(os.sched_getaffinity(0)),rpm=version or NA,active_version=active_version if expected else NA,verified_sha256=expected if checks.get("rpm_sha256")=="PASS" else NA,
                build={k:provenance.get(k,NA) for k in sorted(versions)},
                env=env if observed else NA,resources=system(),filesystems=filesystems(c) if c else NA)


def network(a,c):
    hosts=peers(c)
    context=tls(c)
    results={}
    for i,host in enumerate(hosts,1):
        if i==c["node"]:
            continue
        name=c["bootstrap_peers"][host]
        tcp,handshake,request=[],[],[]
        raw=command("ping","-4","-n","-c",str(a.samples),"-i","0.25","-W","1","-w","60",host,timeout=65)
        times=list(map(float,re.findall(r"time=([0-9.]+) ms",raw)))
        loss=re.search(r"([0-9.]+)% packet loss",raw)
        row=results[str(i)]=dict(rtt_ms=stats(times),loss_pct=float(loss[1]) if loss else NA,
                                  jitter_ms=statistics.pstdev(times) if times else NA)
        try:
            with socket.create_connection((host,c.get("peer_port",57431)),3):
                row["peer_tcp"]="PASS"
        except OSError:
            row["peer_tcp"]="BLOCKED"
        for _ in range(a.samples):
            try:
                begin=time.monotonic()
                with socket.create_connection((host,c.get("management_port",57432)),4) as sock:
                    start=time.monotonic()
                    tcp.append((start-begin)*1000)
                    with context.wrap_socket(sock,server_hostname=name) as conn:
                        end=time.monotonic()
                        handshake.append((end-start)*1000)
                        cert=conn.getpeercert()
                        names=[v for k,v in cert["subjectAltName"] if k in ("DNS","IP Address")]
                        if [x for x in c["bootstrap_peers"].values() if x in names]!=[name] or any(k=="URI" for k,v in cert["subjectAltName"]):
                            raise ValueError("identity")
                        row["identity_sha256"]=hashlib.sha256(conn.getpeercert(True)).hexdigest()
                        row["expires"]=cert["notAfter"]
                        start=time.monotonic()
                        conn.sendall(json.dumps(dict(nodes=hosts,lock=False,request=dict(action="observe"))).encode()+b"\n")
                        with conn.makefile("rb") as stream:
                            if json.loads(stream.readline(4096))["result"]["process_running"] is True:
                                request.append((time.monotonic()-start)*1000)
            except (OSError,ValueError,KeyError):
                continue
        row.update(connect_ms=stats(tcp),tls_ms=stats(handshake),observe_ms=stats(request),failed=a.samples-len(request))
    return results


def storage(a,c):
    root=a.scratch.resolve(strict=True)
    state=c["state"].parent.resolve()
    if not root.is_dir() or root.is_relative_to(state) or root!=a.scratch.absolute() or any((root/k).exists() for k in ("PG_VERSION","pg_wal","CURRENT")):
        raise ValueError("scratch")
    dev=root.stat().st_dev
    paths=c["state"]/str(c["node"])
    match=[k for k in ("data","raft","outcome-archive") if (paths/k).stat().st_dev==dev]
    protected=[(paths/k).resolve() for k in ("data","raft","outcome-archive","data/pg_wal")]
    if any(root.is_relative_to(path) for path in protected):
        raise ValueError("scratch")
    if any(root.iterdir()) or not match or shutil.disk_usage(root).free<(128<<20):
        raise ValueError("filesystem")
    results=dict(covers=match,pg_test_fsync=NA)
    with tempfile.TemporaryDirectory(dir=root,prefix="bench-") as tmp:
        path=Path(tmp)/"write"
        parent=os.open(tmp,os.O_DIRECTORY)
        try:
            for size in (4,8,16,64):
                data=os.urandom(size*1024)
                for mode in ("fsync","fdatasync","sync","rename_sync","dir_sync"):
                    values=[]
                    fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY|(os.O_SYNC if mode=="sync" else 0),0o600)
                    try:
                        for _ in range(a.samples):
                            t=time.perf_counter_ns()
                            if os.write(fd,data)!=len(data):
                                raise OSError("short")
                            if mode in ("rename_sync","dir_sync"):
                                old=path.stat()
                                path=path.rename(path.with_suffix("" if path.suffix else ".new"))
                                st=path.stat()
                                results.update(inode_stable=old.st_ino==st.st_ino,mode_preserved=st.st_mode==old.st_mode)
                                t=time.perf_counter_ns()
                            if mode!="sync":
                                (os.fdatasync if mode=="fdatasync" else os.fsync)(parent if mode=="dir_sync" else fd)
                            values.append((time.perf_counter_ns()-t)/1e6)
                        results[mode+"_"+str(size)+"KiB_ms"]=dict(stats(values),ops_s=len(values)*1000/sum(values))
                        n=time.time_ns()
                        os.utime(path,ns=(n,n))
                        results["mtime_error_ns"]=abs(n-path.stat().st_mtime_ns)
                        # Контроль минимального различимого шага метки времени.
                        base=n-n%1000000000
                        os.utime(path,ns=(base,base))
                        first=path.stat().st_mtime_ns
                        for tick in (1,10,100,1000,10000,100000,1000000,10000000,100000000,1000000000):
                            os.utime(path,ns=(base+tick,base+tick))
                            if path.stat().st_mtime_ns!=first:
                                results["mtime_step_ns"]=tick
                                break
                    finally:
                        os.close(fd)
                    path.unlink()
        finally:
            os.close(parent)
        pg=ACTIVE/"pg/bin/pg_test_fsync"
        if not pg.exists():
            pg=shutil.which("pg_test_fsync")
        if pg:
            raw=command(pg,"-f",Path(tmp)/"pgtest","-s","1",timeout=60)
            results["pg_test_fsync"]=re.findall(r"[0-9.]+ ops/sec",raw) or "WARNING"
    return results


def authority(c,identity):
    if not c:
        return NA
    def admin(op,*args):
        cmd=[ACTIVE/"bin/mmdbctl","cluster",op,c["internal"],*args]
        if os.getuid()==0:
            user=pwd.getpwuid(c["state"].stat().st_uid).pw_name
            cmd=["runuser","-u",user,"--",*cmd]
        return json.loads(command(*cmd,timeout=15) or "{}")
    s=admin("status")
    r={}
    if s.get("Quorum") and "Global" in s:
        g=s["Global"]
        l=g["Lifecycle"]
        r=dict(leader=s["Leader"],sequence=g["Sequence"],watermark=g["RequiredWatermark"],
               active=bool(g.get("Active")),maintenance=bool(l.get("Maintenance")),
               pins=len(l.get("Pins") or {}),outstanding=g.get("OperationalOutstanding",NA))
    if identity:
        o=admin("outcome",*identity)
        r["resolution"]=o.get("Outcome","UNRESOLVED")
        if r["resolution"]=="ABORT_CONFIRMED":
            r["abort"]="REVOKED" if o.get("Sequence",0)==0 and o.get("Reason")=="REVOKED" else "ORDERED" if o.get("Sequence") else NA
    return r or NA
