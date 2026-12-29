"""Проверки, не требующие сервера, root или внешней сети."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
import infra
import loadgen
import reports


class Bench(unittest.TestCase):
    def test_retention_export(self):
        def sample(n):
            key='mmdb_transaction_stage_duration_seconds_'
            suffix='{stage="checkpoint_validation"}'
            return dict(cpu="cpu 0 0 0 1",service=infra.NA,disks_sectors={},free=0,tcp_retrans=0,
                        runtime_rss_kib=0,metrics={key+"count"+suffix:n,key+"sum"+suffix:n/4,
                        'mmdb_maintenance_events_total{reason="delta_reclose"}':n})
        result=reports.counters([sample(1),sample(3)])
        self.assertEqual(result['stages']['checkpoint_validation']['mean_ms'],250)
        self.assertEqual(result['stages']['retention_soft_gate'],infra.NA)
        self.assertEqual(result['deltas']['mmdb_maintenance_events_total{reason="delta_reclose"}'],2)
        self.assertEqual(len(infra.PACKAGES['0.1.0-0.22.p13.el10']),64)

    def test_retention_export(self):
        def sample(n):
            key='mmdb_transaction_stage_duration_seconds_'
            suffix='{stage="checkpoint_validation"}'
            return dict(cpu="cpu 0 0 0 1",service=infra.NA,disks_sectors={},free=0,tcp_retrans=0,
                        runtime_rss_kib=0,metrics={key+"count"+suffix:n,key+"sum"+suffix:n/4,
                        'mmdb_maintenance_events_total{reason="delta_reclose"}':n})
        result=reports.counters([sample(1),sample(3)])
        self.assertEqual(result['stages']['checkpoint_validation']['mean_ms'],250)
        self.assertEqual(result['stages']['retention_soft_gate'],infra.NA)
        self.assertEqual(result['deltas']['mmdb_maintenance_events_total{reason="delta_reclose"}'],2)
        self.assertEqual(len(infra.PACKAGES['0.1.0-0.22.p13.el10']),64)

    def test_trace_fields(self):
        log=self.root/"runtime"
        log.write_text(json.dumps(dict(msg="backend_boundary",member=1,event=dict(
            Stage="completion_ipc",Event="ack",PID=50,Allocation=5,XID=77,
            StageUS=33,Lost=1,SQL="SECRET",Position="SECRET")))+"\n"+
            '{"msg":"SECRET"}\n'+ '{"msg":"completion_applied","voter":2,"operation":"receipt"}\n')
        p=self.cli("trace","--inputs",str(log),"--node","1","--run-id","test")
        self.assertEqual(p.returncode,0,p.stderr)
        self.assertEqual(json.loads(p.stdout)["result"]["written"],1)
        raw=next(self.dst.rglob("path.jsonl")).read_text()
        self.assertNotIn("SECRET",raw)
        self.assertEqual(json.loads(raw)["StageUS"],33)

    def test_partial_or_duplicate_generator(self):
        w=dict(event="window",source=1,kind="insert",clients=1,start=1,
               attempts=3,seconds=60,target=None)
        a=dict(event="attempt",source=1,node=1,ordinal=0,outcome="ACK",stage="commit",
               offset=1,code="00000",late=False,end=2,total_ms=2,sql_ms=1,commit_ms=1)
        self.assertEqual(reports.aggregate([w,a])["summary"]["missing_results"],2)
        self.assertRaises(ValueError,reports.aggregate,[w,a,a])
        self.assertRaises(ValueError,reports.aggregate,[w,dict(a,ordinal=3)])
        windows=[dict(w,source=i,attempts=None,start=i) for i in [1,2]]
        finishes=[dict(event="finish",source=i,time=100) for i in [1,2]]
        self.assertNotIn("fixed_ack_per_s",reports.aggregate(windows+finishes+[a])["summary"])

    def test_closure_both_domains(self):
        import pathtrace
        d=dict(msg="p12_command",stage="applied",phase="close",voter=1,owner=1,index=9,allocation=6,rejection="")
        for domain in (1,2):
            self.assertEqual(pathtrace.project(dict(d,execution=domain),1)["execution"],domain)
        for domain in (0,True,3):
            self.assertIsNone(pathtrace.project(dict(d,execution=domain),1))
        self.assertIsNone(pathtrace.project(dict(d,execution=1,rejection="stale_execution"),1))

    def test_trace_caps(self):
        import pathtrace
        log=self.root/"runtime"
        log.write_text("x"*17000+'\n'+('{"msg":"completion_applied","operation":"receipt","sequence":5}\n'*4))
        with patch.object(pathtrace,"MAX_ROWS",2):
            r=pathtrace.capture(log,self.root,1)
        self.assertEqual((r["written"],r["invalid"],r["dropped"]),(2,1,2))
        link=self.root/"link"
        link.symlink_to(log)
        self.assertRaises(ValueError,pathtrace.capture,link,self.root,1)

    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.dst=self.root/"out"

    def cli(self,*args,env=None):
        return subprocess.run([sys.executable,"-B",str(Path(__file__).parent),*args,"--out",str(self.dst),"--json"],
                              env=env,capture_output=True,timeout=30)

    def test_bad_arguments(self):
        for args in (["run"],["run","--isolated","--rate","nan"],["verify","--run-id","../x"],
                     ["storage","--samples","1001"],["run","--isolated","--attempts","0"],
                     ["run","--isolated","--duration","3","--attempts","2"]):
            self.assertEqual(self.cli(*args).returncode,2)

    def test_retention_runtime_inspection(self):
        def command(*args,**kwargs):
            return "42" if args[:2]==("systemctl","show") else ""

        for version,mode,expected in [(20,"batch","BLOCKED"),(21,"batch","BLOCKED"),
                                      (22,"batch","PASS"),(22,"invalid-secret","BLOCKED")]:
            active=self.dst/f"0.1.0-0.{version}.p13.el10"
            env=f"MMDB_CHECKPOINT_VALIDATION={mode}\0MMDB_RETENTION_RECHECK=event\0"
            with self.subTest(version=version,mode=mode), patch.multiple(
                    infra,ACTIVE=active,command=command,system=lambda:{},
                    read=lambda path:env if str(path)=="/proc/42/environ" else ""):
                data=infra.inspect(SimpleNamespace(no_ssh=False,rpm=None),None)
                self.assertEqual(data["checks"]["checkpoint_validation"],expected)
                self.assertEqual(data["checks"]["retention_recheck"],"PASS" if version==22 else "BLOCKED")
                self.assertNotIn("invalid-secret",json.dumps(data))

    def test_packages(self):
        old,new=(infra.PACKAGES[f"0.1.0-0.{v}.p13.el10"] for v in (20,21))
        self.assertNotEqual(old,new)
        self.assertNotIn(infra.PACKAGES["0.1.0-0.22.p13.el10"],(old,new))
        self.assertIsNone(infra.PACKAGES.get("0.1.0-0.23.p13.el10"))
        self.assertNotIn("MMDB_COMPLETION_WAKE",infra.profile("C"))

    def test_profile(self):
        self.assertEqual(infra.profile("A"),{})
        self.assertEqual(infra.profile("C")["MMDB_CONSENSUS_MODE"],"both")
        self.assertEqual(infra.profile("B")["MMDB_P12_COMPLETION_REUSE"],"0")
        self.assertEqual(infra.profile("D")["MMDB_COMPLETION_MODE"],"legacy")
        self.assertEqual(infra.profile("E")["MMDB_COMPLETION_MODE"],"both")

    def test_metrics(self):
        self.assertEqual(infra.stats([]),infra.NA)
        self.assertEqual(infra.stats(range(100))["p95"],94)
        self.assertEqual(infra.stats([1])["maximum"],1)

    def test_range(self):
        lo,hi=loadgen.interval("new")
        self.assertLess(hi,2**63)
        self.assertGreater(lo,0)
        self.assertNotEqual(lo,loadgen.interval("other")[0])
        self.assertEqual(hi-lo+1,loadgen.WIDTH)

    def test_no_retry(self):
        class Fake:
            db=True
            calls=[]
            def query(self,s):
                self.calls.append(s)
                if s=="COMMIT":
                    raise loadgen.SqlError("TRANSPORT")
                return ("BEGIN" if s=="BEGIN" else "INSERT 0 1"),[]
            def close(self):
                self.db=None
        client=Fake()
        event={}
        loadgen.transaction(client,["INSERT"],event)
        self.assertEqual(client.calls,["BEGIN","INSERT","COMMIT"])
        self.assertEqual(event["outcome"],"UNRESOLVED")

    def test_pki_and_creds(self):
        c=dict(state_root=str(self.root),bootstrap_peers={"127.0.0."+str(i):"127.0.0."+str(i) for i in [1,2,3]},
               pki_root=str(self.root/"missing"),password="SENSITIVE")
        path=self.root/"conf"
        path.write_text(json.dumps(c))
        r=self.cli("preflight","--conf",str(path),"--node","1",env=dict(os.environ,PATH="",PGPASSWORD="SENSITIVE"))
        self.assertEqual(r.returncode,3)
        self.assertNotIn(b"SENSITIVE",r.stdout+r.stderr)
        checks=json.loads(r.stdout)["result"]["checks"]
        self.assertEqual(checks["deps"],"BLOCKED")
        self.assertEqual(checks["pki_files"],"BLOCKED")
        self.assertEqual(checks["ssh_absent"],"NOT_APPLICABLE")

    def test_reject_external_credentials(self):
        path=self.root/"list"
        path.write_text('["x","y","host=x password=bad"]')
        with self.assertRaises(ValueError):
            loadgen.endpoints(SimpleNamespace(external=path),None)

    def test_storage(self):
        state=self.root/"runtime/state"
        for k in ("data","raft","outcome-archive"):
            (state/"1"/k).mkdir(parents=True)
        args=SimpleNamespace(samples=2,scratch=state/"1/data")
        c=dict(node=1,state=state)
        with self.assertRaises(ValueError):
            infra.storage(args,c)
        args.scratch=self.root/"scratch"
        args.scratch.mkdir()
        (args.scratch/"marker").touch()
        with self.assertRaises(ValueError):
            infra.storage(args,c)
        (args.scratch/"marker").unlink()
        with patch.object(infra,"ACTIVE",self.root),patch.object(shutil,"which",return_value=None):
            data=infra.storage(args,c)
        self.assertEqual(len(data["covers"]),3)
        self.assertEqual(data["fsync_4KiB_ms"]["n"],2)
        self.assertFalse(any(args.scratch.iterdir()))

    def test_interrupted_not_attributed(self):
        def snap(n):
            return dict(time=n,cpu="cpu 1 1 1 1",tcp_retrans=0,free=100,disks_sectors={},
                        service=infra.NA,runtime_rss_kib=0,metrics={'mmdb_transaction_decisions_total{decision="commit"}':n})
        events=[dict(event="window",source=1,kind="insert",clients=1,start=1,attempts=None,target=None,seconds=60),
                dict(event="attempt",node=1,ordinal=0,outcome="UNRESOLVED",offset=1,stage="commit",code="40003",late=False,end=2),
                dict(event="sample",source=1,snapshot=snap(0)),
                dict(event="verify",source=1,data=dict(authority=infra.NA,snapshot=snap(18),
                     rows={"1":dict(effects=[[1,1]],foreign=0,duplicates=0)}))]
        result=reports.aggregate(events)
        self.assertEqual(result["summary"]["applied_commits"],infra.NA)
        self.assertNotIn("fixed_ack_per_s",result["summary"])
        self.assertTrue(result["partial"])

    def test_permission_export(self):
        for kind in ("profile","preflight","inspect"):
            for status in ("PASS","BLOCKED"):
                for name in ("node.key","node_key_permissions"):
                    evt=dict(event=kind,data={"checks":{name:status,"node.crt":"PASS"}})
                    encoded=reports.export_record(evt,5)
                    self.assertIn(name,evt["data"]["checks"])
                    self.assertEqual(json.loads(encoded)["data"]["checks"],
                                     {"node_key_permissions":status,"node.crt":"PASS"})
        self.assertIn(b"nodeXkey",reports.export_record({"event":"result","nodeXkey":"x"},1))

    def test_private_context(self):
        for evt in [{"event":"profile","data":{"checks":x}} for x in (
            {"node.key":None},{"node.key":"private"},{"node.key":["PASS"]},
            {"node.key":"PASS","node_key_permissions":"PASS"},{"node_key_permissions":"KEY"},
            {"node.key":"PASS","secret":"SECRET"})]+[
            {"event":"result","data":{"checks":{"node.key":"PASS"}}},
            {"event":"inspect","node.key":"PASS"},
            {"event":"sample","data":{"field":"-----BEGIN PRIVATE KEY-----"}},
            {"event":"preflight","data":{"checks":{"NODE.KEY":"PASS"}}}]:
            with self.assertRaises(reports.CollectError):
                reports.export_record(evt,1)

    @unittest.skipUnless(shutil.which("zstd"),"нет zstd")
    def test_collect_cli(self):
        folder=self.dst/"again"/("a"*32)
        folder.mkdir(parents=True)
        for p in (self.dst,folder.parent):
            p.chmod(0o700)
        f=folder/"events.jsonl"
        events=[dict(run="again",event="profile",data={"checks":{"node.key":"PASS"}}),
                dict(run="again",event="intent",offset=1),dict(run="again",event="prepare_error")]
        f.write_text("".join(json.dumps(e)+"\n" for e in events))
        original=f.read_bytes()
        for _ in range(2):
            p=self.cli("collect","--run-id","again")
            self.assertEqual(p.returncode,0,p.stdout)
            self.assertIn(b"node_key_permissions",reports.unpack(Path(json.loads(p.stdout)["result"]["archive"])))
            self.assertEqual(f.read_bytes(),original)
        f.write_bytes(original+b'{"event":"sample","run":"again","payload":"DO_NOT_PRINT"}\n')
        p=self.cli("collect","--run-id","again")
        self.assertEqual(p.returncode,3)
        self.assertNotIn(b"DO_NOT_PRINT",p.stdout+p.stderr)
        self.assertEqual(json.loads(p.stdout)["result"],dict(reason="private",event_type="sample",line=4,field_type="restricted_field"))
        f.write_bytes(b'{"run":"again","event":"sample","secret":"123","secret":false}\n')
        self.assertRaises(reports.CollectError,list,reports.records(folder.parent))

    def test_verification_scope(self):
        a=dict(effects=[[1,1]],foreign=0,duplicates=0)
        auth=dict(sequence=1,watermark=1,active=False,maintenance=False,pins=0,outstanding=0)
        self.assertEqual(reports.verification({"1":a},auth),
                         dict(local="PASS-local",cross_voter="CROSS_VOTER_PENDING",evidence="OBSERVED"))
        self.assertEqual(reports.verification({"1":a},infra.NA)["evidence"],"AUTHORITATIVE_UNAVAILABLE")
        self.assertEqual(reports.verification({"1":dict(a,foreign=1)},auth)["local"],"VERIFICATION_FAILURE")
        self.assertEqual(reports.verification({"1":a,"2":dict(a,effects=[])},auth)["cross_voter"],"RECONCILIATION_MISMATCH")

    def test_archive_rejects_secret(self):
        job=self.root/("f"*32)
        job.mkdir()
        (job/"events.jsonl").write_text(json.dumps(dict(run=self.root.name,event="result",password="SENSITIVE"))+"\n")
        with self.assertRaises(ValueError):
            reports.pack(self.root,self.root/"bad")

    def test_repeat(self):
        path=self.root/"nodes.json"
        path.write_text('["x","y","host=x password=bad"]')
        args=("smoke","--run-id","same","--isolated","--external",str(path))
        first=self.cli(*args)
        second=self.cli(*args)
        self.assertNotEqual(json.loads(first.stdout)["directory"],json.loads(second.stdout)["directory"])
        self.assertEqual(json.loads(second.stdout)["result"]["condition"],"run_id_used")

    def test_unknown_and_mismatch(self):
        e=[dict(event="attempt",node=1,ordinal=0,outcome="UNRESOLVED",offset=1,stage="commit"),
           dict(event="attempt",node=1,ordinal=1,outcome="ACK",offset=2),
           dict(event="verify",source=1,data=dict(authority=infra.NA,snapshot=dict(metrics={}),
                rows={"1":dict(effects=[],foreign=0,duplicates=0)}))]
        r=reports.reconcile(e,"insert")
        self.assertFalse(r["matches_ack"]["1"])
        self.assertEqual(r["unknown"][0]["status"],"UNRESOLVED")

    def test_dedup(self):
        with self.assertRaises(ValueError):
            reports.aggregate([dict(event="window",source=1,kind="insert")]*2)

    @unittest.skipUnless(shutil.which("zstd"),"нет zstd")
    def test_archive(self):
        job=self.root/("a"*32)
        job.mkdir()
        (job/"node.key").write_text("PRIVATE")
        (job/"events.jsonl").write_text(json.dumps(dict(run=self.root.name,event="result",stamp=1))+"\n"+'{"partial":')
        (self.root/("b"*32)).symlink_to(self.root)
        (self.root/"events.jsonl").write_text("PRIVATE")
        dest=self.root/"archive"
        reports.pack(self.root,dest)
        self.assertNotIn(b"PRIVATE",reports.unpack(dest))
        self.assertEqual(json.loads(reports.unpack(dest))["event"],"result")
        dest.write_bytes(dest.read_bytes()[:8])
        with self.assertRaises(ValueError):
            reports.unpack(dest)


class PrepareTests(unittest.TestCase):
    def setUp(self):
        self.events=[]
        self.args=SimpleNamespace(run_id="test",prepare_budget=20,start_at=None,prior={},
                                  workload="mixed",all_voters=False,ready_files=None)
        self.client=SimpleNamespace(db=True,close=lambda:None)
        self.p=loadgen.Preparation(self.args,self.events.append,[self.client],[1],lambda *_:self.client)
        self.p.pause=lambda n:None
        self.row=(20000000,1,self.p.token)

    def simulate(self,reads,writes):
        def tx(client,body,event):
            result=writes.pop(0)
            event.update(result)
        with patch.object(loadgen,"getrows",side_effect=reads),patch.object(loadgen,"transaction",side_effect=tx):
            self.p.run(1,False)

    def test_select_and_safe_retry(self):
        for stage in ("begin","sql","commit"):
            self.setUp()
            refused=dict(outcome="ERROR",code="57P03",stage=stage,pre_decide=stage=="commit")
            self.simulate([loadgen.SqlError("57P03"),[],[],[self.row]],
                          [refused,dict(outcome="ACK",code="00000")])
            self.assertEqual(self.p.counts["refusals"],2)
            self.assertEqual(self.p.counts["seed_ack"],1)
            self.assertEqual(self.p.counts["read_attempts"],4)

    def test_no_blind_retry(self):
        for code in ("57P03","40003","TRANSPORT","08006"):
            self.setUp()
            with self.assertRaises(loadgen.PrepError) as err:
                self.simulate([[]]*9,[dict(outcome="ERROR",stage="commit",code=code)])
            self.assertEqual(err.exception.details["condition"],"unresolved_seed")
            self.assertEqual(self.p.counts["seed_unknown"],1)
            self.assertEqual(sum(r["event"]=="intent" for r in self.events),1)

    def test_confirm_effect(self):
        self.simulate([[],[],[self.row],[self.row]],
                      [dict(outcome="UNRESOLVED",stage="commit",code="40003")])
        self.assertEqual(self.p.counts["seed_ack"],0)
        self.assertEqual(self.p.counts["seed_resolved"],1)

    def test_resume_ack(self):
        self.args.prior[20000000]=dict(event="seed",outcome="ACK")
        self.simulate([[self.row],[self.row]],[])
        self.assertEqual(self.p.counts["seed_reused"],1)

    def test_interrupted_intent(self):
        self.args.prior[20000000]=dict(event="intent")
        with self.assertRaises(loadgen.PrepError):
            self.simulate([[]]*9,[])
        self.assertFalse(any(e["event"]=="seed" for e in self.events))

    def test_foreign_or_modified(self):
        for row in (self.row,(20000000,1,"other"),(20000000,2,self.p.token),(20000001,1,self.p.token)):
            with self.assertRaises(loadgen.PrepError):
                self.simulate([[row]],[])

    def test_conflict_on_retry(self):
        with self.assertRaises(loadgen.PrepError) as err:
            self.simulate([[],[self.row]],[dict(outcome="ERROR",code="57P03",stage="sql")])
        self.assertEqual(err.exception.details["condition"],"unexpected_effect")

    def test_budget(self):
        self.p.end=0
        with self.assertRaises(loadgen.PrepError) as err:
            self.simulate([],[])
        self.assertEqual(err.exception.details["condition"],"budget_exhausted")

    def test_measured_unchanged(self):
        e=dict(event="attempt",node=1,ordinal=0,outcome="ERROR",stage="sql",code="57P03",late=False,
               offset=1,total_ms=2,sql_ms=1,end=2)
        seed=dict(e,event="seed",outcome="ACK",code="00000",total_ms=999)
        r=reports.aggregate([e,seed,dict(event="window",source=1,kind="mixed",clients=1,start=1,
                                           attempts=1,seconds=60,target=None)])
        self.assertEqual(r["summary"]["attempts"],1)
        self.assertEqual(r["summary"]["ack"],0)
        self.assertEqual(r["latency_ms"]["total_ms"]["maximum"],2)


    def test_exact_ready_set(self):
        self.args.all_voters=True
        self.args.prior[20000000]=dict(event="seed",outcome="ACK")
        rows=[(i*20000000,1,self.p.token) for i in (1,2,3)]
        self.simulate([[self.row],rows[:2],rows],[])
        self.assertEqual(self.p.counts["read_attempts"],3)

    def test_no_resume_after_window_or_legacy(self):
        a=SimpleNamespace(resume_prepare=True,clients=1,workload="mixed",attempts=8,
                          duration=None,rate=None,commits=None,seed_rows=None,external=None,
                          only=None,suite="baseline")
        r=dict(event="reserved",plan=loadgen.plan(a,1))
        for events in ([r,dict(event="window")],[dict(event="reserved")],[r,dict(event="attempt")]):
            with self.assertRaises(loadgen.PrepError):
                loadgen.history(a,1,events)
        self.assertEqual(loadgen.history(a,1,[r]),{})

    def test_durable_seed_journal(self):
        a=SimpleNamespace(resume_prepare=True,clients=1,workload="mixed",attempts=8,
                          duration=None,rate=None,commits=None,seed_rows=None,external=None,
                          only=None,suite="baseline")
        events=[dict(event="reserved",plan=loadgen.plan(a,1)),
                dict(event="intent",offset=20000000),
                dict(event="seed",offset=20000000,outcome="ERROR",safe_retry=True),
                dict(event="intent",offset=20000000)]
        self.assertEqual(loadgen.history(a,1,events)[20000000]["event"],"intent")
        with self.assertRaises(loadgen.PrepError):
            loadgen.history(a,2,events)

if __name__=="__main__":
    unittest.main()
