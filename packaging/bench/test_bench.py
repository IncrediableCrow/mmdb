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


if __name__=="__main__":
    unittest.main()
