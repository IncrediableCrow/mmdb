#!/usr/bin/env python3
"""Проверка exact reconciliation отчётов native fixture."""
import hashlib
import importlib.util
import json
from pathlib import Path
import struct
import sys
import tempfile
from types import SimpleNamespace
import unittest
import uuid

spec=importlib.util.spec_from_file_location('native',Path(__file__).with_name('native-qualification.py'))
native=importlib.util.module_from_spec(spec);spec.loader.exec_module(native)
helper=Path(__file__).resolve().parents[2]/'tests/integration'
if not (helper/'reconcile.py').exists():helper=Path(__file__).resolve().parents[2]/'experiments/transaction-semantics/native'
sys.path.insert(0,str(helper));import reconcile


class NativeReconciliation(unittest.TestCase):
    def test_ssh_optional(self):
        from unittest.mock import patch
        with patch.object(native.shutil, "which", return_value="/usr/bin/ssh"), patch.object(native, "run", return_value=SimpleNamespace(stdout="running", returncode=0)), patch.object(Path, "read_text", side_effect=lambda *a: next(lines)), patch.object(Path, "is_file", return_value=True), patch.object(Path, "exists", return_value=True), patch.object(native.platform,"machine",return_value="x86_64"):
            lines = iter(['ID=ol\nVERSION_ID=10', 'systemd']*2)
            self.assertTrue(native.preflight()["applicable"])
            self.assertFalse(native.preflight(True)["applicable"])

    def test_exact_effect_and_reject_mismatch(self):
        token=str(uuid.uuid4()); owner=dict(Member=2,Epoch=1,Generation='pg-2'); tx='a'*64
        header=b'MWS\x01'+tx.encode()+struct.pack('>5Q',3,2,1,800,2)+bytes([4])+b'pg-2'+struct.pack('>H',1)
        fingerprint=hashlib.sha256(header+b'\x01'+reconcile.SCHEMA+b'\x01'+reconcile.row_bytes(100,2,token)).digest()
        row=dict(ID=tx,Decision='COMMIT',DecisionIndex=5,FullTransactionID=800,Fingerprint=list(fingerprint),Grant=dict(Origin=owner),SplitFloor=dict(CaptureGrant=3,ExecutionFloor=2),Sequence=3,Released=True)
        with tempfile.TemporaryDirectory() as work:
            root=Path(work); reports=[]
            for i in (1,2,3):
                path=root/f'authority-{i}.json';path.write_text(json.dumps(dict(member=i,cluster='test',baseline=2,release=3,decisions=[row],rows=[f'100|2|{token}'],open_allocations=0,lease=None,pins=0)));reports.append(path)
            attempts=root/'attempts.json';attempts.write_text(json.dumps(dict(attempts=[dict(key=100,member=2,token=token,classification='ack')])))
            args=SimpleNamespace(authority_reports=reports,attempt_reports=[attempts])
            self.assertEqual(native.compare(args)['agreed_commits'],1)
            changed=json.loads(reports[-1].read_text());changed['rows']=[];reports[-1].write_text(json.dumps(changed))
            with self.assertRaises(AssertionError):native.compare(args)

if __name__=='__main__':unittest.main()
