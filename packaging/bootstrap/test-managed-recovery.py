#!/usr/bin/env python3
"""Проверки семантики read-only ожидания согласованного recovery."""
import unittest
import membership
import subprocess
from unittest.mock import patch
from types import SimpleNamespace
import managed_recovery as recovery


class AllocationResponse(unittest.TestCase):
    def test_exact_resume_without_replay(self):
        for error in (RuntimeError("unknown_command_outcome"), subprocess.TimeoutExpired("secret", 30)):
            with patch.object(membership, "local_admin", side_effect=[error, {"Lease": {"ID": "requested"}}]) as admin:
                membership.allocate_replacement(None, 3, "requested", "endpoint", "fingerprint", 3)
                self.assertEqual([c.args[1] for c in admin.call_args_list], ["replacement-allocate", "replacement-status"])

    def test_unconfirmed_allocation(self):
        for response, code in (({}, "lease_absent"), ({"Lease": {"ID": "secret"}}, "other_operation"),
                               (RuntimeError("secret"), "status_unavailable")):
            with patch.object(membership, "local_admin", side_effect=[RuntimeError("secret: insufficient_healthy_participants"), response]) as admin:
                with self.assertRaisesRegex(RuntimeError, "insufficient_healthy_participants, " + code) as result:
                    membership.allocate_replacement(None, 3, "requested", "endpoint", "fingerprint", 3)
                self.assertNotIn("secret", str(result.exception))
                self.assertEqual(admin.call_count, 2)


class RecoveryWait(unittest.TestCase):
    def setUp(self):
        self.origin = dict(Member=2, Epoch=4, Generation="pg")
        self.stop = dict(Runtime=10, Postmaster=20)
        self.initial = dict(State="RECOVERING", Origin=self.origin, Authority=self.stop,
                            Lease=dict(ID="recovery", RestartClose=True, Stop=self.stop, Target=self.origin),
                            Allocations=[dict(Token=dict(Allocation=123))], QuorumAvailable=True)
        self.agent = SimpleNamespace()

    def status(self, **changes):
        return dict(State="NONE", Origin=self.origin, Authority=dict(Runtime=11, Postmaster=21),
                    Lease=None, Allocations=[], QuorumAvailable=True, ApplicableReady=True, **changes)

    def test_completion_requires_new_postmaster_ready_and_no_lease(self):
        old = self.status(); old["Authority"] = dict(Runtime=11, Postmaster=20)
        not_ready = self.status(); not_ready["ApplicableReady"] = False
        pending = self.status(); pending["Lease"] = self.initial["Lease"]
        with patch.object(recovery, "local_admin", side_effect=[old, not_ready, pending, self.status()]) as admin, patch.object(recovery.time, "sleep"):
            result, code = recovery.wait_completion(self.agent, 2, self.initial, self.initial, 10)
        self.assertEqual((code,result["state"],result["operation_id"]),(0,"COMPLETED","recovery"))
        self.assertEqual(admin.call_count,4)
        self.assertTrue(all(call.args[1] == "recovery-status" for call in admin.call_args_list))

    def test_timeout_preserves_operation(self):
        with patch.object(recovery, "local_admin", return_value=self.initial), patch.object(recovery.time, "sleep"), patch.object(recovery.time, "monotonic", side_effect=[0,0,1,2]):
            result, code = recovery.wait_completion(self.agent,2,self.initial,self.initial,2)
        self.assertEqual((code,result["state"],result["operation_id"]),(5,"WAIT_TIMEOUT","recovery"))
        self.assertEqual(result["unresolved_closures"],1)

    def test_retry_evidence_no_restart(self):
        initial=dict(self.initial, State="RETRY_PENDING", Lease=None)
        completed=self.status();completed["Authority"]=self.stop
        with patch.object(recovery,"local_admin",return_value=completed):
            result,code=recovery.wait_completion(self.agent,2,initial,initial,10)
        self.assertEqual((code,result["state"]),(0,"COMPLETED"))

if __name__ == "__main__": unittest.main()
