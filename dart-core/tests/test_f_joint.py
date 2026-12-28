"""Exercise actual D + E together. Synthetic authorization and quota, no desktop."""
import unittest
from unittest.mock import Mock
import test_d_handoff as d
import test_c_control as c
import test_e_review as e
from dart_core import d_wake as w

def run(terms, fault=None):
    t=d.DHandoffTests()
    u=e.EReviewTests()
    t.setUp()
    u.setUp()
    try:
        case=t.make_case()
        db=case["runtime"]
        u.clock=t.clock
        e.E.install_e_host_verifier(db,u.host_verifier,controlled_pilot=True)
        u.enable(db,d.PROJECT_ID)
        if fault=="expire":
            terms["expires_at"]=t.clock.value+100
        batch=u.freeze(db,["work"],project_id=d.PROJECT_ID,include_clauses=False,include_overall=False,opening_terms={"work": terms})
        u.approve_items(db,batch["batch_id"])
        p=t.prepare_quota_handoff(case,tag="cross")
        if fault=="restart":
            db=t.reopen(case)
            t.open_gate(db,"restart-joint")
        host=d.FakeDSHHost(t.clock,workspace=str(t.workspace))
        adapter=d.DSHHandoffAdapter(db,host,owner="isolated")
        scheduler=Mock()
        scheduler.keys.return_value=set()
        coord=w.WakeCoordinator(db,scheduler,owner="probe",adapter=adapter,
                               quota_probe=lambda row,now:t.allowed_probe_snapshot(now))
        row,=w.scan(db)
        t.set_time(p["due_at"])
        def revoke():
            auth=u.only_authorization(db,"work")
            u.revoke_authorization(db,"work",auth["authorization_id"],key="revoke")
        if fault=="revoked":
            revoke()
        if fault=="late":
            original=adapter._continue
            def intercept(*args):
                revoke()
                return original(*args)
            adapter._continue=intercept
        results=[]
        for i in range(2):
            res=coord.callback(row.key)
            results.append(res.get("result",{}).get("host_result",{}).get("status",res["status"]))
        handoff=d.D.read_handoff(db,p["handoff_id"])
        state=d.C.read_c_state(db,"work")
        auth=u.only_authorization(db,"work")
        if handoff["status"]=="continued":
            old,new=state["round"]["attempt_ids"]
            t.assertFalse(d.C.c_tool_gate(db,old)["allowed"])
            t.assertTrue(d.C.c_tool_gate(db,new)["allowed"])
            t.assertEqual(state["round"]["auto_continuations_used"],1)
            t.record_progress(case,"joint-step",key="first-joint")
            first=adapter.first_action(p["handoff_id"],progress_digest="joint-step",
                receipt=dict(receipt_id="joint",handoff_id=p["handoff_id"],
                             attempt_id=new,digest="joint-step",valid=True))
            t.assertEqual(first["status"],"started")
            t.assertTrue(db.store.read_consistent_state()["cache_matches_ledger"])
        return dict(receipts=auth["quota_resumes"],reason=handoff.get("manual_review_reason"),callbacks=results,status=handoff["status"],calls=host.counts,
                    attempts=len(db.items("activity_attempts")),remaining_ms=state["remaining_ms"],
                    next_wakes=len(w.scan(db)),used=u.only_authorization(db,"work")["used_starts"])
    finally:
        for x in [u,t]:
            x.tearDown()
            x.doCleanups()


class JointReviewTests(unittest.TestCase):
    def test_progress_and_limit_on_one_signed_opening(self):
        t = c.CControlTests()
        u = e.EReviewTests()
        for fixture in (t, u):
            fixture.setUp()
            self.addCleanup(fixture.doCleanups)
            self.addCleanup(fixture.tearDown)
        case = t.make_case(max_attempts=1)
        db = case["runtime"]
        u.clock = t.clock
        e.E.install_e_host_verifier(db, u.host_verifier, controlled_pilot=True)
        u.enable(db, c.PROJECT_ID)
        batch = u.freeze(db, ["work"], project_id=c.PROJECT_ID, include_clauses=False,
                         include_overall=False, opening_terms={"work": {"allow_quota_resume": True}})
        u.approve_items(db, batch["batch_id"])
        attempt = t.start(case)["attempt_id"]

        def resume(key):
            return c.C.continue_c_round(db, key=key, task_id="work", thread_id="thread-1",
                turn_id=key, target_session_id="session-1", writer_id=case["writer_id"], mode="auto")

        for i in range(1, 5):
            t.advance(10)
            t.quota_pause(case, f"quota-{i}")
            t.stop_proof(case, attempt)
            t.clear_blockers(case, f"clear-{i}")
            if i == 2:
                with self.assertRaises(e.E.EReviewError) as error:
                    resume("no-progress")
                self.assertEqual(error.exception.reason, "no_progress_since_last_auto")
            if i > 1:
                kind, digest = "controlled_step_receipt", f"step-{i}"
                c.C.record_c_progress(db, key=digest, task_id="work", kind=kind, digest=digest,
                                      claim=t.progress_claim(kind, digest))
            if i == 4:
                with self.assertRaises(e.E.EReviewError) as error:
                    resume("fourth")
                self.assertEqual(error.exception.reason, "auto_continuation_limit")
            else:
                attempt = resume(f"turn-{i+1}")["attempt_id"]
            auth = u.only_authorization(db, "work")
            self.assertEqual((auth["used_starts"], len(auth["quota_resumes"])), (1, min(i, 3)))
            self.assertEqual(c.C.read_c_state(db, "work")["remaining_ms"], 7200000-i*10000)

    def test_restart(self):
        result=run({"allow_quota_resume":True},"restart")
        self.assertEqual(result["status"],"continued",result)
        self.assertEqual(result["used"],1)

    def test_explicit_same_round_permission(self):
        result=run({"allow_quota_resume": True})
        self.assertEqual(result["callbacks"],["continued","stale_or_revoked"], result)
        self.assertEqual(result["calls"],dict(enqueue=1,create=1,notify=1))
        self.assertEqual((result["attempts"],result["used"],len(result["receipts"])),(2,1,1))
        self.assertEqual(result["remaining_ms"],7190000)
        self.assertEqual(result["next_wakes"],0)

    def test_no_implicit_or_expired_grant(self):
        for terms,fault in [({},None),({"max_starts":2},None),
                            ({"allow_quota_resume":True},"revoked"),
                            ({"allow_quota_resume":True},"expire")]:
            with self.subTest(terms=terms,fault=fault):
                result=run(terms,fault)
                self.assertEqual(result["status"],"manual_review",result)
                self.assertEqual(sum(result["calls"].values()),0)
                self.assertEqual((result["attempts"],result["used"],result["next_wakes"]),(1,1,0))

    def test_revoked_after_receipt(self):
        result=run({"allow_quota_resume":True},"late")
        self.assertEqual(result["status"],"manual_review",result)
        self.assertEqual(result["calls"],dict(enqueue=1,create=1,notify=1))
        self.assertEqual((result["attempts"],result["receipts"],result["next_wakes"]),(1,[],0))

    def test_permission_must_be_boolean(self):
        with self.assertRaises(e.E.EReviewError):
            run({"allow_quota_resume":"true"})
