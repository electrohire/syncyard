#!/usr/bin/env python3
"""Pause-fix regressions (2026-12-16): outbox byte-offset cursor and
named-job loads, sweep-lock owner attribution, and what LANES_LIVE
does and does not admit. Self-contained: throwaway state, fixture
lane caps pinned below, no live config, queue, or network."""
import io, json, os, sys, tempfile, types, unittest
from contextlib import redirect_stdout, redirect_stderr
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gk

class Base(unittest.TestCase):
    def setUp(self):
        self.d=tempfile.mkdtemp()
        gk.QUEUE_DIR=os.path.join(self.d,"queue"); os.makedirs(gk.QUEUE_DIR)
        gk.LEDGER=os.path.join(self.d,"ledger.jsonl")
        gk.OUTBOX_CURSOR=os.path.join(self.d,"outbox-cursor.json")
        gk.OUTBOX_READ=os.path.join(self.d,"outbox-read.json")
        gk.LOCK_DIR=os.path.join(self.d,".sweep.lock")
        gk.LOCK_OWNER_FILE=gk.LOCK_DIR+".owner.json"
        gk._SWEEP_LOCK_HELD=False
    def ledger(self,*evs,raw=""):
        with open(gk.LEDGER,"a",encoding="utf-8") as f:
            for e in evs: f.write(json.dumps(e)+"\n")
            f.write(raw)
    def job(self,jid="j1",**kw):
        j={"id":jid,"program":"p","key":"k-"+jid,"notify_chat":"chat1",
           "state":"completed","expected_min":5,"markers":["VERDICT ok"]}
        j.update(kw); json.dump(j,open(os.path.join(gk.QUEUE_DIR,jid+".json"),"w")); return j
    def outbox(self,ack=False,force=False):
        buf=io.StringIO()
        with redirect_stdout(buf), redirect_stderr(io.StringIO()):
            rc=gk.cmd_outbox(types.SimpleNamespace(ack=ack,force_ack=force))
        return rc,buf.getvalue()
    def cursor(self): return json.load(open(gk.OUTBOX_CURSOR))

class Outbox(Base):
    def test_init_at_end_no_replay(self):
        self.ledger({"event":"x"},{"event":"y"})
        rc,out=self.outbox(); self.assertEqual(rc,0); self.assertIn("initialized at line 2",out)
        self.assertEqual(self.cursor()["line"],2); self.assertEqual(self.cursor()["byte"],os.path.getsize(gk.LEDGER))
    def test_legacy_line_marker_then_byte(self):
        self.job(); self.ledger({"event":"x"})
        json.dump({"line":1},open(gk.OUTBOX_CURSOR,"w"))
        self.ledger({"event":"state_change","to_status":"completed","job_id":"j1","run_id":7,"conclusion":"success"})
        rc,out=self.outbox(); self.assertIn("COMPLETED run 7",out); self.assertIn("VERDICT ok",out)
        self.assertEqual(json.load(open(gk.OUTBOX_READ))["byte"],os.path.getsize(gk.LEDGER))
        rc,out=self.outbox(ack=True); self.assertEqual(self.cursor()["line"],2); self.assertIn("byte",self.cursor())
        rc,out=self.outbox(); self.assertIn("OUTBOX empty",out)
    def test_ack_covers_only_observed(self):
        self.job(); json.dump({"line":0,"byte":0},open(gk.OUTBOX_CURSOR,"w"))
        self.ledger({"event":"state_change","to_status":"in_progress","job_id":"j1","run_id":1})
        self.outbox()
        self.ledger({"event":"state_change","to_status":"completed","job_id":"j1","run_id":1,"conclusion":"success"})
        self.outbox(ack=True); self.assertEqual(self.cursor()["line"],1)
        rc,out=self.outbox(); self.assertIn("COMPLETED",out)  # not swallowed (2026-11-09)
    def test_ack_refused_without_read_marker_and_force(self):
        self.ledger({"event":"x"}); json.dump({"line":0,"byte":0},open(gk.OUTBOX_CURSOR,"w"))
        rc,out=self.outbox(ack=True); self.assertEqual(rc,2); self.assertIn("REFUSED",out)
        rc,out=self.outbox(ack=True,force=True); self.assertEqual(self.cursor()["line"],1)
    def test_torn_final_append_not_consumed(self):
        self.job(); json.dump({"line":0,"byte":0},open(gk.OUTBOX_CURSOR,"w"))
        self.ledger({"event":"x"},raw='{"event":"state_cha')
        self.outbox(); self.assertEqual(json.load(open(gk.OUTBOX_READ))["line"],1)
        with open(gk.LEDGER,"a") as f: f.write('nge","to_status":"in_progress","job_id":"j1","run_id":2}\n')
        self.outbox(ack=True)  # ack to 1 only
        rc,out=self.outbox(); self.assertIn("STARTED run 2",out)
    def test_bad_byte_falls_back_to_line(self):
        self.job(); self.ledger({"event":"x"},{"event":"state_change","to_status":"in_progress","job_id":"j1","run_id":3})
        json.dump({"line":1,"byte":3},open(gk.OUTBOX_CURSOR,"w"))  # not a boundary
        rc,out=self.outbox(); self.assertIn("STARTED run 3",out)
        json.dump({"line":1,"byte":10**9},open(gk.OUTBOX_CURSOR,"w"))
        rc,out=self.outbox(); self.assertIn("STARTED run 3",out)
    def test_named_jobs_only_and_path_safety(self):
        self.job("j1"); self.job("other")
        # an unreadable unrelated record must not matter; traversal ids skipped
        open(os.path.join(gk.QUEUE_DIR,"broken.json"),"w").write("{nope")
        got=gk._load_named_jobs({"j1","../j1","a/b",None,42,"missing"})
        self.assertEqual(list(got),["j1"])
        json.dump({"id":"different"},open(os.path.join(gk.QUEUE_DIR,"j2.json"),"w"))
        self.assertEqual(gk._load_named_jobs({"j2"}),{})
    def test_nonjob_events_still_flow(self):
        json.dump({"line":0,"byte":0},open(gk.OUTBOX_CURSOR,"w"))
        self.ledger({"event":"downtime_notify","notify_chat":"c9","host":"h","transition":"down"})
        rc,out=self.outbox(); self.assertIn("NOTIFY c9",out)
    def test_unicode_and_garbage_lines(self):
        self.job(); json.dump({"line":0,"byte":0},open(gk.OUTBOX_CURSOR,"w"))
        self.ledger({"event":"x","note":"héllo—"},raw="not json\n")
        self.ledger({"event":"state_change","to_status":"in_progress","job_id":"j1","run_id":4})
        rc,out=self.outbox(); self.assertIn("STARTED run 4",out)
        self.assertEqual(json.load(open(gk.OUTBOX_READ))["line"],3)

class Lock(Base):
    def test_owner_sibling_and_release(self):
        self.assertTrue(gk.acquire_lock())
        self.assertEqual(os.listdir(gk.LOCK_DIR),[])  # rmdir-able by gk AND an external dispatcher
        o=gk.lock_owner(); self.assertEqual(o["pid"],os.getpid())
        gk.release_lock(); self.assertFalse(os.path.exists(gk.LOCK_DIR))
        self.assertFalse(os.path.exists(gk.LOCK_OWNER_FILE))
    def test_stale_owner_not_attributed_to_foreign_holder(self):
        self.assertTrue(gk.acquire_lock()); gk._SWEEP_LOCK_HELD=False
        os.rmdir(gk.LOCK_DIR)  # crash leavings: owner file remains
        import time; time.sleep(0.02); os.mkdir(gk.LOCK_DIR)  # foreign (external) holder
        self.assertIsNone(gk.lock_owner())
    def test_held_lock_refused(self):
        os.mkdir(gk.LOCK_DIR); self.assertFalse(gk.acquire_lock())


class Admission(Base):
    """Unchanged dispatch_pass: proves what LANES_LIVE does/does not do."""
    def setUp(self):
        super().setUp()
        gk.LANES_LIVE_FILE=os.path.join(self.d,"LANES_LIVE")
        # Fixture fleet, not the operator's yaml or the example
        # defaults: the caps these checks reason about, pinned.
        gk.LANE_CONCURRENCY=dict(gk.LANE_CONCURRENCY,
                                 **{"tower-quick":4,"tower-compute-quick":1})
        gk.LANE_HOST=dict(gk.LANE_HOST,
                          **{"tower-quick":"tower-offsite",
                             "tower-compute-quick":"tower-compute"})
        gk.MAX_ACTIVE_DISPATCHED=4
        gk.expire_locks=lambda jobs=None:{}
        gk.load_hosts_state=lambda:{}
        gk.pause_record=lambda:None
        gk.stop_state=lambda:None
        gk._resolve_auto_jobs=lambda *a:None
        gk.ledger=lambda *a,**k:None
        gk.dispatch_sort_key=lambda j,now:j["id"]
        self.sent=[]
        def one(job,jobs,sole_lifter=None):
            self.sent.append(job["id"]); job["state"]="dispatched"; return True
        gk.dispatch_one=one
    def rec(self,jid,lane,state="submitted",**kw):
        j={"id":jid,"key":jid,"program":"p","lane":lane,"workflow":"linux.yml",
           "state":state,"flags":[],"script_sha256":jid}
        j.update(kw); return j
    def fleet(self):
        # Dec 15 shape: 13 active via operator lifts (over lane conc too),
        # one waiting job on an idle lane, one on the saturated lane.
        jobs=[self.rec("a%02d"%i,"tower-quick","watching",run_id=i) for i in range(13)]
        jobs+=[self.rec("w-idle","tower-compute-quick"),self.rec("w-full","tower-quick")]
        return jobs
    def test_global_cap_starves_idle_lane(self):
        self.assertEqual(gk.dispatch_pass(self.fleet(),{}),0); self.assertEqual(self.sent,[])
    def test_lanes_live_frees_idle_lane_only(self):
        open(gk.LANES_LIVE_FILE,"w").write("x")
        gk.dispatch_pass(self.fleet(),{})
        self.assertEqual(self.sent,["w-idle"])  # full lane still serialized
    def test_external_and_lifted_jobs_count_against_lane(self):
        open(gk.LANES_LIVE_FILE,"w").write("x")
        jobs=[self.rec("ext1","tower-compute-quick","dispatched",backend="external",run_status="in_progress"),
              self.rec("w1","tower-compute-quick")]
        self.assertEqual(gk.dispatch_pass(jobs,{}),0)
    def test_lane_concurrency_caps(self):
        open(gk.LANES_LIVE_FILE,"w").write("x")
        jobs=[self.rec("w%d"%i,"tower-quick") for i in range(9)]
        self.assertEqual(gk.dispatch_pass(jobs,{}),gk.LANE_CONCURRENCY["tower-quick"])
    def test_maintenance_bypasses_cap_and_lane(self):
        jobs=self.fleet()+[self.rec("m1","tower-quick",maintenance=True)]
        gk.dispatch_pass(jobs,{}); self.assertEqual(self.sent,["m1"])

if __name__=="__main__": unittest.main(verbosity=2)
