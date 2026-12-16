#!/usr/bin/env python3
"""Sole-lifter dispatch hold + harvest gap battery (spec 051).

A `dispatch_hold` queue field is machine-readable and fail-closed:
the ordinary sweep and every other caller refuse it, a malformed
hold dispatches for nobody, and only the named lifter through
`gk dispatch` may lift it, with every ordinary gate still binding.
Throwaway queue; run_cmd is fake, so no gh call can leave this
process."""
import json
import re
import os
import shutil
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gk

failures = []


def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond:
        failures.append(name)


tmpd = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                    "test-tmp", "dispatch-hold")
shutil.rmtree(tmpd, ignore_errors=True)
os.makedirs(os.path.join(tmpd, "queue"))
for name, leaf in (("QUEUE_DIR", "queue"), ("LEDGER", "ledger.jsonl"),
                   ("HLOG", "gk.log"), ("LOCK_DIR", ".sweep.lock"),
                   ("PAUSE_FILE", "PAUSED.json"),
                   ("STOP_FILE", "STOPPED.json"),
                   ("LOCKS_FILE", "LOCKS.json"),
                   ("HOSTS_FILE", "hosts.json"),
                   ("LANES_LIVE_FILE", "LANES_LIVE")):
    setattr(gk, name, os.path.join(tmpd, leaf))

calls = []
_rid = [424000]


def fake_gh(cmd, timeout=60, **kw):
    calls.append(cmd)
    _rid[0] += 1
    return (0, "https://github.com/x/y/actions/runs/%d" % _rid[0], "")


gk.run_cmd = fake_gh
gk.rate_limit_remaining = lambda: (4900, None)
gk.MAX_ACTIVE_DISPATCHED = 10  # lane gate, not the cap, is under test
HOLD = {"sole_lifter": "lifter-a", "set_at": "2026-01-01T00:00:00Z",
        "set_by": "submit"}


def job(jid, **kw):
    j = {"id": jid, "key": jid, "program": "hold",
         "state": "submitted", "flags": [], "run_id": None,
         "run_status": None, "workflow": "grab.yml", "lane": "quick",
         "grab_path": "/x/file.bin", "created_at": "2026-01-01T00:00:00Z",
         "priority": 0, "priority_source": "auto", "maintenance": False,
         "expected_min": 5.0, "script_sha256": None, "watermarks": {}}
    j.update(kw)
    gk.save_job(j)
    return dict(j)


def disk(jid):
    with open(gk.job_path(jid), encoding="utf-8") as f:
        return json.load(f)


def submit_args(**kw):
    a = dict(key="sub-held", program="hold", workflow="grab.yml",
             lane="quick", cwd=None, expected_min=5.0, script=None,
             grab_path="/x/file.bin", maintenance=False, priority=None,
             notify_chat=None, sole_lifter="lifter-a",
             hold_reason="gates first")
    a.update(kw)
    return SimpleNamespace(**a)


# submit: hold in the first saved record; auto/maintenance refused
check("submit with sole lifter", gk.cmd_submit(submit_args()) == 0)
sub = [j for j in gk.load_jobs() if j["key"] == "sub-held"][0]
check("hold recorded at submit",
      sub["dispatch_hold"]["sole_lifter"] == "lifter-a"
      and sub["dispatch_hold"]["set_by"] == "submit"
      and sub["dispatch_hold"]["reason"] == "gates first")
check("auto lane + hold refused",
      gk.cmd_submit(submit_args(key="s2", lane="auto")) == 2)
check("maintenance + hold refused",
      gk.cmd_submit(submit_args(key="s3", maintenance=True)) == 2)
check("invalid lifter refused",
      gk.cmd_submit(submit_args(key="s4", sole_lifter="a b")) == 2)

# ordinary pass: held skipped (no cap-ledger spam needed), unheld flows
job("j-free", lane="normal")
n = len(calls)
check("ordinary pass dispatches only the unheld job",
      gk.dispatch_pass(gk.load_jobs(), {}) == 1 and len(calls) == n + 1
      and disk(sub["id"])["state"] == "submitted"
      and disk("j-free")["state"] == "dispatched")

# dispatch_one, the last gate whoever called: no lifter, wrong
# lifter, and every malformed shape refuse with zero gh calls
for name, jid, kw, lifter in (
        ("no lifter", "j-h1", {"dispatch_hold": dict(HOLD)}, None),
        ("wrong lifter", "j-h2", {"dispatch_hold": dict(HOLD)}, "lifter-b"),
        ("null hold", "j-m1", {"dispatch_hold": None}, "lifter-a"),
        ("string hold", "j-m2", {"dispatch_hold": "lifter-a"}, "lifter-a"),
        ("missing lifter", "j-m3",
         {"dispatch_hold": {"set_at": "2026-01-01T00:00:00Z",
                            "set_by": "submit"}}, "lifter-a"),
        ("bad stamp", "j-m4",
         {"dispatch_hold": dict(HOLD, set_at="soon")}, "lifter-a"),
        ("unknown key", "j-m5",
         {"dispatch_hold": dict(HOLD, expires="x")}, "lifter-a")):
    n = len(calls)
    check("dispatch_one refused: %s" % name,
          gk.dispatch_one(job(jid, **kw), [], sole_lifter=lifter) is False
          and len(calls) == n and disk(jid)["state"] == "submitted")

# explicit path: unheld, wrong lifter and malformed all refused
def dispatch(jid, lifter="lifter-a"):
    return gk.cmd_dispatch(SimpleNamespace(job=jid, sole_lifter=lifter))


job("j-plain", lane="normal")
n = len(calls)
check("gk dispatch refuses an unheld job",
      dispatch("j-plain") == 3 and len(calls) == n)
check("gk dispatch refuses the wrong lifter",
      dispatch("j-h1", "lifter-b") == 3 and len(calls) == n)
check("gk dispatch refuses a malformed hold",
      dispatch("j-m1") == 3 and len(calls) == n)

# budget stand-down binds the explicit path too
gk.rate_limit_remaining = lambda: (10, None)
check("gk dispatch defers under budget stand-down",
      dispatch("j-h1") == 4 and len(calls) == n)
gk.rate_limit_remaining = lambda: (4900, None)

# ordinary gates still bind: lane serialization defers, hold stands
job("j-occupant", state="dispatched", run_id=999, run_status="queued")
check("gk dispatch defers while the lane is held",
      dispatch("j-h1") == 4 and len(calls) == n
      and disk("j-h1")["state"] == "submitted")
occ = disk("j-occupant")
occ.update(state="completed", run_status="completed")
gk.save_job(occ)
free = disk("j-free")
free.update(state="completed", run_status="completed")
gk.save_job(free)

# the named lifter lifts exactly that job, nothing else
check("named lifter dispatches the held job only",
      dispatch("j-h1") == 0 and len(calls) == n + 1
      and disk("j-h1")["state"] == "dispatched"
      and disk("j-h1")["run_id"]
      and disk("j-plain")["state"] == "submitted"
      and disk(sub["id"])["state"] == "submitted")
events = [json.loads(x) for x in open(gk.LEDGER)]
check("lift ledgered with lifter and run",
      any(e["event"] == "dispatch_hold_lifted"
          and e["sole_lifter"] == "lifter-a" and e["run_id"]
          for e in events))
check("hold refusals ledgered",
      any(e["event"] == "dispatch_refused_hold" for e in events))

# operator hold: set under the lock, no overwrite, exact-lifter clear
def hold_cmd(jid, **kw):
    a = dict(job=jid, sole_lifter="lifter-a", hold_reason=None,
             clear=False, malformed=False)
    a.update(kw)
    return gk.cmd_dispatch_hold(SimpleNamespace(**a))


check("operator sets a hold", hold_cmd("j-plain") == 0
      and disk("j-plain")["dispatch_hold"]["set_by"] == "operator")
check("overwrite refused", hold_cmd("j-plain", sole_lifter="lifter-b") == 3)
check("clear by wrong lifter refused",
      hold_cmd("j-plain", clear=True, sole_lifter="lifter-b") == 3)
check("clear by named lifter", hold_cmd("j-plain", clear=True) == 0
      and "dispatch_hold" not in disk("j-plain"))
check("malformed clear needs the flag",
      hold_cmd("j-m1", clear=True) == 3)
check("malformed clear with the flag",
      hold_cmd("j-m1", clear=True, malformed=True) == 0)
job("j-laneless", lane=None)
check("lane-less hold refused", hold_cmd("j-laneless") == 3)
os.mkdir(gk.LOCK_DIR)
check("foreign sweep lock defers operator hold",
      hold_cmd("j-plain") == 4 and "dispatch_hold" not in disk("j-plain"))
os.rmdir(gk.LOCK_DIR)

# harvest gap: run_updated_at from the same read, gap on the record
# and in the ledger, no extra API call
job("j-done", state="dispatched", run_id=777, run_status="queued",
    log_fetched_at="2026-01-01T02:00:00Z", markers=[])
gk.staging_init = lambda j: None
gk._maybe_ingest_probe = lambda j: None
real_now = gk.now_iso
gk.now_iso = lambda: "2026-01-01T02:14:42Z"
run = {"databaseId": 777, "status": "completed", "conclusion": "success",
       "createdAt": "2026-01-01T00:00:00Z",
       "updatedAt": "2026-01-01T00:00:17Z", "workflowName": "grab",
       "url": "https://github.com/x/y/actions/runs/777"}
n = len(calls)
gk.watch_pass([disk("j-done")], {"777": run})
gk.now_iso = real_now
done = disk("j-done")
check("harvest gap recorded exactly",
      done["state"] == "completed"
      and done["run_updated_at"] == "2026-01-01T00:00:17Z"
      and done["harvest_gap_s"] == 8065 and len(calls) == n)
events = [json.loads(x) for x in open(gk.LEDGER)]
check("harvest gap ledgered",
      any(e["event"] == "harvest_gap" and e["harvest_gap_s"] == 8065
          for e in events))

check("snapshot marks held and malformed held",
      gk.snapshot_held(disk(sub["id"]), None, None, set())
      and gk.snapshot_held(disk("j-m2"), None, None, set())
      and any("malformed" in i for i in gk.job_issues(disk("j-m2"))))


# job-timings/1: created at the claim, dispatch call bracketed,
# payload null (no wrapper stamp exists), closure merges only
_t = disk("j-h1")["timings"]
_ms = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
check("timings created at claim with dispatch bracket",
      _t["schema"] == "job-timings/1" and _t["backend"] == "syncyard"
      and all(_ms.match(_t[k]) for k in
              ("claim_at", "dispatch_call_started_at",
               "dispatch_call_returned_at"))
      and _t["claim_at"] <= _t["dispatch_call_started_at"]
      <= _t["dispatch_call_returned_at"]
      and _t["payload_started_at_ms"] is None
      and _t["payload_finished_at_ms"] is None)
check("legacy completion never backfilled", "timings" not in done)
job("j-timed", state="dispatched", run_id=778, run_status="queued",
    timings={"schema": "job-timings/1", "backend": "syncyard",
             "claim_at": "2026-01-01T00:00:00.000Z",
             "payload_started_at_ms": None,
             "payload_finished_at_ms": None})
gk.fetch_log_once = lambda j: (j.update(
    log_fetched_at="2026-01-01T02:00:00Z", markers=[]), True)[1]
gk.watch_pass([disk("j-timed")],
              {"778": dict(run, databaseId=778)})
_t = disk("j-timed")["timings"]
check("closure stamps log fetch and queue close",
      all(_ms.match(_t[k]) for k in
          ("log_fetch_started_at", "log_fetch_returned_at",
           "queue_closed_at"))
      and _t["log_fetch_started_at"] <= _t["log_fetch_returned_at"]
      <= _t["queue_closed_at"]
      and _t["payload_started_at_ms"] is None)

print("FAILURES: %d" % len(failures))
sys.exit(1 if failures else 0)
