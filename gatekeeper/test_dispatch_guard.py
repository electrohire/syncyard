#!/usr/bin/env python3
"""Exact-once dispatch guard battery (ChronoMesh specs/019).

Dispatch is a claim on the disk record: dispatch_one must hold the
sweep lock, re-read the record, and refuse anything not submitted +
lane set + no run_id + no backend. Every lock release goes through
release_lock(), which resets the in-process held flag and never
removes a foreign lock. Throwaway queue; run_cmd is fake, so no gh
call can leave this process."""
import json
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
                    "test-tmp", "dispatch-guard")
shutil.rmtree(tmpd, ignore_errors=True)
os.makedirs(os.path.join(tmpd, "queue"))
gk.QUEUE_DIR = os.path.join(tmpd, "queue")
gk.LEDGER = os.path.join(tmpd, "ledger.jsonl")
gk.HLOG = os.path.join(tmpd, "gk.log")
gk.LOCK_DIR = os.path.join(tmpd, ".sweep.lock")

calls = []
gk.run_cmd = lambda cmd, timeout=60: (
    calls.append(cmd),
    (0, "https://github.com/x/y/actions/runs/424242", ""))[1]


def job(jid, **kw):
    j = {"id": jid, "key": jid, "program": "guard",
         "state": "submitted", "flags": [], "run_id": None,
         "workflow": "grab.yml", "lane": "quick",
         "grab_path": "/x/file.bin"}
    j.update(kw)
    gk.save_job(j)
    return dict(j)


def unlocked():
    return not os.path.exists(gk.LOCK_DIR) and not gk._SWEEP_LOCK_HELD


# unlocked caller, saved submitted record: dispatches, lock freed
check("unlocked submitted dispatches",
      gk.dispatch_one(job("j-ok"), []) is True and len(calls) == 1)
check("guard release frees lock and flag", unlocked())

# claimed / ineligible disk records refused, no gh call, even when
# the caller's in-memory copy still reads clean submitted
for jid, kw in [("j-backend", {"backend": "chronomesh"}),
                ("j-run", {"run_id": 7}),
                ("j-laneless", {"lane": None}),
                ("j-dispatched", {"state": "dispatched"}),
                ("j-cancelled", {"state": "cancelled"})]:
    stale = job(jid, **kw)
    stale.update(state="submitted", lane="quick", run_id=None)
    stale.pop("backend", None)
    n = len(calls)
    check("refused: %s" % jid,
          gk.dispatch_one(stale, []) is False and len(calls) == n
          and unlocked())
n = len(calls)
check("refused: missing record",
      gk.dispatch_one({"id": "j-ghost"}, []) is False
      and len(calls) == n and unlocked())

# foreign lock: defer, leave it intact; release_lock is a no-op
os.mkdir(gk.LOCK_DIR)
n = len(calls)
check("foreign lock defers dispatch",
      gk.dispatch_one(job("j-foreign"), []) is False
      and len(calls) == n and os.path.isdir(gk.LOCK_DIR))
gk.release_lock()
check("release_lock never removes a foreign lock",
      os.path.isdir(gk.LOCK_DIR))
os.rmdir(gk.LOCK_DIR)

# long-lived importer: acquire, release, then dispatch must
# reacquire rather than believe it still holds the lock
assert gk.acquire_lock() and gk._SWEEP_LOCK_HELD
gk.release_lock()
check("release_lock resets flag and dir", unlocked())
check("dispatch after release reacquires and succeeds",
      gk.dispatch_one(job("j-foreign"), []) is True and unlocked())

# lock removed behind our back: stale flag is dropped, reacquired
assert gk.acquire_lock()
os.rmdir(gk.LOCK_DIR)
check("vanished lock: dispatch reacquires",
      gk.dispatch_one(job("j-vanished"), []) is True and unlocked())

# cmd_sweep and cmd_staging_run release through the shared path
gk.stop_state = lambda: {"ts": "t", "reason": "test"}
check("cmd_sweep finally releases lock and flag",
      gk.cmd_sweep(SimpleNamespace()) == 0 and unlocked())
gk.load_jobs = lambda: []
gk.staging_pass = lambda jobs, only_job_id=None, limit=1: 0
check("cmd_staging_run finally releases lock and flag",
      gk.cmd_staging_run(SimpleNamespace(job=None, all=False)) == 0
      and unlocked())

# exception inside the gh call frees the guard-acquired lock
def boom(cmd, timeout=60):
    raise RuntimeError("fake gh failure")


gk.run_cmd = boom
try:
    gk.dispatch_one(job("j-boom"), [])
    raised = False
except RuntimeError:
    raised = True
check("run_cmd exception frees lock and flag", raised and unlocked())

print("FAILURES: %d" % len(failures))
sys.exit(1 if failures else 0)
