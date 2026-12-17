#!/usr/bin/env python3
"""gk.py - Desktop Access gatekeeper: the single dispatch/watch door for the
electrohire/desktop-runner self-hosted runner fleet.

Implements the fleet standard (github-polling-census-and-standard-2026-10-27,
Parts 2 and 4):
  - one watcher (this tool, via a 5-minute cron sweep), batched reads
  - gh api rate_limit headroom check before any dispatch; hard stand-down
    below 1,000 core remaining, completion-critical only below 500
  - duplicate-dispatch pre-check (local --key + same script hash in flight)
  - lane serialization on this side until real lanes stand up
  - Part 4 watermarks are RECORDED, never acted on: this tool never cancels
    any run, ever.

State lives in files next to this script:
  queue/<job-id>.json   one JSON per job
  ledger.jsonl          append-only event log

Python 3 stdlib only.
"""

import argparse
import base64
import contextlib
import hashlib
import json
import math
import statistics
import os
import re
import subprocess
import sys
import tempfile
import time
import types
import uuid
from datetime import datetime, timedelta, timezone

BASE = os.path.dirname(os.path.abspath(__file__))
QUEUE_DIR = os.path.join(BASE, "queue")
LEDGER = os.path.join(BASE, "ledger.jsonl")
LOCK_DIR = os.path.join(BASE, ".sweep.lock")
# Owner attribution is a SIBLING of the lock dir, never inside it:
# gk's stale steal and release, and an external dispatcher's
# release, are bare os.rmdir(LOCK_DIR), which a file inside the dir
# would break permanently (2026-12-16 pause fix).
LOCK_OWNER_FILE = LOCK_DIR + ".owner.json"
_SWEEP_LOCK_HELD = False  # this process holds LOCK_DIR (acquire_lock)
PAUSE_FILE = os.path.join(BASE, "PAUSED.json")
# Staged hold-signal writer scripts; durable
# under BASE like every other gatekeeper script (never /tmp).
HOLDS_DIR = os.path.join(BASE, "holds")
STOP_FILE = os.path.join(BASE, "STOPPED.json")
OUTBOX_CURSOR = os.path.join(BASE, "outbox-cursor.json")
# The ledger line a plain `outbox` read last observed (see cmd_outbox).
# --ack advances the cursor only to this line, never to the ledger end
# at ack time: on 2026-11-09 an ack written at the ledger's current
# end swallowed W37b's completion event (line 15248), which had landed
# between the read and the ack, and the iSMART chat never got the push.
OUTBOX_READ = os.path.join(BASE, "outbox-read.json")
HOSTS_FILE = os.path.join(BASE, "hosts.json")   # host liveness
# Spec 042: one JSON record per controlled
# power action, beside the queue, and the fleet downtime
# record store (one open record per host + closed history).
POWER_ACTIONS_DIR = os.path.join(BASE, "power-actions")
DOWNTIME_FILE = os.path.join(BASE, "downtime.json")
# Tray release cache: the sweep's last read of the
# release manifest the tray updater itself consumes, cached at
# sweep cadence beside the host records; `status` renders drift
# from the host record and never reads the network for it.
TRAY_RELEASE_FILE = os.path.join(BASE, "tray-release.json")
LOCKS_FILE = os.path.join(BASE, "LOCKS.json")   # lane locks
LANES_LIVE_FILE = os.path.join(BASE, "LANES_LIVE")

REPO = "electrohire/desktop-runner"
PROJECT_REPO = "electrohire/syncyard"   # canonical project repo (status --repo)
BC_REPO = "tbitcs/syncyard-backchannel"  # failsafe backchannel
BC_HEARTBEAT_PATH = "channels/syncyard-dev/heartbeat.json"
BC_STALE_S = 300                         # heartbeat older = stale alarm
HLOG = os.path.join(BASE, "gatekeeper.log")   # human-readable rotating log
HLOG_MAX_BYTES = 1000000

# --- Config constants (edit here, nowhere else) ---------------------------
MAX_ACTIVE_DISPATCHED = 2        # total gatekeeper-active runs cap, pre-lanes
STANDDOWN_REMAINING = 1000       # below this: no dispatch (standard Part 2.3)
CRITICAL_REMAINING = 500         # below this: no list call either
# Submit size guard: workflow_dispatch refuses oversize inputs with
# HTTP 422. The measured bracket is 47,500 B passing / 50,342 B
# refused for the dispatch payload; submissions are refused when the
# estimated payload (base64 script + field overhead) exceeds this
# conservative limit, well under the passing point.
WORKFLOW_DISPATCH_SIZE_LIMIT_BYTES = 45000
WORKFLOW_DISPATCH_OVERHEAD_BYTES = 1024
STALE_DISPATCHING_MIN = 10       # dispatching state older than this = human flag
LOCK_STALE_MIN = 10
WORKFLOWS = ("run.yml", "wsl.yml", "grab.yml")
LANES = ("quick", "normal", "long", "gpu")
DEFAULT_CWD = {"run.yml": r"C:\Users\you", "wsl.yml": "/home/you",
               "grab.yml": None}

# Part 4 watermark tables, minutes: lane -> (W1, W2)
QUEUED_WM = {"quick": (10, 30), "normal": (20, 45), "long": (45, 120),
             "gpu": (30, 90)}
EXEC_WM_FIXED = {"quick": (5, 15), "normal": (45, 90)}
# long/gpu executing: declared expectation wins, floored.
EXEC_WM_FLOOR = {"long": (90, 180), "gpu": (120, 240)}

# States in which a job blocks a duplicate --key and holds its lane.
ACTIVE_STATES = ("submitted", "dispatching", "dispatched", "watching")
# States holding a live run on the runner (lane gate / active cap).
RUN_HOLDING_STATES = ("dispatching", "dispatched", "watching")

MARKER_RE = re.compile(r"^[A-Z][A-Z0-9_]{2,}([ :]|$)")

# --- Effective configuration ---------------
# The literals above are the pre-config constants. config.py's built-in
# defaults ARE those constants verbatim, so loading the effective config
# (syncyard.yaml beside this file, or $SYNCYARD_CONFIG / $SYNCARD_CONFIG,
# deep-merged over the defaults) and rebinding every name below changes
# nothing when no config file exists — golden-proven by test_golden.py.
# A config that fails validation exits loudly here (fail closed), never
# a silent fall-back to defaults.
import importlib.util as _ilu

_cfg_spec = _ilu.spec_from_file_location(
    "syncyard_config", os.path.join(BASE, "config.py"))
_cfg_mod = _ilu.module_from_spec(_cfg_spec)
_cfg_spec.loader.exec_module(_cfg_mod)
try:
    _CFG = _cfg_mod.load_config(os.environ.get("SYNCYARD_CONFIG") or None)
except _cfg_mod.ConfigError as _e:
    print("CONFIG_ERROR %s" % _e, file=sys.stderr)
    raise SystemExit(2)

REPO = _CFG["door_repo"]
PROJECT_REPO = _CFG["project_repo"]
HLOG_MAX_BYTES = _CFG["retention"]["human_log_max_bytes"]
MAX_ACTIVE_DISPATCHED = _CFG["dispatch"]["max_active_dispatched"]
STANDDOWN_REMAINING = _CFG["budget"]["standdown_remaining"]
CRITICAL_REMAINING = _CFG["budget"]["critical_remaining"]
STALE_DISPATCHING_MIN = _CFG["dispatch"]["stale_dispatching_min"]
LOCK_STALE_MIN = _CFG["dispatch"]["lock_stale_min"]
WORKFLOWS = tuple(_CFG["workflows"])
LANES = tuple(_CFG["lanes"].keys())
LANE_LABEL = {n: l["runner_label"] for n, l in _CFG["lanes"].items()}
LANE_CONCURRENCY = {n: int(l.get("concurrency", 1))
                    for n, l in _CFG["lanes"].items()}
QUEUED_WM = {n: tuple(l["queued"]) for n, l in _CFG["lanes"].items()}
EXEC_WM_FIXED = {n: tuple(l["executing"]["values"])
                 for n, l in _CFG["lanes"].items()
                 if l["executing"]["mode"] == "fixed"}
EXEC_WM_FLOOR = {n: tuple(l["executing"]["floor"])
                 for n, l in _CFG["lanes"].items()
                 if l["executing"]["mode"] == "expectation"}
HOST_CWD = {name: dict(h.get("cwd") or {})
            for name, h in _CFG["hosts"].items()}


def default_cwd(lane, workflow):
    """The default working directory for a job on `lane`.

    Resolution is per machine, never global: the lane's own
    host first, then the hosts that hang off it (a WSL host
    declared `via` its Windows host is the same machine's
    other half), then the built-in DEFAULT_CWD table. A host
    that declares a workflow's cwd explicitly, including
    null, wins over every fallback.

    History: until 2026-11-04 this was one merged dict built
    by updating a global with every host's cwd map in file
    order, so the LAST host in the config silently set the
    default for all of them. With one machine that was
    invisible; the day the laptop enrolled as a second
    Windows host, its run.yml directory (C:\\Users\\you\\Development\\
    Inductoheat) overwrote the desktop's and every desktop
    run.yml job submitted without --cwd was dispatched into
    a directory that does not exist there, so its payload
    never ran (field case: bc-dnsfix-peek-2026-11-04).
    """
    host = LANE_HOST.get(lane) if lane else None
    if host is not None:
        chain = [host] + sorted(
            name for name, h in _CFG["hosts"].items()
            if h.get("via") == host)
        for name in chain:
            cwd_map = HOST_CWD.get(name) or {}
            if workflow in cwd_map:
                return cwd_map[workflow]
    return DEFAULT_CWD.get(workflow)
MARKER_RE = re.compile(_CFG["markers"]["pattern"])
LIVENESS_DOWN_AFTER_S = _CFG["liveness"]["down_after_s"]
# Tray liveness: the staleness bound for the tray
# beats the backchannel agent merges into its heartbeat.
TRAY_STALE_AFTER_S = _CFG["liveness"]["tray_stale_after_s"]
REBOOT_GRACE_S = _CFG["reboot"]["grace_s"]
# Checkpoint hold: the cooperative job-level
# pause contract — per-job venue hold file, the marker a held
# job prints, the exit code it stops with, the env var the
# transport workflows export the path under.
CHECKPOINT_EXIT_CODE = int(_CFG["checkpoint"]["exit_code"])
CHECKPOINT_MARKER = _CFG["checkpoint"]["marker"]
CHECKPOINT_ENV_VAR = _CFG["checkpoint"]["env_var"]
CHECKPOINT_HOLDS_DIR = dict(_CFG["checkpoint"]["holds_dir"])
# Host drain: the checkpoint window a
# deliberate host drain waits out (per lane when overridden),
# and the staleness bound for the host guard's heartbeat beats.
DRAIN_WINDOW_S = _CFG["drain"]["window_s"]
DRAIN_PER_LANE_WINDOW_S = dict(_CFG["drain"]["per_lane_window_s"])
DRAIN_GUARD_STALE_S = _CFG["drain"]["guard_stale_after_s"]
DRAIN_POLL_S = 2  # drain wait-loop poll cadence (tests may lower)
# Controlled power (spec 042): the
# expected-return window a reboot opens at signal and the
# observed silence a poweroff needs before CONFIRMED-DOWN.
POWER_RETURN_WINDOW_S = _CFG["power"]["return_window_s"]
POWER_CONFIRM_DOWN_S = _CFG["power"]["confirm_down_s"]
# Fleet downtime (spec 042): the
# escalation push registration (owner ruling D4: the main
# chat, escalation only) and the per-host exception flags
# (roaming / off_fleet) with NEEDS-PHYSICAL owners.
DOWNTIME_ESCALATION_CHATS = list(
    _CFG["downtime"]["escalation_chats"])
DOWNTIME_LADDER_BUDGET_S = _CFG["downtime"]["ladder_budget_s"]
DOWNTIME_LADDER_BACKOFF_S = list(
    _CFG["downtime"]["ladder_backoff_s"])
DOWNTIME_SLOW_REPROBE_S = _CFG["downtime"]["slow_reprobe_s"]
HOST_WOL = {n: dict(h["wol"]) for n, h in _CFG["hosts"].items()
            if h.get("wol")}
HOST_ROAMING = {n: bool(h.get("roaming"))
                for n, h in _CFG["hosts"].items()}
HOST_OFF_FLEET = {n: bool(h.get("off_fleet"))
                  for n, h in _CFG["hosts"].items()}
HOST_PHYSICAL_OWNER = {n: h.get("physical_owner")
                       for n, h in _CFG["hosts"].items()
                       if h.get("physical_owner")}
# Priority optimizer: auto-assigned effective
# priorities are capped at the ceiling (a human-set priority
# above it is unreachable by any auto job) and age +1 per step.
OPTIMIZER_CEILING = int(_CFG["dispatch"]["optimizer_ceiling"])
OPTIMIZER_AGING_STEP_MIN = _CFG["dispatch"]["optimizer_aging_step_min"]
# Lane priority lock: a lock taken
# without --ttl-min gets the default TTL; no lock may exceed
# the maximum. Expiry is what keeps a forgotten claim from
# squatting a lane forever.
LOCK_DEFAULT_TTL_MIN = int(_CFG["lock"]["default_ttl_min"])
LOCK_MAX_TTL_MIN = int(_CFG["lock"]["max_ttl_min"])
# Adaptive lanes: the resolved profile surface —
# per-lane resource class and duration band for auto routing,
# and the routing knobs. _CFG["lanes"] is already the ACTIVE
# profile's enabled lanes (config resolution).
LANE_CLASS = {n: l.get("resource_class", "any")
              for n, l in _CFG["lanes"].items()}
LANE_BAND = {n: tuple(l.get("duration_band") or (None, None))
             for n, l in _CFG["lanes"].items()}
LANE_PIN = {n: l.get("workflow") for n, l in _CFG["lanes"].items()}
# Spec 048: the additive per-lane workflow
# allowlist. Absent in config means an empty mapping here, so
# the lane serves exactly its host's workflows, as before.
# Config validation guarantees an addition never overlaps the
# host's workflows, so every effective route has exactly one
# declaration.
LANE_WORKFLOW_ADDITIONS = {
    n: dict(l.get("additional_workflow_allowlist") or {})
    for n, l in _CFG["lanes"].items()}
ACTIVE_PROFILE = _CFG.get("active_lane_profile", "fleet-default")
LANES_AUTO_DEFAULT = bool(_CFG.get("lanes_auto_default", False))
CAPABILITY_MAX_AGE_MIN = int(_CFG.get("lanes_capability_max_age_min", 60))

# Host routing: a job names a lane; the
# lane's host is the venue. A workflow neither the host nor
# the lane's own additions (spec 048) serve is refused at
# submit/adopt — never silently rerouted to another venue.
LANE_HOST = {n: l["host"] for n, l in _CFG["lanes"].items()}
HOST_TYPE = {n: h["type"] for n, h in _CFG["hosts"].items()}
HOST_VIA = {n: h.get("via") for n, h in _CFG["hosts"].items()}
HOST_WORKFLOWS = {n: dict(h.get("workflows") or {})
                  for n, h in _CFG["hosts"].items()}
HOST_IDENTITY = {n: list(h.get("identity")
                         or _gk_config.IDENTITY_BY_TYPE[h["type"]])
                 for n, h in _CFG["hosts"].items()}
HOST_IMAGE = {n: h.get("image") for n, h in _CFG["hosts"].items()}


def route_check(lane, workflow):
    """(host, kind) if this lane serves this workflow, else None.

    The single routing choke point: submit and adopt (through
    route_refusal), auto routing, the checkpoint hold-signal
    writer, and the capability probe all ask here, so they can
    never disagree about a route. A lane may pin itself to one
    workflow (lanes.profiles.<p>.<lane>.workflow); a pinned
    lane serves no other workflow, exactly like a host that
    does not serve it — the job is refused, never silently
    rerouted. Unpinned (or pinned to this workflow), the
    effective allowlist is the host's workflows union the
    lane's additional_workflow_allowlist (spec 048), host
    checked first; validation rejects any overlap, so the
    order can never change a kind. Dispatch does not
    revalidate a queued job's route: admission is decided
    here, at submit/adopt/auto time, and a later config edit
    neither strands nor reroutes work already queued."""
    host = LANE_HOST.get(lane)
    if host is None:
        return None
    pin = LANE_PIN.get(lane)
    if pin is not None and pin != workflow:
        return None
    kind = HOST_WORKFLOWS.get(host, {}).get(workflow)
    if kind is None:
        kind = LANE_WORKFLOW_ADDITIONS.get(lane, {}).get(workflow)
    return (host, kind) if kind else None


# --- Small helpers ---------------------------------------------------------

def now_dt():
    return datetime.now(timezone.utc)


def now_iso():
    return now_dt().strftime("%Y-%m-%dT%H:%M:%SZ")


def now_ms_iso():
    """Wall clock, millisecond ISO: the job-timings/1 stamp form.
    Legacy record fields keep their second-resolution meanings."""
    return now_dt().strftime("%Y-%m-%dT%H:%M:%S.%f")[:23] + "Z"


def _job_timings(job):
    """The record's job-timings/1 dict, or None. Closure merges
    into an existing dict only: a record dispatched before the
    schema, or carrying anything else, is never backfilled."""
    t = job.get("timings")
    if isinstance(t, dict) and t.get("schema") == "job-timings/1" \
            and t.get("backend") == "syncyard":
        return t
    return None


def parse_iso(s):
    if not s:
        return None
    try:
        return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc)
    except ValueError:
        try:
            return datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            return None


def minutes_between(a, b):
    if a is None or b is None:
        return None
    return (b - a).total_seconds() / 60.0


def hlog(msg):
    """Append one line to the human-readable gatekeeper log, rotating at
    HLOG_MAX_BYTES (one backup kept). Best-effort by design: a logging
    failure must never break a sweep, so every error is swallowed."""
    try:
        if os.path.isfile(HLOG) and os.path.getsize(HLOG) > HLOG_MAX_BYTES:
            os.replace(HLOG, HLOG + ".1")
        with open(HLOG, "a", encoding="utf-8") as f:
            f.write("%s %s\n" % (now_iso(), msg))
    except OSError:
        pass


def _write_verified_bytes(path, data, attempts=8):
    """WRITE-VERIFY-RETRY: write data to path with
    unbuffered syscalls, fsync, then READ BACK and byte-compare.
    Retries with backoff (0.25s doubling, capped at 8s). Returns True
    only when the bytes on disk are exactly the bytes given - the VM
    write restriction can drop a buffered write silently and leave a
    0-byte file standing, so an unverified success is never trusted.
    Returns False after the bounded retries are exhausted."""
    for i in range(attempts):
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                         0o644)
            try:
                view = memoryview(data)
                while view:
                    n = os.write(fd, view)
                    view = view[n:]
                os.fsync(fd)
            finally:
                os.close(fd)
            with open(path, "rb") as f:
                back = f.read()
            if back == data and len(back) > 0:
                return True
        except OSError:
            pass
        if i + 1 < attempts:
            time.sleep(min(0.25 * (2 ** i), 8.0))
    return False


def _append_verified(path, line, attempts=8):
    """Append one line and verify it landed (file size grows by
    exactly len(line)); same retry discipline as
    _write_verified_bytes. Returns True only when verified."""
    data = line.encode("utf-8")
    for i in range(attempts):
        try:
            before = os.path.getsize(path) if os.path.isfile(path) else 0
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                         0o644)
            try:
                view = memoryview(data)
                while view:
                    n = os.write(fd, view)
                    view = view[n:]
                os.fsync(fd)
            finally:
                os.close(fd)
            if os.path.getsize(path) == before + len(data):
                return True
        except OSError:
            pass
        if i + 1 < attempts:
            time.sleep(min(0.25 * (2 ** i), 8.0))
    return False


def ledger(event, **kw):
    rec = {"ts": now_iso(), "event": event}
    rec.update(kw)
    line = json.dumps(rec, sort_keys=True) + "\n"
    if not _append_verified(LEDGER, line):
        raise IOError("ledger append could not be verified after "
                      "retries: %s" % event)
    return rec


def ledger_soft(event, **kw):
    """Non-raising ledger for ADVISORY events (audit F4): watermark
    records, watch-state notices, log-harvest notes — observations
    whose loss must never abort a sweep pass mid-flight during a
    write-denial wave. The failure is logged loudly to the human
    log and False is returned. Safety-critical events (dispatch,
    deletion, control records) keep the raising ledger() form: a
    state change that cannot be recorded must stop its caller."""
    try:
        ledger(event, **kw)
        return True
    except (IOError, OSError) as exc:
        hlog("LEDGER_SOFT_FAILED event=%s error=%s" % (event, exc))
        return False


def job_path(job_id):
    return os.path.join(QUEUE_DIR, job_id + ".json")


def pause_state():
    """The pause record, or None when not paused. The file's mere
    existence means paused (a corrupt record still pauses — the
    operator's intent is the safe side)."""
    if not os.path.isfile(PAUSE_FILE):
        return None
    try:
        with open(PAUSE_FILE, encoding="utf-8") as f:
            rec = json.load(f)
        return rec if isinstance(rec, dict) else {"ts": None, "reason": ""}
    except (OSError, ValueError):
        return {"ts": None, "reason": ""}


def pause_record():
    """The normalized pause/focus record, or
    None when not paused. Every field of the stored record is
    preserved; the normalized view adds the superset-schema
    fields with defaults. A legacy record carrying a single
    `except_key` string (the fleet's 2026-11-01 pause shape)
    normalizes to focused mode with that key as a one-element
    key list, so the exception the record itself names is
    effective under the new reader."""
    rec = pause_state()
    if rec is None:
        return None
    out = dict(rec)
    keys = [str(k) for k in (rec.get("except_keys") or [])]
    legacy = rec.get("except_key")
    if legacy and str(legacy) not in keys:
        keys.append(str(legacy))
    out["except_keys"] = keys
    out["except_programs"] = [str(p)
                              for p in (rec.get("except_programs") or [])]
    out["except_chats"] = [str(c)
                           for c in (rec.get("except_chats") or [])]
    out["drain"] = bool(rec.get("drain"))
    focused = bool(keys or out["except_programs"] or out["except_chats"])
    out["mode"] = "focused" if focused else "paused"
    return out


def focus_match(job, rec):
    """The selector admitting this job under a pause/focus
    record, or None. A key selector matches
    on equality or prefix, so a chat can focus a whole job
    family with one selector."""
    if rec is None:
        return None
    key = str(job.get("key") or "")
    for sel in rec.get("except_keys") or []:
        if key == sel or key.startswith(sel):
            return "key:" + sel
    program = job.get("program")
    if program and program in (rec.get("except_programs") or []):
        return "program:" + str(program)
    chat = job.get("notify_chat")
    if chat and chat in (rec.get("except_chats") or []):
        return "chat:" + str(chat)
    return None


def selectors_text(rec):
    """A compact rendering of a focus record's selector set,
    for status banners and command output."""
    parts = (["key=%s" % k for k in rec.get("except_keys") or []]
             + ["program=%s" % p
                for p in rec.get("except_programs") or []]
             + ["chat=%s" % c for c in rec.get("except_chats") or []])
    return ", ".join(parts) if parts else "(none)"


# --- Live priority + the optimizer

def _prio(job):
    """The record's nominal priority as an int (absent or
    malformed reads as 0 — pre-records carry none)."""
    try:
        return int(job.get("priority") or 0)
    except (TypeError, ValueError):
        return 0


def _auto_base(job):
    """Optimizer base from the declared expectation:
    short jobs first; an undeclared expectation counts as the
    conservative 180 minutes."""
    exp = job.get("expected_min")
    e = 180 if exp is None else exp
    if e <= 2:
        return 50
    if e <= 10:
        return 40
    if e <= 30:
        return 30
    if e <= 120:
        return 20
    return 10


def auto_priority(job, now):
    """The optimizer's effective priority for an auto job
   : base + lane-fit bonus + aging, capped at the
    ceiling. A pure function of the record and the evaluation
    instant — it writes nothing, so it can never go stale and
    never overrides a human value (it is not applied to
    human-set jobs at all)."""
    exp = job.get("expected_min")
    fit = 0
    if exp is not None:
        w2 = QUEUED_WM.get(job.get("lane"), (0, 0))[1]
        if w2 and exp <= w2:
            fit = 5
    waited = minutes_between(parse_iso(job.get("created_at")), now)
    aging = 0
    if waited is not None and waited > 0:
        aging = int(waited // OPTIMIZER_AGING_STEP_MIN)
    return min(OPTIMIZER_CEILING, _auto_base(job) + fit + aging)


def effective_priority(job, now):
    """(value, source) used for ordering: a human job's pinned
    nominal value; an auto job's optimizer-assigned value."""
    if job.get("priority_source") == "human":
        return _prio(job), "human"
    return auto_priority(job, now), "auto"


def dispatch_sort_key(job, now):
    """The unified dispatch order: effective priority
    descending, then human before auto at equal value, then
    created_at. Admission (pause/focus/drain, host holds) is
    decided before ordering and is never overridden by it."""
    value, source = effective_priority(job, now)
    return (-value, 0 if source == "human" else 1,
            job.get("created_at") or "")


def _write_text_file(path, text):
    """Write a small text file through the write-verify-retry path
    landed by atomic swap: the payload
    is verified in a temp file in the same directory and renamed
    over the target, so the target is never opened for writing and
    a failed write leaves the prior content standing. Raises
    IOError when the write cannot be verified - a pause/stop record
    that silently did not land is a safety failure, not a soft
    one."""
    data = text.encode("utf-8")
    directory = os.path.dirname(path) or "."
    tmp = os.path.join(directory, ".%s.%d.tmp"
                       % (os.path.basename(path), os.getpid()))
    try:
        if _write_verified_bytes(tmp, data):
            try:
                os.replace(tmp, path)
                with open(path, "rb") as f:
                    if f.read() == data:
                        _fsync_dir(directory)
                        return
            except OSError:
                pass
        raise IOError("could not write verified file: %s" % path)
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def _write_pause_record(rec):
    """Write the pause/focus record through the same verified
    write as every other control file; False (with the error
    printed) when the write did not verify."""
    try:
        _write_text_file(PAUSE_FILE,
                         json.dumps(rec, indent=2, sort_keys=True))
    except (OSError, subprocess.SubprocessError) as exc:
        print("ERROR: could not write the pause file (%s). The "
              "change is NOT in effect." % exc)
        return False
    return True


def cmd_pause(args):
    cur = pause_state()
    drain = bool(getattr(args, "drain", False))
    if cur is not None:
        if drain and not cur.get("drain"):
            # an immediate pause becomes a
            # draining one in place; every other field of the
            # record (focus selectors included) is preserved.
            cur["drain"] = True
            cur["drain_since"] = now_iso()
            if not _write_pause_record(cur):
                return 1
            ledger("drain_started", reason=cur.get("reason", ""))
            hlog("DRAINING at %s (pause record updated in place)"
                 % cur["drain_since"])
            print("DRAINING at %s — executing jobs finish, "
                  "nothing new dispatches, then the pause "
                  "settles." % cur["drain_since"])
            return 0
        print("ALREADY PAUSED since %s reason=%s"
              % (cur.get("ts"), cur.get("reason") or ""))
        return 0
    rec = {"ts": now_iso(), "reason": args.reason or ""}
    if drain:
        rec["drain"] = True
        rec["drain_since"] = now_iso()
    if not _write_pause_record(rec):
        return 1
    ledger("paused", reason=rec["reason"], drain=drain)
    hlog("PAUSED at %s reason=%s" % (rec["ts"], rec["reason"]))
    if drain:
        print("PAUSED at %s — DRAINING: executing jobs finish, "
              "nothing new dispatches, then the pause settles."
              % rec["ts"])
    else:
        print("PAUSED at %s — dispatch of program jobs is held; "
              "maintenance jobs still dispatch; the watch pass "
              "continues." % rec["ts"])
    return 0


def cmd_focus(args):
    keys = list(args.except_key or [])
    programs = list(args.except_program or [])
    chats = list(args.except_chat or [])
    if not (keys or programs or chats):
        print("REFUSED: focus needs at least one selector "
              "(--except-key, --except-program or --except-chat); "
              "an empty selector set would hold everything, "
              "which is plain 'gk pause'.")
        return 2
    rec = pause_state() or {}
    rec.setdefault("ts", now_iso())
    if args.reason:
        rec["reason"] = args.reason
    rec.setdefault("reason", "")
    rec["except_keys"] = keys
    rec["except_programs"] = programs
    rec["except_chats"] = chats
    if getattr(args, "drain", False) and not rec.get("drain"):
        rec["drain"] = True
        rec["drain_since"] = now_iso()
    if not _write_pause_record(rec):
        return 1
    norm = pause_record()
    ledger("focused", selectors=selectors_text(norm),
           reason=rec.get("reason", ""))
    hlog("FOCUSED at %s selectors=%s"
         % (now_iso(), selectors_text(norm)))
    print("FOCUSED at %s — only jobs matching [%s] dispatch; "
          "maintenance jobs still flow%s."
          % (rec["ts"], selectors_text(norm),
             "; draining toward the focus set" if rec.get("drain")
             else ""))
    return 0


# --- Lane priority lock -------------------------------------------
#
# LOCKS.json beside PAUSED.json: a flat mapping of lane ->
# {program, state, acquired_at, expires_at, ttl_min, reason,
# notify_chat}. One record per lane makes "one holder per lane"
# structural. Stored states are lowercase ("active" /
# "suspended"); status renders them uppercase. Every mutation
# goes through the verified write; a failed write leaves
# the prior file byte-identical and nothing is ledgered as done.
#
# Actor discipline is uniform across the lock verbs: --program
# names the ACTOR. Actor == holder is the normal path; actor !=
# holder is refused (exit 3, naming holder, state, expiry)
# unless --force — the operator override — which is ledgered
# distinctly and noticed to the holder's chat.

LOCK_STATES = ("active", "suspended")


def load_locks():
    """The lane-lock state. A missing
    file means no locks — the pre-015 world, behaviorally
    identical. A corrupt file also reads as no locks rather
    than crashing every command (the load_hosts_state
    tolerance): lock claims are re-acquirable, a wedged reader
    helps no one. An unreadable state value normalizes to
    "active" — fail-closed: a lock whose state cannot be read
    still enforces."""
    try:
        with open(LOCKS_FILE, encoding="utf-8") as f:
            raw = json.load(f)
    except (OSError, ValueError):
        return {}
    if not isinstance(raw, dict):
        return {}
    out = {}
    for lane, rec in raw.items():
        if not isinstance(rec, dict) or not rec.get("program"):
            continue
        r = dict(rec)
        r["state"] = r.get("state") if r.get("state") in LOCK_STATES \
            else "active"
        out[str(lane)] = r
    return out


def _write_locks_record(state):
    """Write LOCKS.json through the same verified write as
    every other control file; False (with the error printed)
    when the write did not verify."""
    try:
        _write_text_file(LOCKS_FILE,
                         json.dumps(state, indent=2, sort_keys=True))
    except (OSError, subprocess.SubprocessError) as exc:
        print("ERROR: could not write the locks file (%s). The "
              "change is NOT in effect." % exc)
        return False
    return True


def _holder_chat(program, jobs=None):
    """The notify chat a program most recently registered on
    one of its jobs, or None — the address lock notices
    (expiry, override release, override suspend/resume) are
    owed to."""
    if jobs is None:
        jobs = load_jobs()
    best = None
    for j in jobs:
        if j.get("program") == program and j.get("notify_chat"):
            if best is None or (j.get("created_at") or "") \
                    >= (best.get("created_at") or ""):
                best = j
    return best.get("notify_chat") if best else None


def _lock_expiry_iso(minutes):
    return (now_dt() + timedelta(minutes=float(minutes))).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def _ttl_value(minutes):
    """A TTL as stored: an int when integral (the common
    case), else the float as given."""
    f = float(minutes)
    return int(f) if f == int(f) else f


def _lock_refusal(lane, rec):
    return ("REFUSED: lane %s is locked by %s (state=%s, "
            "expires %s)" % (lane, rec.get("program"),
                             str(rec.get("state") or "active").upper(),
                             rec.get("expires_at") or "?"))


def expire_locks(jobs=None):
    """Remove past-due locks and return the
    effective lock map. Evaluated at the head of the dispatch
    pass and on entry to the lock/unlock commands — never by
    a separate timer. SUSPENDED locks expire on the same
    clock as ACTIVE ones. The removal persists BEFORE
    `lock_expired` ledgers; if the persist write cannot be
    verified, the expiry does not take effect (the unexpired
    map is returned and the lock keeps enforcing) — an
    unlanded expiry must not silently free a lane."""
    locks = load_locks()
    if not locks:
        return locks
    now = now_dt()
    expired = [lane for lane in sorted(locks)
               if parse_iso(locks[lane].get("expires_at")) is not None
               and parse_iso(locks[lane].get("expires_at")) <= now]
    if not expired:
        return locks
    remaining = {k: v for k, v in locks.items() if k not in expired}
    if not _write_locks_record(remaining):
        hlog("LOCK_EXPIRE_WRITE_FAILED lanes=%s — the locks stand"
             % ",".join(expired))
        return locks
    for lane in expired:
        rec = locks[lane]
        kw = {"lane": lane, "program": rec.get("program"),
              "state": rec.get("state"),
              "expires_at": rec.get("expires_at")}
        chat = rec.get("notify_chat") or _holder_chat(
            rec.get("program"), jobs)
        if chat:
            kw["notify_chat"] = chat
        ledger("lock_expired", **kw)
        hlog("LOCK EXPIRED lane=%s holder=%s"
             % (lane, rec.get("program")))
    return remaining


def locks_section_lines(locks=None):
    """The LOCKS section: one line per lock
    — lane, holder, state, acquired, expires, reason — or
    `none`. Shared by `gk status` (all modes) and
    `gk lock --list`."""
    if locks is None:
        locks = load_locks()
    lines = ["LOCKS:"]
    if not locks:
        lines.append("  none")
        return lines
    for lane in sorted(locks):
        rec = locks[lane]
        lines.append(
            "  lock lane=%s holder=%s state=%s acquired=%s "
            "expires=%s reason=%s"
            % (lane, rec.get("program"),
               str(rec.get("state") or "active").upper(),
               rec.get("acquired_at") or "?",
               rec.get("expires_at") or "?",
               rec.get("reason") or ""))
    return lines


def _lock_set_state(lane, locks, existing, actor, target, force):
    """Suspend/resume one lock under the
    uniform actor discipline."""
    verb = "suspend" if target == "suspended" else "resume"
    if existing is None:
        print("lane %s: no lock in effect — nothing to %s"
              % (lane, verb))
        return 0
    holder = existing.get("program")
    override = actor != holder
    if override and not force:
        print(_lock_refusal(lane, existing)
              + " — only the holder may %s it (or pass --force "
                "as the operator override)." % verb)
        return 3
    if existing.get("state") == target:
        print("lane %s: the lock held by %s is already %s"
              % (lane, holder, target.upper()))
        return 0
    rec = dict(existing)
    rec["state"] = target
    locks[lane] = rec
    if not _write_locks_record(locks):
        return 1
    kw = {"lane": lane, "program": holder, "actor": actor,
          "override": override}
    if override:
        chat = existing.get("notify_chat") or _holder_chat(holder)
        if chat:
            kw["notify_chat"] = chat
    ledger("lock_suspended" if target == "suspended"
           else "lock_resumed", **kw)
    hlog("LOCK %s lane=%s holder=%s actor=%s"
         % (target.upper(), lane, holder, actor))
    print("LOCK %s lane=%s holder=%s%s"
          % (target.upper(), lane, holder,
             " (operator override by %s)" % actor if override
             else ""))
    return 0


def cmd_lock(args):
    """Acquire, renew, suspend, resume, or list lane locks
   ."""
    if getattr(args, "list", False):
        for line in locks_section_lines(expire_locks()):
            print(line)
        return 0
    lane = getattr(args, "lane", None)
    if not lane:
        print("ERROR: --lane is required (or use --list)")
        return 2
    if lane not in LANES:
        print("ERROR: unknown lane %r (lanes: %s)"
              % (lane, ", ".join(LANES)))
        return 2
    suspend = bool(getattr(args, "suspend", False))
    resume = bool(getattr(args, "resume", False))
    if suspend and resume:
        print("REFUSED: --suspend and --resume are "
              "alternatives; pass one.")
        return 2
    locks = expire_locks()
    existing = locks.get(lane)
    actor = getattr(args, "program", None)
    if suspend or resume:
        return _lock_set_state(
            lane, locks, existing, actor,
            "suspended" if suspend else "active",
            bool(getattr(args, "force", False)))
    # Acquire / renew.
    if not actor:
        print("ERROR: --program is required to acquire a lock "
              "(it names the holder)")
        return 2
    ttl_given = getattr(args, "ttl_min", None)
    if ttl_given is not None and not (
            1 <= float(ttl_given) <= LOCK_MAX_TTL_MIN):
        print("REFUSED: --ttl-min %s is outside [1, %s] "
              "(lock.max_ttl_min)" % (ttl_given, LOCK_MAX_TTL_MIN))
        return 3
    if existing is not None and existing.get("program") != actor:
        print(_lock_refusal(lane, existing)
              + " — a lock is held in both the ACTIVE and "
                "SUSPENDED states; the holder's release, an "
                "operator override, or expiry ends it.")
        return 3
    chat = _holder_chat(actor)
    if existing is not None:
        # Same-holder re-acquire = renewal: the TTL
        # extends from now, the state is preserved (a
        # suspended lock stays suspended), the reason is
        # replaced only when a new one is given.
        ttl = ttl_given if ttl_given is not None \
            else existing.get("ttl_min") or LOCK_DEFAULT_TTL_MIN
        rec = dict(existing)
        rec["ttl_min"] = _ttl_value(ttl)
        rec["expires_at"] = _lock_expiry_iso(ttl)
        rec["renewed_at"] = now_iso()
        if getattr(args, "reason", ""):
            rec["reason"] = args.reason
        if chat:
            rec["notify_chat"] = chat
        locks[lane] = rec
        if not _write_locks_record(locks):
            return 1
        ledger("lock_renewed", lane=lane, program=actor,
               ttl_min=rec["ttl_min"], expires_at=rec["expires_at"],
               state=rec.get("state"))
        print("LOCK RENEWED lane=%s holder=%s state=%s "
              "expires=%s" % (lane, actor,
                              str(rec.get("state") or "active").upper(),
                              rec["expires_at"]))
        return 0
    ttl = ttl_given if ttl_given is not None \
        else LOCK_DEFAULT_TTL_MIN
    rec = {"program": actor, "state": "active",
           "acquired_at": now_iso(),
           "expires_at": _lock_expiry_iso(ttl),
           "ttl_min": _ttl_value(ttl),
           "reason": getattr(args, "reason", "") or "",
           "notify_chat": chat}
    locks[lane] = rec
    if not _write_locks_record(locks):
        return 1
    ledger("lock_acquired", lane=lane, program=actor,
           ttl_min=rec["ttl_min"], expires_at=rec["expires_at"],
           reason=rec["reason"])
    hlog("LOCKED lane=%s holder=%s expires=%s"
         % (lane, actor, rec["expires_at"]))
    print("LOCKED lane=%s holder=%s state=ACTIVE expires=%s "
          "ttl_min=%s" % (lane, actor, rec["expires_at"],
                          rec["ttl_min"]))
    return 0


def cmd_unlock(args):
    """Release a lane lock: the holder
    releases; anyone else needs --force (the operator
    override, ledgered distinctly and noticed to the
    holder). Effective at the next dispatch decision; a
    running run is never touched."""
    lane = args.lane
    locks = expire_locks()
    existing = locks.get(lane)
    if existing is None:
        print("lane %s: no lock in effect" % lane)
        return 0
    holder = existing.get("program")
    actor = getattr(args, "program", None)
    override = actor != holder
    if override and not getattr(args, "force", False):
        print(_lock_refusal(lane, existing)
              + " — only the holder may release it (or pass "
                "--force as the operator override).")
        return 3
    del locks[lane]
    if not _write_locks_record(locks):
        return 1
    if override:
        kw = {"lane": lane, "program": holder, "actor": actor}
        chat = existing.get("notify_chat") or _holder_chat(holder)
        if chat:
            kw["notify_chat"] = chat
        ledger("lock_released_override", **kw)
        hlog("LOCK RELEASED (override) lane=%s holder=%s "
             "actor=%s" % (lane, holder, actor))
        print("LOCK RELEASED lane=%s holder=%s (operator "
              "override by %s)" % (lane, holder, actor))
    else:
        ledger("lock_released", lane=lane, program=holder,
               actor=actor)
        hlog("LOCK RELEASED lane=%s holder=%s" % (lane, holder))
        print("LOCK RELEASED lane=%s holder=%s" % (lane, holder))
    return 0


def _find_job(jobs, ref):
    """Any job (any state) by id or key — the cmd_cancel lookup
    shape, shared by the record-targeting commands."""
    for j in jobs:
        if j["id"] == ref or j.get("key") == ref:
            return j
    return None


def _resume_job(jobref):
    """Job-level resume: clear the job's hold
    request and withdraw its hold signal on the venue. The job
    keeps its state — continuation is the owning chat's new
    submission, per the checkpoint contract. A hold raised
    host-side leaves no request on the record; a
    `held_at_checkpoint` job is releasable either way, so the
    withdrawal is queued regardless of which side raised the
    signal."""
    job = _find_job(load_jobs(), jobref)
    if job is None:
        print("no job %r (active or recent)" % jobref)
        return 4
    if not job.get("hold_requested") \
            and job["state"] != "held_at_checkpoint":
        print("job %s (key=%s, state=%s) has no hold requested — "
              "nothing to release"
              % (job["id"], job.get("key"), job["state"]))
        return 0
    job["hold_requested"] = False
    job["hold_released_at"] = now_iso()
    save_job(job)
    ledger("hold_released", job_id=job["id"], key=job.get("key"))
    sid, err = _submit_signal_job(job, hold=False)
    if err:
        print("hold released on the record for %s, but the signal "
              "withdrawal could not be queued: %s" % (job["id"], err))
        return 4
    print("HOLD RELEASED for %s (key=%s); withdrawal queued as "
          "%s. The job stays %s — resubmit to continue."
          % (job["id"], job.get("key"), sid, job["state"]))
    return 0


def cmd_resume(args):
    if getattr(args, "job", None):
        return _resume_job(args.job)
    if pause_state() is None:
        print("NOT PAUSED")
        return 0
    try:
        os.unlink(PAUSE_FILE)
    except OSError:
        try:
            subprocess.run(["/bin/sh", "-c", 'rm -f "$1"', "sh",
                            PAUSE_FILE], check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            # The fallback's failure is logged, never raised out of
            # the verb (audit F7): the caller still gets its say.
            hlog("RESUME marker unlink fallback failed for %s: %s"
                 % (PAUSE_FILE, exc))
    ledger("resumed")
    hlog("RESUMED at %s" % now_iso())
    print("RESUMED — dispatch is flowing again.")
    return 0


def stop_state():
    """The stop record, or None when not stopped. Like the pause, the
    file's mere existence means stopped."""
    if not os.path.isfile(STOP_FILE):
        return None
    try:
        with open(STOP_FILE, encoding="utf-8") as f:
            rec = json.load(f)
        return rec if isinstance(rec, dict) else {"ts": None, "reason": ""}
    except (OSError, ValueError):
        return {"ts": None, "reason": ""}


def _clear_marker(path):
    try:
        os.unlink(path)
    except OSError:
        try:
            subprocess.run(["/bin/sh", "-c", 'rm -f "$1"', "sh", path],
                           check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            # Logged, never raised (audit F7): a marker that could
            # not be cleared is an operator-visible log line, not a
            # crash in every caller of this helper.
            hlog("MARKER unlink fallback failed for %s: %s"
                 % (path, exc))


def cmd_start(_args):
    """Start: clear any stop and any pause — fully running."""
    cleared = []
    for path, name in ((STOP_FILE, "stop"), (PAUSE_FILE, "pause")):
        if os.path.isfile(path):
            _clear_marker(path)
            cleared.append(name)
    if not cleared:
        print("ALREADY RUNNING (no stop or pause in effect)")
        return 0
    ledger("started", cleared=cleared)
    hlog("STARTED at %s (cleared: %s)" % (now_iso(), ", ".join(cleared)))
    print("RUNNING — cleared %s. Dispatch and watch are live."
          % " + ".join(cleared))
    return 0


def cmd_stop(args):
    """Stop: the hard halt. Sweeps no-op (no budget spent, no watch,
    no dispatch) until `gk start`. Stronger than pause; jobs already
    dispatched are untouched, as always."""
    cur = stop_state()
    if cur is not None:
        print("ALREADY STOPPED since %s reason=%s"
              % (cur.get("ts"), cur.get("reason") or ""))
        return 0
    rec = {"ts": now_iso(), "reason": args.reason or ""}
    try:
        _write_text_file(STOP_FILE,
                         json.dumps(rec, indent=2, sort_keys=True))
    except (OSError, subprocess.SubprocessError) as exc:
        print("ERROR: could not write the stop file (%s). The stop is "
              "NOT in effect." % exc)
        return 1
    ledger("stopped", reason=rec["reason"])
    hlog("STOPPED at %s reason=%s" % (rec["ts"], rec["reason"]))
    print("STOPPED at %s — sweeps will no-op until `gk start`."
          % rec["ts"])
    return 0


def cmd_purge(args):
    """Purge housekeeping: remove terminal (completed/cancelled) job
    records, optionally only those older than N days from creation,
    and optionally archive the ledger to a fresh one. DRY RUN unless
    --yes. Active and submitted records are never touched."""
    jobs = load_jobs()
    targets = []
    for j in jobs:
        if j["state"] not in ("completed", "cancelled"):
            continue
        if args.older_than_days is not None:
            created = parse_iso(j.get("created_at"))
            age_min = minutes_between(created, now_dt())
            if age_min is None or age_min < args.older_than_days * 1440:
                continue
        targets.append(j)
    verb = "purged" if args.yes else "would purge"
    for j in targets:
        print("  %s %s key=%s state=%s"
              % (verb, j["id"], j["key"], j["state"]))
    if args.ledger:
        print("  %s the ledger (archive ledger.jsonl, start fresh)"
              % verb)
    if not targets and not args.ledger:
        print("PURGE: nothing matches (terminal states: completed, "
              "cancelled%s)"
              % ("" if args.older_than_days is None
                 else "; older than %s day(s) from creation"
                      % args.older_than_days))
        return 0
    if not args.yes:
        print("DRY RUN — nothing deleted. Re-run with --yes to purge "
              "%d job record(s)%s."
              % (len(targets), " and archive the ledger" if args.ledger
                 else ""))
        return 0
    removed = 0
    for j in targets:
        _clear_marker(os.path.join(QUEUE_DIR, j["id"] + ".json"))
        removed += 1
    archived = False
    if args.ledger and os.path.isfile(LEDGER):
        stamp = now_iso().replace(":", "").replace("-", "")
        dest = os.path.join(BASE, "ledger-archived-%s.jsonl" % stamp)
        os.replace(LEDGER, dest)
        open(LEDGER, "a", encoding="utf-8").close()
        archived = True
        print("  ledger archived to %s" % os.path.basename(dest))
    ledger("purged", jobs=removed, ledger_archived=archived)
    hlog("PURGED %d job record(s) at %s" % (removed, now_iso()))
    print("PURGED %d job record(s)%s."
          % (removed, "; ledger archived" if archived else ""))
    return 0


def _outbox_marker(path):
    """(line, byte-or-None) from an outbox cursor/read file, or None.
    Pre-2026-12-16 markers carry only {"line": N}; new markers also
    carry the byte offset of that line boundary, so a read seeks
    instead of scanning the whole (84 MB and growing) ledger."""
    try:
        with open(path, encoding="utf-8") as f:
            rec = json.load(f)
        line = int(rec["line"])
        byte = rec.get("byte")
        byte = int(byte) if byte is not None else None
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None
    if line < 0 or (byte is not None and byte < 0):
        return None
    return line, byte


def _ledger_tail(line, byte):
    """Complete ledger lines past (line, byte), plus the (line, byte)
    boundary this read observed. Append-only ledger, snapshot size
    taken once: events appended mid-read stay owed. Only newline-
    terminated lines are consumed, so a torn final append is re-read
    whole next pass instead of being acked past. A byte offset that
    no longer lands on a line boundary (truncation, replacement,
    corrupt marker) falls back to the line number and a full scan:
    the line stays the authority, the byte is only an accelerator."""
    try:
        f = open(LEDGER, "rb")
    except OSError:
        return [], 0, 0
    with f:
        size = os.fstat(f.fileno()).st_size
        start = None
        if byte is not None and byte <= size:
            if byte == 0:
                start = 0
            else:
                f.seek(byte - 1)
                if f.read(1) == b"\n":
                    start = byte
        if start is None:
            # Line-authoritative scan (legacy marker or bad byte).
            f.seek(0)
            seen, pos, out = 0, 0, []
            while pos < size:
                raw = f.readline(size - pos)
                if not raw.endswith(b"\n"):
                    break
                pos += len(raw)
                seen += 1
                if seen > line:
                    out.append(raw.decode("utf-8", "replace"))
            return out, seen, pos
        f.seek(start)
        data = f.read(size - start)
        cut = data.rfind(b"\n") + 1
        data = data[:cut]
        lines = data.decode("utf-8", "replace").splitlines(True)
        return lines, line + len(lines), start + cut


def _load_named_jobs(job_ids):
    """Full records for exactly these ids. save_job writes every
    record at job_path(id), so a named record is one open, not a
    parse of the whole queue (160 MB / 4,272 records at 2026-12-16).
    Ids that are not plain record names, unreadable records, and
    records whose own id disagrees with the filename are skipped,
    exactly as load_jobs skips what it cannot trust."""
    jobs = {}
    for jid in job_ids:
        if not isinstance(jid, str) or not jid or "/" in jid \
                or "\\" in jid or jid in (".", ".."):
            continue
        try:
            with open(job_path(jid), encoding="utf-8") as f:
                job = json.load(f)
        except (OSError, ValueError):
            continue
        if isinstance(job, dict) and job.get("id") == jid:
            jobs[jid] = job
    return jobs


def cmd_outbox(args):
    """Push-notification outbox. Reads ledger events past the stored
    cursor and prints, grouped by each job's notify_chat, the pushes
    owed: STARTED (with the job's expected length), COMPLETED
    (conclusion plus verdict highlights from the job's harvested
    markers), ESCALATED (W2 watermark). The cursor starts at the
    current ledger end the first time — history is never replayed.
    --ack advances the cursor once the caller has delivered the
    pushes; delivery itself is the caller's act (the coordination
    chat forwards each group into the named chat)."""
    marker = _outbox_marker(OUTBOX_CURSOR) \
        if os.path.isfile(OUTBOX_CURSOR) else None
    if marker is None:
        _lines, end_line, end_byte = _ledger_tail(0, 0)
        _write_text_file(OUTBOX_CURSOR,
                         json.dumps({"line": end_line, "byte": end_byte}))
        print("OUTBOX initialized at line %d (history not replayed)"
              % end_line)
        return 0
    cursor, cursor_byte = marker
    lines, end_line, end_byte = _ledger_tail(cursor, cursor_byte)
    if args.ack:
        if getattr(args, "force_ack", False):
            ack_line, ack_byte = end_line, end_byte
        else:
            # Ack only what the last plain read observed (OUTBOX_READ),
            # not the ledger end at ack time: events landing between a
            # read and its ack must stay owed, not be consumed
            # silently. A missing or corrupt read marker REFUSES the
            # ack (audit F3): silently falling back to the ledger end
            # would reintroduce the swallow this fix removed. The
            # operator override is the explicit --force-ack flag.
            read = _outbox_marker(OUTBOX_READ)
            if read is None:
                print("REFUSED OUTBOX ACK: no valid read marker at %s "
                      "— run a plain `outbox` read first so the ack "
                      "covers only what was observed, or pass "
                      "--force-ack to ack to the ledger end (%d) "
                      "explicitly." % (OUTBOX_READ, end_line))
                return 2
            ack_line, ack_byte = read
            if ack_line >= end_line:
                ack_line, ack_byte = end_line, end_byte
            elif ack_byte is not None:
                # Keep the accelerator only if it still proves out
                # as this line's boundary; otherwise the next read
                # re-derives it from the line number.
                _t, _l, _b = _ledger_tail(ack_line, ack_byte)
                if _l != end_line or _b != end_byte:
                    ack_byte = None
        rec = {"line": ack_line}
        if ack_byte is not None:
            rec["byte"] = ack_byte
        _write_text_file(OUTBOX_CURSOR, json.dumps(rec))
        print("OUTBOX ACK line=%d" % ack_line)
        return 0
    # Record the boundary this read observed, so a later --ack
    # advances the cursor only to here (see the note at
    # OUTBOX_CURSOR). The marker is advisory for ack; the listing is
    # the product, so a failed marker write warns and never fails
    # the read (audit F2 — during a write-denial wave the read itself
    # used to fail and no notifications could be listed at all).
    try:
        _write_text_file(OUTBOX_READ,
                         json.dumps({"line": end_line, "byte": end_byte}))
    except (IOError, OSError) as exc:
        print("WARNING: could not record the outbox read marker "
              "(%s); the listing stands, but a later --ack will "
              "refuse until a read marker lands." % exc,
              file=sys.stderr)
    events = []
    for raw in lines:
        try:
            ev = json.loads(raw)
        except ValueError:
            continue
        if isinstance(ev, dict):
            events.append(ev)
    jobs = _load_named_jobs({ev.get("job_id") for ev in events})
    groups = {}
    for ev in events:
        # Lane-lock notices: lock events
        # carry their notice address on the event itself —
        # there is no single job to look up — and are owed
        # exactly on expiry, on an override release, and on
        # an override suspend/resume. Same-holder actions
        # carry no address, so nothing self-notifies.
        evname = ev.get("event")
        if evname == "downtime_notify":
            # Spec 042 downtime pushes: the
            # event carries its own address (one event per
            # target chat per state transition), like the
            # lane-lock notices below.
            chat = ev.get("notify_chat")
            if chat:
                groups.setdefault(chat, []).append(
                    "[downtime] %s %s class=%s first-detected %s "
                    "last-seen-alive %s jobs affected %s record %s"
                    % (ev.get("host") or "?",
                       ev.get("transition") or "?",
                       ev.get("class") or "?",
                       ev.get("first_detected") or "?",
                       ev.get("last_seen_alive") or "unknown",
                       ev.get("jobs_affected", 0),
                       ev.get("record_id") or "?"))
            continue
        if evname in ("lock_expired", "lock_released_override",
                      "lock_suspended", "lock_resumed"):
            chat = ev.get("notify_chat")
            owed = bool(chat) and (
                evname in ("lock_expired", "lock_released_override")
                or ev.get("override"))
            if owed:
                head = "[%s] lock lane=%s" % (
                    ev.get("program") or "?", ev.get("lane") or "?")
                if evname == "lock_expired":
                    msg = ("%s EXPIRED at %s (was %s) — the lane "
                           "is released"
                           % (head, ev.get("expires_at") or "?",
                              str(ev.get("state") or "active").upper()))
                elif evname == "lock_released_override":
                    msg = ("%s RELEASED BY OPERATOR (actor=%s) — "
                           "your lock was released by someone else"
                           % (head, ev.get("actor") or "?"))
                elif evname == "lock_suspended":
                    msg = ("%s SUSPENDED BY %s — enforcement is "
                           "paused; the claim stands"
                           % (head, ev.get("actor") or "?"))
                else:
                    msg = ("%s RESUMED BY %s — enforcement is "
                           "active again"
                           % (head, ev.get("actor") or "?"))
                groups.setdefault(chat, []).append(msg)
            continue
        job = jobs.get(ev.get("job_id") or "")
        if not job or not job.get("notify_chat"):
            continue
        head = "[%s] %s" % (job["program"], job["key"])
        msg = None
        if (ev.get("event") == "state_change"
                and ev.get("to_status") == "in_progress"):
            exp = job.get("expected_min")
            msg = "%s STARTED run %s%s" % (
                head, ev.get("run_id"),
                (" expected ~%g min" % exp) if exp else "")
        elif (ev.get("event") == "state_change"
                and ev.get("to_status") == "completed"):
            if job.get("state") == "held_at_checkpoint":
                # a checkpoint hold is never
                # reported as a completion (or a failure).
                msg = ("%s HELD_AT_CHECKPOINT run %s conclusion=%s "
                       "— the job stopped itself cooperatively; "
                       "resubmit to continue"
                       % (head, ev.get("run_id"),
                          ev.get("conclusion") or "?"))
            else:
                marks = job.get("markers") or []
                hl = [m for m in marks
                      if ("RESULT" in m or "VERDICT" in m)][:3]
                msg = "%s COMPLETED run %s conclusion=%s markers=%d%s" % (
                    head, ev.get("run_id"), ev.get("conclusion") or "?",
                    len(marks),
                    (" | " + " ;; ".join(hl)) if hl
                    else (" | verdict pending harvest" if not marks
                          else ""))
        elif (ev.get("event") == "watermark_escalation"
                and ev.get("level") == "W2"):
            msg = "%s ESCALATED W2 %s run %s age=%s min" % (
                head, ev.get("classification"), ev.get("run_id"),
                ev.get("age_min"))
        elif ev.get("event") == "staging_hash_mismatch":
            # Staging store (D8): a mismatch is an operator-visible
            # verdict, pushed like any other.
            msg = ("%s STAGING HASH MISMATCH file=%s recorded=%s "
                   "pulled=%s — nothing delivered; the staged copy "
                   "was moved to quarantine"
                   % (head, ev.get("filename"),
                      str(ev.get("recorded_sha256") or "?")[:12],
                      str(ev.get("pulled_sha256") or "none")[:12]))
        elif ev.get("event") == "staging_expired":
            msg = ("%s STAGING EXPIRED file=%s — the sweeper "
                   "deleted the staged copy at TTL before harvest; "
                   "recovery is rerunning the producing job"
                   % (head, ev.get("filename")))
        elif ev.get("event") == "staging_missing":
            msg = ("%s STAGING MISSING file=%s — the staged copy "
                   "is absent with no tombstone and no quarantine "
                   "record (checks: %s)"
                   % (head, ev.get("filename"),
                      ev.get("checks") or "?"))
        elif ev.get("event") == "interrupted":
            # the job's host went down mid-flight.
            msg = ("%s INTERRUPTED run %s — host %s going down at %s "
                   "(trigger=%s)" % (
                       head, ev.get("run_id"), ev.get("host"),
                       ev.get("ts"), ev.get("trigger")))
        if msg:
            groups.setdefault(job["notify_chat"], []).append(msg)
    if not groups:
        print("OUTBOX empty")
        return 0
    for chat in sorted(groups):
        print("NOTIFY %s" % chat)
        for msg in groups[chat]:
            print("  %s" % msg)
    return 0


def _record_bytes_valid(data):
    """True when data is a non-empty JSON record. Used by save_job's
    failure cleanup to tell a valid older record (leave standing)
    from a 0-byte/partial husk (remove)."""
    if not data:
        return False
    try:
        json.loads(data.decode("utf-8"))
        return True
    except (ValueError, UnicodeDecodeError):
        return False


def save_job(job):
    """Persist a job record under WRITE-VERIFY-RETRY + ATOMIC SWAP
   : the payload is written to a unique
    temp file and read back byte-for-byte; ONLY an atomic rename
    (os.replace) ever changes the record at its final path, and the
    renamed content is verified there. The final path is NEVER opened
    for writing: the pre-fallback wrote it directly with
    O_TRUNC, so a wave-killed direct write destroyed the standing
    valid record before verification could fail (the losses of
    2026-10-28 01:53-02:23Z and 12:08Z). If no attempt lands, raise
    IOError with the prior record (if any) standing untouched - for
    an update, the old state remains the truth on disk and the next
    pass retries; for a new record, nothing stands at the final path
    at all, so no husk can exist."""
    payload = json.dumps(job, indent=2, sort_keys=True).encode("utf-8")
    final = job_path(job["id"])
    tmps = []
    try:
        for i in range(8):
            tmp = os.path.join(
                QUEUE_DIR, ".%s.%d.%d.%s.tmp"
                % (job["id"], os.getpid(), i, uuid.uuid4().hex[:6]))
            tmps.append(tmp)
            if _write_verified_bytes(tmp, payload):
                try:
                    os.replace(tmp, final)
                except OSError:
                    pass
                else:
                    try:
                        with open(final, "rb") as f:
                            landed = f.read()
                    except OSError:
                        landed = None
                    if landed == payload:
                        _fsync_dir(QUEUE_DIR)
                        return
            if i + 1 < 8:
                time.sleep(min(0.25 * (2 ** i), 8.0))
        raise IOError("save_job could not verify a write for job %s"
                      % job["id"])
    finally:
        for t in tmps:
            try:
                os.unlink(t)
            except OSError:
                pass


def _fsync_dir(path):
    """Best-effort fsync of a directory so a rename inside it is
    durable. Never raises."""
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def save_job_safe(job, context):
    """save_job for sweep-internal state updates:
    a single record's failed save must not kill the whole pass. On
    failure the event is ledgered and logged loudly and False is
    returned; the state on disk remains the older truth and the next
    sweep re-derives GitHub-side state and retries the update. The
    caller decides what a False means for its own step (the dispatch
    path treats a failed pre-dispatch save as skip-this-job: never
    dispatch what could not be recorded first)."""
    try:
        save_job(job)
        return True
    except (IOError, OSError) as exc:
        try:
            ledger("save_failed", job_id=job["id"], key=job.get("key"),
                   context=context, error=str(exc)[:200])
        except Exception:
            pass
        hlog("SAVE_FAILED job=%s context=%s error=%s"
             % (job["id"], context, exc))
        print("ERROR: save failed for job %s (%s); the sweep "
              "continues and the update retries next pass"
              % (job["id"], context), file=sys.stderr)
        return False


def load_jobs():
    jobs = []
    if not os.path.isdir(QUEUE_DIR):
        return jobs
    for name in sorted(os.listdir(QUEUE_DIR)):
        if name.endswith(".json"):
            try:
                with open(os.path.join(QUEUE_DIR, name),
                          encoding="utf-8") as f:
                    jobs.append(json.load(f))
            except (OSError, ValueError) as e:
                # A 0-byte or partial record (the silent-drop write
                # mode) must not crash every command or pose as a
                # job: skip it loudly.
                print("WARNING: skipping unreadable job file %s: %s"
                      % (name, e), file=sys.stderr)
    return jobs



# --- indexed submit (spec 053) ---------------------------------
# Submit and adopt need only the ACTIVE set (a duplicate --key or
# run id can only be active), but they parsed the whole queue, and
# submit parsed it twice (duplicate check, then read-back).  With
# thousands of completed records that is the whole history, read
# on every submission.  Records proved inactive are indexed by
# exact file identity (device, inode, size, mtime_ns, ctime_ns)
# and revalidated by stat on every scan: any rewrite, including
# one preserving size and mtime, changes ctime or inode and is
# parsed again, so a record that leaves or re-enters the active
# set is never served from the index.  The index is a cache beside
# the queue, derived from QUEUE_DIR so a fixture queue can never
# share a live one; a missing, unreadable or malformed index is
# rebuilt by one full parse, loudly, never trusted.  An
# unreadable or non-job queue record refuses the scan whole: it
# could be the active duplicate, and skipping it (the bulk
# loader's rule, right for reporting) would queue that duplicate.

QUEUE_INDEX_SCHEMA = "syncyard-queue-inactive-index/1"


def _queue_index_path():
    return os.path.join(os.path.dirname(os.path.abspath(QUEUE_DIR)),
                        ".queue-inactive-index.json")


def _file_identity(st):
    return [st.st_dev, st.st_ino, st.st_size,
            st.st_mtime_ns, st.st_ctime_ns]


def _queue_index_load():
    path = _queue_index_path()
    if not os.path.exists(path):
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            v = json.load(f)
    except (OSError, ValueError) as e:
        print("WARNING: queue index unreadable (%s); rebuilding by "
              "one full queue parse" % e, file=sys.stderr)
        return {}
    if not isinstance(v, dict) or v.get("schema") != QUEUE_INDEX_SCHEMA \
            or v.get("queue") != os.path.realpath(QUEUE_DIR) \
            or not isinstance(v.get("inactive"), dict) \
            or any(not isinstance(k, str) or "/" in k
                   or not isinstance(x, list) or len(x) != 5
                   or not all(isinstance(i, int)
                              and not isinstance(i, bool) for i in x)
                   for k, x in v["inactive"].items()):
        print("WARNING: queue index is not its schema for this "
              "queue; rebuilding by one full queue parse",
              file=sys.stderr)
        return {}
    return v["inactive"]


def _queue_index_save(inactive):
    # Cache only: a failed save costs a slower next submit, never
    # a wrong one, so it is loud but not fatal.
    path = _queue_index_path()
    tmp = "%s.%d.tmp" % (path, os.getpid())
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"schema": QUEUE_INDEX_SCHEMA,
                       "queue": os.path.realpath(QUEUE_DIR),
                       "inactive": inactive}, f, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except OSError as e:
        print("WARNING: queue index not saved (%s); the next submit "
              "parses more of the queue" % e, file=sys.stderr)
        try:
            os.unlink(tmp)
        except OSError:
            pass


def active_jobs_indexed():
    """(active jobs, error).  Stats every record, parses only the
    active, the changed and the unknown; error is a refusal line
    when the active set cannot be proved."""
    if not os.path.isdir(QUEUE_DIR):
        return [], None
    try:
        names = sorted(n for n in os.listdir(QUEUE_DIR)
                       if n.endswith(".json") and not n.startswith("."))
    except OSError as e:
        return [], "queue unreadable (%s)" % e
    old = _queue_index_load()
    inactive, active = {}, []
    for name in names:
        path = os.path.join(QUEUE_DIR, name)
        for _attempt in range(3):
            try:
                st = os.stat(path)
            except FileNotFoundError:
                break       # removed since the listing; blocks nothing
            except OSError as e:
                return [], "queue record %s unstatable (%s)" % (name, e)
            ident = _file_identity(st)
            if old.get(name) == ident:
                inactive[name] = ident
                break
            try:
                with open(path, encoding="utf-8") as f:
                    job = json.load(f)
            except FileNotFoundError:
                break
            except (OSError, ValueError) as e:
                return [], ("queue record %s unreadable (%s); it could "
                            "be an active duplicate, so nothing is "
                            "queued until it is repaired or removed"
                            % (name, e))
            try:
                after = _file_identity(os.stat(path))
            except OSError:
                after = None
            if after != ident:
                continue    # rewritten mid-read: read the new record
            if not isinstance(job, dict) \
                    or not isinstance(job.get("state"), str) \
                    or not job.get("id"):
                return [], ("queue record %s is not a job object with "
                            "id/state; the active set cannot be proved"
                            % name)
            if job["state"] in ACTIVE_STATES:
                active.append(job)
            else:
                inactive[name] = ident
            break
        else:
            return [], ("queue record %s kept changing under the "
                        "scan; the active set cannot be proved" % name)
    if inactive != old:
        _queue_index_save(inactive)
    return active, None


@contextlib.contextmanager
def _submit_lock():
    """One submit/adopt at a time, so the duplicate check and the
    save are one act: two concurrent submits of one key used to
    both pass an unlocked check.  This is never the sweep lock (a
    submission must not queue behind a sweep, and a sweep must not
    wait on a submission); sweep state changes stay outside it, so
    the check is run again immediately before the save and a job
    the sweep finished mid-submit can only cause a safe refusal.
    flock where the platform has it (released by the kernel if the
    holder dies), a lock directory otherwise."""
    base = os.path.dirname(os.path.abspath(QUEUE_DIR))
    os.makedirs(base, exist_ok=True)
    try:
        import fcntl
    except ImportError:
        lock_dir = os.path.join(base, ".submit.lock")
        deadline = time.monotonic() + 600
        while True:
            try:
                os.mkdir(lock_dir)
                break
            except FileExistsError:
                if time.monotonic() >= deadline:
                    raise IOError("submit lock %s held for 600s"
                                  % lock_dir)
                time.sleep(0.05)
        try:
            yield
        finally:
            try:
                os.rmdir(lock_dir)
            except OSError:
                pass
        return
    with open(os.path.join(base, ".submit.lock"), "a+") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


def new_job_id(key):
    slug = re.sub(r"[^a-z0-9-]+", "-", key.lower()).strip("-")[:48] or "job"
    return "%s-%s-%s" % (now_dt().strftime("%Y%m%dT%H%M%SZ"), slug,
                         uuid.uuid4().hex[:6])


def run_cmd(args, timeout=120, input_text=None, binary=False):
    """The gatekeeper's one disciplined launch helper. Text mode by
    default; binary=True returns stdout/stderr as bytes untouched
    (audit F7 — the log-archive fetch carries zip bytes that no
    text decode may touch). Exit-shape discipline is identical in
    both modes: 124 on timeout, 127 on spawn failure."""
    try:
        p = subprocess.run(args, capture_output=True, text=not binary,
                           timeout=timeout, input=input_text)
        return p.returncode, p.stdout, p.stderr
    except subprocess.TimeoutExpired:
        if binary:
            return 124, b"", b"timeout"
        return 124, "", "timeout"
    except OSError as e:
        if binary:
            return 127, b"", str(e).encode("utf-8", "replace")
        return 127, "", str(e)


def gh_json(args, timeout=120):
    rc, out, err = run_cmd(["gh"] + args, timeout=timeout)
    if rc != 0:
        return None, "gh %s failed rc=%d: %s" % (" ".join(args), rc,
                                                 err.strip()[:300])
    try:
        return json.loads(out), None
    except ValueError:
        return None, "gh %s returned non-JSON" % " ".join(args)


def rate_limit_remaining():
    """Free endpoint. Returns (remaining, error)."""
    data, err = gh_json(["api", "rate_limit"])
    if err:
        return None, err
    try:
        return int(data["resources"]["core"]["remaining"]), None
    except (KeyError, TypeError, ValueError):
        return None, "rate_limit response missing resources.core.remaining"


def list_runs(limit=50):
    """ONE batched list call covering all workflows."""
    return gh_json(["run", "list", "-R", REPO, "-L", str(limit), "--json",
                    "databaseId,status,conclusion,createdAt,updatedAt,"
                    "workflowName,url"])


def fetch_run_by_id(run_id):
    """One per-id run read (audit F5): the watch pass's bounded
    fallback for a watched run that has fallen out of the batched
    list window. Returns the run dict, or None when the read fails
    or the run is gone. Callers bound its use to watched ids that
    are actually missing from the window — never a poll loop."""
    data, err = gh_json(["run", "view", str(run_id), "-R", REPO,
                         "--json",
                         "databaseId,status,conclusion,createdAt,"
                         "updatedAt,workflowName,url"])
    if err or not isinstance(data, dict):
        return None
    return data


def workflow_name(workflow_file):
    return workflow_file[:-4] if workflow_file.endswith(".yml") else workflow_file


# --- submit / adopt / cancel ----------------------------------------------

def find_active(jobs, key=None, run_id=None):
    for j in jobs:
        if j["state"] not in ACTIVE_STATES:
            continue
        if key is not None and j.get("key") == key:
            return j
        if run_id is not None and str(j.get("run_id")) == str(run_id):
            return j
    return None


def route_refusal(lane, workflow):
    """None if the (lane, workflow) pair routes; else a refusal line.
    Script jobs need an execute workflow on the lane (its host's
    workflows union its own additions, spec 048); grab jobs
    need its grab workflow (no silent venue fallback)."""
    want = "grab" if workflow == "grab.yml" else "execute"
    r = route_check(lane, workflow)
    if r is None or r[1] != want:
        host = LANE_HOST.get(lane, "?")
        return ("REFUSED routing: lane '%s' (host '%s', type %s) does not "
                "serve workflow '%s' as %s"
                % (lane, host, HOST_TYPE.get(host, "?"), workflow, want))
    return None


def cmd_artifact_delete(args):
    """Harvest-then-delete for grab.yml artifacts (owner order
    2026-11-09, the artifact-backlog guardrails). The harvesting chat
    downloads the grabbed file, verifies it on this VM, and then calls
    this verb with the landed file's sha256 (comma-separated for a
    multi-file grab). The gatekeeper re-downloads the artifact itself,
    hashes every file inside it, and deletes the artifact through the
    API ONLY when the inside set equals the landed set exactly. The
    landed file is the keeper; the artifact is transport only. The
    deletion is ledgered and stamped on the job record. A missing
    artifact (already deleted, expired, or never created) is a
    distinct, non-error outcome: exit 3, ARTIFACT_ABSENT.

    Ported from the live gatekeeper (audit F1): the verb shipped to
    production and to the gh-syncyard 0.4.1 parity table but never
    landed on main. The scratch parent is created up front, or the
    verb refuses cleanly with a printed reason (audit F8) instead of
    crashing inside tempfile.mkdtemp."""
    import shutil
    jobs = load_jobs()
    job = next((j for j in jobs if j.get("id") == args.job), None)
    if job is None:
        print("REFUSED unknown job '%s'" % args.job)
        return 2
    if job.get("workflow") != "grab.yml" or not job.get("run_id"):
        print("REFUSED job '%s' is not a dispatched grab (workflow=%s, "
              "run_id=%s)" % (args.job, job.get("workflow"),
                              job.get("run_id")))
        return 2
    run_id = job["run_id"]
    data, err = gh_json(["api", "repos/%s/actions/runs/%s/artifacts"
                         % (REPO, run_id)])
    if err:
        print("REFUSED artifact list failed: %s" % err)
        return 2
    arts = [a for a in (data or {}).get("artifacts", [])
            if a.get("name") == "grabbed-file" and not a.get("expired")]
    if not arts:
        print("ARTIFACT_ABSENT job=%s run_id=%s (already deleted, "
              "expired, or never created)" % (args.job, run_id))
        return 3
    if len(arts) > 1:
        print("REFUSED job '%s' run %s has %d grabbed-file artifacts; "
              "ambiguous" % (args.job, run_id, len(arts)))
        return 2
    art = arts[0]
    want = sorted(x.strip().lower() for x in args.landed_sha256.split(",")
                  if x.strip())
    if not want:
        print("REFUSED empty --landed-sha256")
        return 2
    scratch_parent = os.path.join(BASE, "grab-staging")
    try:
        os.makedirs(scratch_parent, exist_ok=True)
        scratch = tempfile.mkdtemp(prefix="gk-artifact-delete-",
                                   dir=scratch_parent)
    except OSError as exc:
        print("REFUSED artifact-delete scratch dir %s unavailable: %s"
              % (scratch_parent, exc))
        return 2
    try:
        rc, _out, derr = run_cmd(["gh", "run", "download", str(run_id),
                                  "-R", REPO, "-n", "grabbed-file",
                                  "-D", scratch], timeout=300)
        if rc != 0:
            print("REFUSED artifact download failed rc=%d: %s"
                  % (rc, (derr or "").strip()[:300]))
            return 2
        got = []
        for root, _dirs, files in os.walk(scratch):
            for fn in files:
                h = hashlib.sha256()
                with open(os.path.join(root, fn), "rb") as f:
                    for chunk in iter(lambda: f.read(1 << 20), b""):
                        h.update(chunk)
                got.append(h.hexdigest())
        got.sort()
        if got != want:
            ledger("artifact_delete_refused", job_id=job["id"],
                   key=job.get("key"), program=job.get("program"),
                   run_id=run_id, artifact_id=art["id"],
                   reason="landed sha set does not match artifact "
                          "contents", landed=want, artifact_files=got)
            print("REFUSED hash mismatch job=%s: landed=%s artifact=%s "
                  "(nothing deleted)" % (args.job, want, got))
            return 4
        rc, _out, derr = run_cmd(["gh", "api", "-X", "DELETE",
                                  "repos/%s/actions/artifacts/%s"
                                  % (REPO, art["id"])], timeout=120)
        if rc != 0:
            print("REFUSED artifact delete failed rc=%d: %s"
                  % (rc, (derr or "").strip()[:300]))
            return 2
        data2, err2 = gh_json(["api", "repos/%s/actions/runs/%s/artifacts"
                               % (REPO, run_id)])
        still = [] if err2 else [a for a in (data2 or {}).get("artifacts", [])
                                 if a.get("id") == art["id"]]
        if still:
            ledger("artifact_delete_unverified", job_id=job["id"],
                   key=job.get("key"), program=job.get("program"),
                   run_id=run_id, artifact_id=art["id"],
                   reason="artifact still listed after DELETE")
            print("UNVERIFIED job=%s artifact %s still listed after "
                  "DELETE" % (args.job, art["id"]))
            return 5
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    job["artifact_deleted_at"] = now_iso()
    job["artifact_id"] = art["id"]
    job["landed_sha256"] = want
    save_job(job)
    ledger("artifact_deleted", job_id=job["id"], key=job.get("key"),
           program=job.get("program"), run_id=run_id,
           artifact_id=art["id"], artifact_size=art.get("size_in_bytes"),
           landed_sha256=want)
    print("ARTIFACT_DELETED job=%s run_id=%s artifact_id=%s size=%s "
          "landed_sha256=%s" % (args.job, run_id, art["id"],
                                art.get("size_in_bytes"), ",".join(want)))
    return 0


# --- sole-lifter dispatch hold (spec 051) --------------------------------
# A machine-readable per-job hold, never prose in another file: the
# mere presence of `dispatch_hold` on the queue record means the
# ordinary sweep (and every other caller) must not dispatch the job.
# Only the named sole lifter, through the explicit `gk dispatch`
# path, may lift it, and a malformed hold dispatches for nobody.

_SOLE_LIFTER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _dispatch_hold(job):
    """(hold, error) for a record: (None, None) when no hold field
    exists, (hold, None) for a well-formed hold, (None, error) for
    a present but malformed one. Presence is what fails closed, so
    null, a string, a missing lifter, an unparseable stamp, or an
    unknown key are all malformed, never 'no hold'."""
    if "dispatch_hold" not in job:
        return None, None
    hold = job.get("dispatch_hold")
    if not isinstance(hold, dict):
        return None, "dispatch_hold is not an object"
    if set(hold) - {"sole_lifter", "set_at", "set_by", "reason"}:
        return None, "dispatch_hold has unknown keys"
    lifter = hold.get("sole_lifter")
    if not isinstance(lifter, str) or not _SOLE_LIFTER_RE.match(lifter):
        return None, "dispatch_hold sole_lifter is missing or invalid"
    if not isinstance(hold.get("set_at"), str) \
            or parse_iso(hold.get("set_at")) is None:
        return None, "dispatch_hold set_at is missing or unparseable"
    if hold.get("set_by") not in ("submit", "operator"):
        return None, "dispatch_hold set_by must be submit or operator"
    reason = hold.get("reason")
    if reason is not None and (not isinstance(reason, str)
                               or len(reason) > 500):
        return None, "dispatch_hold reason must be a short string"
    return hold, None


def _new_dispatch_hold(sole_lifter, set_by, reason=None):
    hold = {"sole_lifter": sole_lifter, "set_at": now_iso(),
            "set_by": set_by}
    if reason:
        hold["reason"] = reason
    return hold


def _sole_lifter_arg_error(name, reason=None):
    if name is not None and not _SOLE_LIFTER_RE.match(name or ""):
        return ("--sole-lifter must be 1-128 characters of letters, "
                "digits, dot, underscore or hyphen, starting "
                "alphanumeric")
    if reason is not None and len(reason) > 500:
        return "--hold-reason must be at most 500 characters"
    return None


def cmd_dispatch_hold(args):
    """Set or clear a sole-lifter dispatch hold (spec 051), under
    the sweep lock against a fresh disk read, so an ordinary sweep
    cannot dispatch between the check and the write. Setting is
    for a still-submitted, lane-pinned, non-maintenance job with
    no run, no backend and no existing hold; it never overwrites
    another lifter's hold. Clearing a well-formed hold requires
    naming its exact sole lifter; clearing a malformed one
    requires the explicit --malformed flag. Both acts ledger."""
    if not acquire_lock():
        print("REFUSED: another sweep holds the lock; retry")
        return 4
    try:
        job = _find_job(load_jobs(), args.job)
        if job is None:
            print("ERROR: no job with id/key '%s'" % args.job)
            return 2
        try:
            with open(job_path(job["id"]), encoding="utf-8") as f:
                job = json.load(f)
        except (OSError, ValueError):
            print("ERROR: queue record for %s is unreadable" % args.job)
            return 4
        hold, hold_err = _dispatch_hold(job)
        if args.clear:
            if hold is None and hold_err is None:
                print("job %s has no dispatch hold" % job["id"])
                return 0
            if hold_err and not args.malformed:
                print("REFUSED: hold on %s is malformed (%s); pass "
                      "--malformed to clear it deliberately"
                      % (job["id"], hold_err))
                return 3
            if hold and args.sole_lifter != hold["sole_lifter"]:
                print("REFUSED: hold on %s names a different sole "
                      "lifter" % job["id"])
                return 3
            job.pop("dispatch_hold", None)
            save_job(job)
            ledger("dispatch_hold_cleared", job_id=job["id"],
                   key=job.get("key"),
                   sole_lifter=(hold or {}).get("sole_lifter"),
                   malformed=bool(hold_err))
            print("DISPATCH HOLD CLEARED for %s" % job["id"])
            return 0
        err = _sole_lifter_arg_error(args.sole_lifter,
                                     getattr(args, "hold_reason", None))
        if err or not args.sole_lifter:
            print("ERROR: %s" % (err or "--sole-lifter is required"))
            return 2
        if hold is not None or hold_err:
            print("REFUSED: %s already carries a dispatch hold%s"
                  % (job["id"], " (malformed)" if hold_err else ""))
            return 3
        if (job.get("state") != "submitted" or job.get("run_id")
                or job.get("backend") or not job.get("lane")
                or job.get("maintenance")):
            print("REFUSED: a dispatch hold needs a submitted, "
                  "lane-pinned, non-maintenance job with no run and "
                  "no backend (%s is state=%s lane=%s)"
                  % (job["id"], job.get("state"), job.get("lane")))
            return 3
        job["dispatch_hold"] = _new_dispatch_hold(
            args.sole_lifter, "operator",
            getattr(args, "hold_reason", None))
        save_job(job)
        ledger("dispatch_hold_set", job_id=job["id"], key=job.get("key"),
               sole_lifter=args.sole_lifter, set_by="operator")
        print("DISPATCH HOLD SET for %s: only %s may lift it, via "
              "'gk dispatch'" % (job["id"], args.sole_lifter))
        return 0
    finally:
        release_lock()


def cmd_dispatch(args):
    """The sole lifter's explicit dispatch path (spec 051), and
    the only one: it refuses an unheld job (ordinary work flows
    through the sweep, this is no bypass door), a malformed hold,
    and any lifter but the named one. Under the sweep lock it
    checks the shared API budget exactly as a sweep does, then
    runs the ordinary dispatch pass restricted to this one job,
    so pause/stop, host holds, lane locks, the active cap, lane
    serialization and the duplicate check all still bind; no run
    list is read. dispatch_one re-checks the hold on the disk
    record before any gh call."""
    if not acquire_lock():
        print("REFUSED: another sweep holds the lock; retry")
        return 4
    try:
        jobs = load_jobs()
        job = _find_job(jobs, args.job)
        if job is None:
            print("ERROR: no job with id/key '%s'" % args.job)
            return 2
        hold, hold_err = _dispatch_hold(job)
        if hold_err:
            print("REFUSED: hold on %s is malformed (%s); it "
                  "dispatches for nobody" % (job["id"], hold_err))
            return 3
        if hold is None:
            print("REFUSED: %s carries no dispatch hold; ordinary "
                  "jobs dispatch through the sweep" % job["id"])
            return 3
        if args.sole_lifter != hold["sole_lifter"]:
            print("REFUSED: %s may be lifted only by its named "
                  "sole lifter" % job["id"])
            return 3
        remaining, err = rate_limit_remaining()
        if err or remaining < STANDDOWN_REMAINING:
            print("DEFERRED: API budget %s; nothing dispatched"
                  % ("unknown (%s)" % err if err else remaining))
            return 4
        n = dispatch_pass(jobs, {}, only_job_id=job["id"],
                          sole_lifter=args.sole_lifter)
        if n:
            ledger("dispatch_hold_lifted", job_id=job["id"],
                   key=job.get("key"), sole_lifter=args.sole_lifter,
                   run_id=job.get("run_id"))
            print("DISPATCHED %s run_id=%s by sole lifter %s"
                  % (job["id"], job.get("run_id"), args.sole_lifter))
            return 0
        print("DEFERRED: %s is still %s; an ordinary dispatch "
              "gate (pause/stop, host hold, lane lock, cap, lane "
              "serialization, duplicate) or the dispatch itself "
              "did not pass; the hold stands"
              % (job["id"], job.get("state")))
        return 4
    finally:
        release_lock()


def cmd_submit(args):
    with _submit_lock():
        return _cmd_submit_locked(args)


def _cmd_submit_locked(args):
    jobs, err = active_jobs_indexed()
    if err:
        print("REFUSED submit: %s" % err)
        return 5
    dup = find_active(jobs, key=args.key)
    if dup:
        print("REFUSED duplicate key '%s': active job %s (state=%s, run_id=%s)"
              % (args.key, dup["id"], dup["state"], dup.get("run_id")))
        return 3
    # --lane auto (or a lane-less
    # submit under lanes.auto_default) records the job
    # lane-less; the sweep resolves its lane at dispatch time.
    # An explicit lane is never touched by auto routing.
    lane_arg = getattr(args, "lane", None)
    auto = lane_arg == "auto"
    if lane_arg is None:
        if LANES_AUTO_DEFAULT:
            auto = True
        else:
            print("ERROR: --lane is required (pass a lane name, or "
                  "--lane auto; or set lanes.auto_default: true to "
                  "make lane-less submits mean auto)")
            return 2
    needs = {}
    for attr, field in (("needs_cpu", "cpu_cores"),
                        ("needs_ram_mb", "ram_mb"),
                        ("needs_storage_mb", "storage_mb")):
        val = getattr(args, attr, None)
        if val is not None:
            if int(val) < 0:
                print("ERROR: --%s must be non-negative"
                      % attr.replace("_", "-"))
                return 2
            needs[field] = int(val)
    gpu_hint = getattr(args, "needs_gpu", None)
    if gpu_hint is not None:
        needs["gpu"] = True
        if gpu_hint is not True:
            if int(gpu_hint) < 0:
                print("ERROR: --needs-gpu VRAM must be non-negative")
                return 2
            needs["gpu_vram_mb"] = int(gpu_hint)
    venue = getattr(args, "venue", None) or "auto"
    if venue not in ("auto", "native", "wsl", "docker"):
        print("ERROR: --venue must be auto|native|wsl|docker")
        return 2
    sole_lifter = getattr(args, "sole_lifter", None)
    hold_reason = getattr(args, "hold_reason", None)
    if sole_lifter is not None or hold_reason is not None:
        err = _sole_lifter_arg_error(sole_lifter, hold_reason)
        if err or not sole_lifter:
            print("ERROR: %s" % (err or "--hold-reason needs "
                                 "--sole-lifter"))
            return 2
        if auto or getattr(args, "maintenance", False):
            print("ERROR: --sole-lifter needs a lane-pinned, "
                  "non-maintenance job (no --lane auto, no "
                  "--maintenance)")
            return 2
    if not auto:
        refusal = route_refusal(lane_arg, args.workflow)
        if refusal:
            print(refusal)
            return 3
    # Submit size guard: workflow_dispatch refuses oversize inputs
    # with HTTP 422 (measured bracket: a 47,500 B payload passed, a
    # 50,342 B payload was refused). Refuse here, before any record
    # exists, when the estimated dispatch payload — the base64
    # script plus field overhead — exceeds the conservative limit,
    # and name the sanctioned pattern instead of letting the job
    # die at dispatch time.
    if args.workflow != "grab.yml" and args.script \
            and os.path.isfile(args.script):
        try:
            raw_size = os.path.getsize(args.script)
        except OSError as exc:
            print("ERROR: could not size --script %s: %s"
                  % (args.script, exc))
            return 2
        dispatch_size = (((raw_size + 2) // 3) * 4
                         + WORKFLOW_DISPATCH_OVERHEAD_BYTES)
        if dispatch_size > WORKFLOW_DISPATCH_SIZE_LIMIT_BYTES:
            print("ERROR: script %s is %d bytes; its "
                  "workflow_dispatch payload would be about %d "
                  "bytes, over the conservative limit of %d bytes "
                  "(measured pass point 47,500 bytes). Refusing "
                  "before submission: shrink the script, or use "
                  "the gzip bootstrap pattern — gzip level 9 plus "
                  "base64 inside a slim bootstrap script, with a "
                  "SHA-256 gate on the decompressed bytes."
                  % (args.script, raw_size, dispatch_size,
                     WORKFLOW_DISPATCH_SIZE_LIMIT_BYTES))
            return 2
    job = {
        "id": new_job_id(args.key),
        "key": args.key,
        "program": args.program,
        "workflow": args.workflow,
        "lane": None if auto else lane_arg,
        "cwd": args.cwd if args.cwd is not None else (
            None if auto else default_cwd(lane_arg, args.workflow)),
        "expected_min": args.expected_min,
        "state": "submitted",
        "created_at": now_iso(),
        "run_id": None,
        "run_status": None,
        "run_conclusion": None,
        "adopted": False,
        "verdict_source": None,
        "watermarks": {},
        "flags": [],
        "maintenance": bool(getattr(args, "maintenance", False)),
        "notify_chat": getattr(args, "notify_chat", None),
        # an explicit --priority pins the job
        # as human-set; anything else is optimizer territory.
        "priority": (int(args.priority)
                     if getattr(args, "priority", None) is not None
                     else 0),
        "priority_source": ("human"
                            if getattr(args, "priority", None)
                            is not None else "auto"),
        # declared resource hints and the
        # venue preference ride on every record; on an auto
        # job they are the scorer's declared inputs, on an
        # explicit-lane job they are informational only.
        "venue": venue,
    }
    if auto:
        job["lane_request"] = "auto"
        if args.cwd is None:
            # No lane yet, so no per-host cwd can be resolved;
            # the auto-routing pass resolves it against the
            # lane it assigns (see cwd_auto in the sweep).
            job["cwd_auto"] = True
    if needs:
        job["needs"] = needs
    if sole_lifter:
        # In the first saved record, so there is no window in
        # which an ordinary sweep can see the job unheld.
        job["dispatch_hold"] = _new_dispatch_hold(
            sole_lifter, "submit", hold_reason)
    if args.workflow == "grab.yml":
        if not args.grab_path:
            print("ERROR: grab.yml jobs require --grab-path "
                  "(the desktop file path to return)")
            return 2
        job["grab_path"] = args.grab_path
        job["script_path"] = None
        job["script_sha256"] = None
    else:
        if not args.script or not os.path.isfile(args.script):
            print("ERROR: --script PATH must name an existing file for %s"
                  % args.workflow)
            return 2
        with open(args.script, "rb") as f:
            data = f.read()
        job["script_path"] = os.path.abspath(args.script)
        job["script_sha256"] = hashlib.sha256(data).hexdigest()
        image = getattr(args, "image", None) \
            or (None if auto else HOST_IMAGE.get(LANE_HOST.get(lane_arg)))
        if image:
            job["image"] = image
        if getattr(args, "mounts", None):
            job["mounts"] = args.mounts
    # Locked re-read immediately before the save (spec 053): the
    # indexed scan is cheap, and it closes the window in which a
    # mutator outside the submit lock (a sweep state change, an
    # internal signal job) could have made this key active.
    jobs, err = active_jobs_indexed()
    if err:
        print("REFUSED submit: %s" % err)
        return 5
    dup = find_active(jobs, key=args.key)
    if dup:
        print("REFUSED duplicate key '%s': active job %s (state=%s, run_id=%s)"
              % (args.key, dup["id"], dup["state"], dup.get("run_id")))
        return 3
    try:
        save_job(job)
    except (IOError, OSError) as exc:
        # A submission whose record cannot be written (the VM
        # write-denial wave shape) must not vanish without a
        # trace: ledger the failure softly (the ledger append
        # itself may be denied mid-wave, and that must never mask
        # the original error), log it loudly either way, and exit
        # 6 so callers can tell a write-denial (retry next cycle)
        # from a genuine submission error.
        ledger_soft("submit_failed", job_id=job["id"], key=job["key"],
                    program=job["program"], workflow=job["workflow"],
                    context="submit", error=str(exc)[:200])
        hlog("SUBMIT_FAILED job=%s key=%s context=submit error=%s"
             % (job["id"], job["key"], exc))
        print("ERROR: submission %s could not be recorded: the queue "
              "write did not verify (%s). The job is NOT queued. "
              "This is the write-denial failure shape (exit 6): "
              "retry the submission on the next cycle."
              % (job["id"], exc))
        return 6
    ledger("submitted", job_id=job["id"], key=job["key"],
           program=job["program"], workflow=job["workflow"],
           lane=job["lane"], script_sha256=job["script_sha256"])
    # a submission is only reported queued after the exact record
    # written is read back from its own path (spec 053: one open,
    # not a second whole-queue parse; the locked duplicate check
    # above is what proves no other active record holds the key).
    try:
        with open(job_path(job["id"]), encoding="utf-8") as f:
            landed = json.load(f)
    except (OSError, ValueError):
        landed = None
    if (not isinstance(landed, dict) or landed.get("id") != job["id"]
            or landed.get("key") != job["key"]
            or landed.get("state") not in ACTIVE_STATES
            or landed.get("script_sha256") != job["script_sha256"]):
        print("ERROR: submission %s did not verify on read-back; "
              "it is NOT queued" % job["id"])
        return 4
    print("SUBMITTED %s key=%s program=%s workflow=%s lane=%s"
          % (job["id"], job["key"], job["program"], job["workflow"],
             "auto" if auto else job["lane"]))
    return 0


def cmd_adopt(args):
    with _submit_lock():
        return _cmd_adopt_locked(args)


def _cmd_adopt_locked(args):
    jobs, err = active_jobs_indexed()
    if err:
        print("REFUSED adopt: %s" % err)
        return 5
    dup = find_active(jobs, key=args.key)
    if dup:
        print("REFUSED duplicate key '%s': active job %s" % (args.key,
                                                             dup["id"]))
        return 3
    dup = find_active(jobs, run_id=args.run_id)
    if dup:
        print("REFUSED: run %s already tracked by job %s" % (args.run_id,
                                                             dup["id"]))
        return 3
    refusal = route_refusal(args.lane, args.workflow)
    if refusal:
        print(refusal)
        return 3
    job = {
        "id": new_job_id(args.key),
        "key": args.key,
        "program": args.program,
        "workflow": args.workflow,
        "lane": args.lane,
        "cwd": None,
        "expected_min": args.expected_min,
        "state": "watching",
        "created_at": now_iso(),
        "adopted_at": now_iso(),
        "run_id": int(args.run_id),
        "run_status": None,
        "run_conclusion": None,
        "run_created_at": None,
        "adopted": True,
        "verdict_source": None,
        "watermarks": {},
        "flags": [],
        "notify_chat": getattr(args, "notify_chat", None),
        "priority": 0,
        "priority_source": "auto",
    }
    try:
        save_job(job)
    except (IOError, OSError) as exc:
        # Same visibility rule as cmd_submit: an adoption whose
        # record cannot be written is ledgered softly, logged
        # loudly, and exits 6 (write-denial shape, retry later)
        # instead of vanishing without a trace.
        ledger_soft("submit_failed", job_id=job["id"], key=job["key"],
                    program=job["program"], workflow=job["workflow"],
                    context="adopt", error=str(exc)[:200])
        hlog("SUBMIT_FAILED job=%s key=%s context=adopt error=%s"
             % (job["id"], job["key"], exc))
        print("ERROR: adoption %s could not be recorded: the queue "
              "write did not verify (%s). The job is NOT tracked. "
              "This is the write-denial failure shape (exit 6): "
              "retry the adoption on the next cycle."
              % (job["id"], exc))
        return 6
    ledger("adopted", job_id=job["id"], key=job["key"],
           program=job["program"], workflow=job["workflow"],
           lane=job["lane"], run_id=job["run_id"])
    print("ADOPTED %s run_id=%s key=%s program=%s lane=%s"
          % (job["id"], job["run_id"], job["key"], job["program"],
             job["lane"]))
    return 0


def cmd_cancel(args):
    """Local only: retire a job that has NOT been dispatched. Never touches
    any GitHub run (Part 4: watchers do not cancel runs)."""
    jobs = load_jobs()
    target = None
    for j in jobs:
        if j["id"] == args.job or j.get("key") == args.job:
            target = j
            break
    if target is None:
        print("ERROR: no job with id/key '%s'" % args.job)
        return 2
    if target["state"] != "submitted":
        print("REFUSED: job %s is state=%s (already dispatched or terminal). "
              "gk cancel is local-only and never cancels a GitHub run."
              % (target["id"], target["state"]))
        return 3
    target["state"] = "cancelled"
    target["cancelled_at"] = now_iso()
    save_job(target)
    ledger("cancelled_local", job_id=target["id"], key=target["key"])
    print("CANCELLED (local only, nothing was dispatched) %s" % target["id"])
    return 0


def cmd_priority(args):
    """Live priority change: a submitted job
    only — ordering cannot apply to work already dispatched or
    done. Stamps the job human-set (the optimizer pin) and goes
    through the verified write like every mutation."""
    job = _find_job(load_jobs(), args.job)
    if job is None:
        print("ERROR: no job with id/key '%s'" % args.job)
        return 2
    if job["state"] != "submitted":
        print("REFUSED: job %s is state=%s — priority orders the "
              "waiting set only, and this job has already left it. "
              "Nothing was changed."
              % (job["id"], job["state"]))
        return 3
    old = _prio(job)
    job["priority"] = int(args.value)
    job["priority_source"] = "human"
    save_job(job)
    ledger("priority_changed", job_id=job["id"], key=job.get("key"),
           old=old, new=int(args.value), source="human")
    print("PRIORITY %s key=%s %s -> %s (human-set; effective at "
          "the next sweep)" % (job["id"], job.get("key"), old,
                               int(args.value)))
    return 0


# --- checkpoint holds ------------------------

def hold_signal_path(job):
    """The venue path of this job's hold-signal file, or None
    when its workflow runs on no signal-capable venue
    (grab.yml). The path is passed to the job at dispatch as
    the `hold_file` workflow input and reaches the job's
    environment as $SYNCYARD_HOLD_FILE.

    A holds_dir entry is either one venue directory valid on
    every host, or a per-host mapping resolved through the
    job's lane host (LANE_HOST — the same derivation routing
    uses). A per-host mapping that names no directory for the
    job's host yields None: the job has no hold-signal venue
    on that host, never another host's directory (a laptop
    job handed the desktop's profile-tree path dies in the
    door wrapper before its payload runs)."""
    entry = CHECKPOINT_HOLDS_DIR.get(job.get("workflow"))
    if not entry:
        return None
    if isinstance(entry, dict):
        host = LANE_HOST.get(job.get("lane"))
        directory = entry.get(host) if host else None
        if not directory:
            return None
    else:
        directory = entry
    sep = "\\" if job.get("workflow") == "run.yml" else "/"
    return directory + sep + job["id"] + ".hold"


def checkpoint_marker_seen(job):
    """True when the job's harvested markers carry the
    checkpoint marker: the marker alone, or followed
    by a space, colon or equals — the boundary rule the
    marker regex itself uses."""
    for ln in job.get("markers") or []:
        s = ln.strip()
        if s == CHECKPOINT_MARKER:
            return True
        if s.startswith(CHECKPOINT_MARKER) and s[
                len(CHECKPOINT_MARKER):
                len(CHECKPOINT_MARKER) + 1] in (" ", ":", "="):
            return True
    return False


def _signal_script_body(workflow, target_path, hold):
    """The signal writer's script: create (hold=True) or remove
    (hold=False) exactly the one venue file, printing a marker
    either way. One short script per venue dialect."""
    directory = target_path.rsplit("\\", 1)[0] \
        if "\\" in target_path else target_path.rsplit("/", 1)[0]
    if workflow == "run.yml":
        if hold:
            return "\n".join([
                "$ErrorActionPreference = 'Stop'",
                "New-Item -ItemType Directory -Force -Path '%s' "
                "| Out-Null" % directory,
                "Set-Content -NoNewline -Path '%s' -Value 'held'"
                % target_path,
                "'HOLD_SIGNAL_SET=%s'" % target_path,
            ]) + "\n"
        return "\n".join([
            "Remove-Item -Force -ErrorAction SilentlyContinue "
            "-Path '%s'" % target_path,
            "'HOLD_SIGNAL_CLEARED=%s'" % target_path,
        ]) + "\n"
    if hold:
        return "\n".join([
            "mkdir -p '%s'" % directory,
            "printf held > '%s'" % target_path,
            "echo \"HOLD_SIGNAL_SET=%s\"" % target_path,
        ]) + "\n"
    return "\n".join([
        "rm -f '%s'" % target_path,
        "echo \"HOLD_SIGNAL_CLEARED=%s\"" % target_path,
    ]) + "\n"


def _submit_signal_job(target, hold):
    """Deliver (or withdraw) a hold signal via an internal
    maintenance job on the target's own workflow:
    maintenance, so the delivery flows under any pause, focus
    or host hold, exactly like the gatekeeper's reboot signal.
    Returns (signal_job_id, None) or (None, error)."""
    workflow = target.get("workflow")
    target_path = hold_signal_path(target)
    if not target_path:
        return None, ("workflow %s has no hold-signal venue"
                      % workflow)
    verb = "hold" if hold else "unhold"
    key = "gk-%s-%s" % (verb, target["id"])
    lane = target.get("lane") or "quick"
    refusal = route_refusal(lane, workflow)
    if refusal:
        return None, refusal
    jobs = load_jobs()
    if find_active(jobs, key=key):
        return None, ("a %s signal for %s is already in flight"
                      % (verb, target["id"]))
    os.makedirs(HOLDS_DIR, exist_ok=True)
    script_path = os.path.join(HOLDS_DIR, key + ".script")
    with open(script_path, "wb") as f:
        f.write(_signal_script_body(workflow, target_path,
                                    hold).encode("utf-8"))
    with open(script_path, "rb") as f:
        digest = hashlib.sha256(f.read()).hexdigest()
    job = {
        "id": new_job_id(key),
        "key": key,
        "program": "syncyard",
        "workflow": workflow,
        "lane": lane,
        "cwd": default_cwd(lane, workflow),
        "expected_min": 2,
        "state": "submitted",
        "created_at": now_iso(),
        "run_id": None,
        "run_status": None,
        "run_conclusion": None,
        "adopted": False,
        "verdict_source": None,
        "watermarks": {},
        "flags": [],
        "maintenance": True,
        "notify_chat": target.get("notify_chat"),
        "priority": 0,
        "priority_source": "auto",
        "script_path": script_path,
        "script_sha256": digest,
    }
    save_job(job)
    ledger("submitted", job_id=job["id"], key=job["key"],
           program=job["program"], workflow=job["workflow"],
           lane=job["lane"], script_sha256=job["script_sha256"])
    return job["id"], None


def _request_checkpoint_hold(job):
    """Record a checkpoint-hold request on a job and queue its
    venue signal. Returns (signal_job_id, err):
    err is None when the signal is queued, and both are None
    when the hold was already requested. Shared by `gk hold`
    and `gk drain` so an operator hold and a
    drain raise the identical signal, and the harvest never
    asks which command raised it."""
    if job.get("hold_requested"):
        return None, None
    job["hold_requested"] = True
    job["hold_requested_at"] = now_iso()
    save_job(job)
    ledger("hold_requested", job_id=job["id"], key=job.get("key"),
           signal_path=hold_signal_path(job))
    return _submit_signal_job(job, hold=True)


def cmd_hold(args):
    """Request a cooperative checkpoint hold:
    record the request on the job, then deliver the signal
    file to its venue. Only a job that has not yet dispatched
    can act on the signal (it polls from its first step); the
    request is refused for grab jobs (no signal venue) and for
    terminal jobs."""
    job = _find_job(load_jobs(), args.job)
    if job is None:
        print("ERROR: no job with id/key '%s'" % args.job)
        return 2
    if job.get("workflow") == "grab.yml" \
            or job.get("workflow") not in CHECKPOINT_HOLDS_DIR:
        print("REFUSED: job %s runs %s, which has no hold-signal "
              "venue — grab jobs cannot be checkpoint-held."
              % (job["id"], job.get("workflow")))
        return 3
    if job["state"] in ("completed", "cancelled",
                        "held_at_checkpoint"):
        print("REFUSED: job %s is state=%s — there is no "
              "running or waiting work left to hold."
              % (job["id"], job["state"]))
        return 3
    if job.get("hold_requested"):
        print("hold already requested for %s (key=%s) at %s"
              % (job["id"], job.get("key"),
                 job.get("hold_requested_at")))
        return 0
    sid, err = _request_checkpoint_hold(job)
    if err:
        print("hold recorded on %s (key=%s), but the signal "
              "could not be queued: %s. The job will not see a "
              "signal until delivery succeeds — re-run 'gk hold' "
              "after fixing the cause."
              % (job["id"], job.get("key"), err))
        return 4
    print("HOLD REQUESTED for %s (key=%s): the signal file "
          "reaches the venue via %s; a job polling "
          "$SYNCYARD_HOLD_FILE stops at its next checkpoint. "
          "Note: a job already running cannot see a signal "
          "created after it started polling — see ."
          % (job["id"], job.get("key"), sid))
    return 0


# --- sweep: dispatch --------------------------------------------------------

def recorded_run_ids(jobs):
    return {str(j["run_id"]) for j in jobs if j.get("run_id")}


def capture_run_id(workflow, before_iso, taken):
    """Find the run this dispatch created: same workflow, createdAt >= the
    moment just before dispatch, earliest first, skipping ids already
    recorded against other jobs. Never latches an id that does not resolve
    (the list call IS the resolution). Returns run id or None."""
    data, err = gh_json(["run", "list", "-R", REPO, "--workflow", workflow,
                         "-L", "10", "--json", "databaseId,createdAt,status"])
    if err or not data:
        return None
    cands = [r for r in data
             if r.get("createdAt", "") >= before_iso
             and str(r["databaseId"]) not in taken]
    if not cands:
        return None
    cands.sort(key=lambda r: r["createdAt"])
    return int(cands[0]["databaseId"])


def dispatch_one(job, jobs, sole_lifter=None):
    """Returns True if the job now holds a run. Caller has already applied
    the lane/cap gates. Sets state=dispatching BEFORE the gh call so a
    killed sweep cannot double-dispatch."""
    # ChronoMesh exit guard (specs/019 lane E): dispatch is a claim,
    # and a claim needs the sweep lock plus a fresh disk re-read.
    # Before this, any unlocked caller (bespoke operator lifts, the
    # fleet mirror) dispatched whatever in-memory record it held, in
    # any state -- so no external dispatcher could claim a job
    # exact-once. Callers already holding the lock in this process
    # (sweep, disciplined lifts) pass straight through.
    if _SWEEP_LOCK_HELD and not os.path.isdir(LOCK_DIR):
        release_lock()  # released behind our back; flag only
    if not _SWEEP_LOCK_HELD:
        if not acquire_lock():
            return False
        try:
            return dispatch_one(job, jobs, sole_lifter=sole_lifter)
        finally:
            release_lock()
    try:
        with open(job_path(job["id"]), encoding="utf-8") as f:
            disk = json.load(f)
    except (OSError, ValueError):
        return False
    if (disk.get("state") != "submitted" or disk.get("run_id")
            or disk.get("backend") or not disk.get("lane")):
        ledger_soft("dispatch_refused_claimed", job_id=job["id"],
                    key=disk.get("key"), state=disk.get("state"),
                    backend=disk.get("backend"))
        job.clear(); job.update(disk)
        return False
    hold, hold_err = _dispatch_hold(disk)
    if hold_err or (hold and sole_lifter != hold["sole_lifter"]):
        # Spec 051, the last gate before gh, whoever called: a
        # held record dispatches only for its named sole lifter,
        # a malformed hold for nobody. The ordinary sweep passes
        # no lifter, so it can never lift one.
        ledger_soft("dispatch_refused_hold", job_id=job["id"],
                    key=disk.get("key"),
                    sole_lifter=(hold or {}).get("sole_lifter"),
                    malformed=bool(hold_err), error=hold_err)
        job.clear(); job.update(disk)
        return False
    job.clear(); job.update(disk)
    job["state"] = "dispatching"
    job["dispatching_at"] = now_iso()
    # job-timings/1, created at this claim for future dispatches
    # only (spec 051). Payload stamps stay null: no runner wrapper
    # returns payload exec/exit today, and GitHub run times are
    # not substitutes. A retryable failure's next claim starts a
    # fresh dict, so stamps never mix attempts.
    job["timings"] = {"schema": "job-timings/1", "backend": "syncyard",
                      "claim_at": now_ms_iso(),
                      "payload_started_at_ms": None,
                      "payload_finished_at_ms": None}
    if not save_job_safe(job, "pre_dispatch"):
        # Never dispatch what could not be recorded first:
        # the record on disk still reads submitted, so the job is
        # simply skipped this pass and retried by the next sweep.
        job["state"] = "submitted"
        job.pop("dispatching_at", None)
        return False
    ledger("dispatching", job_id=job["id"], key=job["key"],
           workflow=job["workflow"], lane=job["lane"])
    before = now_iso()
    lane_label = LANE_LABEL[job["lane"]]
    if job["workflow"] == "grab.yml":
        gh_args = ["workflow", "run", "grab.yml", "-R", REPO,
                   "-f", "path=" + job["grab_path"],
                   "-f", "lane=" + lane_label]
    else:
        try:
            with open(job["script_path"], "rb") as f:
                script_data = f.read()
        except OSError as e:
            # A missing or unreadable script file must fail THIS job
            # only, never the sweep. The classic cause is a script
            # staged in /tmp and wiped by a VM replacement between
            # submit and dispatch (field case 2026-11-04:
            # spec053-f0-build-repair-2026-11-04, whose FileNotFoundError
            # killed the sweep and left the record wedged in
            # dispatching). Return the job to submitted with the
            # error on the record: a restaged script revives it on a
            # later sweep with no operator surgery, and the pass
            # continues to the next waiting job in the same call.
            job["state"] = "submitted"
            job["last_dispatch_error"] = (
                "script unreadable: %s" % e)[:300]
            job.pop("dispatching_at", None)
            save_job_safe(job, "dispatch_failed_retryable")
            ledger("dispatch_failed_retryable", job_id=job["id"],
                   key=job["key"], error=job["last_dispatch_error"])
            return False
        # Byte-exact identity (spec 049): the file is re-read at
        # dispatch, so prove it is still the submitted bytes before
        # encoding that same buffer. A changed, overwritten, or
        # truncated script -- or a record with no recorded hash --
        # is refused loudly for this job only, never dispatched
        # under the old hash and never silently re-hashed. The job
        # returns to submitted, so restoring the submitted bytes
        # revives it on a later sweep, as with an unreadable script.
        actual_sha256 = hashlib.sha256(script_data).hexdigest()
        if actual_sha256 != job.get("script_sha256"):
            job["state"] = "submitted"
            job["last_dispatch_error"] = (
                "script hash mismatch: recorded=%s actual=%s; "
                "refusing to dispatch changed bytes"
                % (job.get("script_sha256"), actual_sha256))[:300]
            job.pop("dispatching_at", None)
            save_job_safe(job, "dispatch_refused_script_hash_mismatch")
            ledger("dispatch_refused_script_hash_mismatch",
                   job_id=job["id"], key=job["key"],
                   recorded_script_sha256=job.get("script_sha256"),
                   actual_script_sha256=actual_sha256,
                   error=job["last_dispatch_error"])
            print("REFUSED dispatch job %s: %s"
                  % (job["id"], job["last_dispatch_error"]),
                  file=sys.stderr)
            return False
        payload = base64.b64encode(script_data).decode("ascii")
        gh_args = ["workflow", "run", job["workflow"], "-R", REPO,
                   "-f", "cmd_b64=" + payload,
                   "-f", "lane=" + lane_label]
        if job.get("cwd"):
            gh_args += ["-f", "cwd=" + job["cwd"]]
        if job.get("image"):
            gh_args += ["-f", "image=" + job["image"]]
        if job.get("mounts"):
            gh_args += ["-f", "mounts=" + job["mounts"]]
        hold_path = hold_signal_path(job)
        if hold_path:
            gh_args += ["-f", "hold_file=" + hold_path]
    job["timings"]["dispatch_call_started_at"] = now_ms_iso()
    rc, out, err = run_cmd(["gh"] + gh_args, timeout=60)
    job["timings"]["dispatch_call_returned_at"] = now_ms_iso()
    run_id = None
    # Newer gh prints the created run URL on stdout - most robust capture.
    m = re.search(r"/actions/runs/(\d+)", out or "")
    if m:
        rid = m.group(1)
        if rid not in recorded_run_ids(jobs):
            run_id = int(rid)
    if run_id is None:
        run_id = capture_run_id(job["workflow"], before,
                                recorded_run_ids(jobs))
    if run_id is not None:
        job["state"] = "dispatched"
        job["run_id"] = run_id
        job["dispatched_at"] = now_iso()
        job.pop("dispatching_at", None)
        save_job_safe(job, "dispatched")
        ledger("dispatched", job_id=job["id"], key=job["key"],
               run_id=run_id, gh_rc=rc)
        return True
    if rc != 0:
        # gh itself failed and no run materialized: safe to retry next sweep.
        job["state"] = "submitted"
        job["last_dispatch_error"] = (err or "").strip()[:300]
        job.pop("dispatching_at", None)
        save_job_safe(job, "dispatch_failed_retryable")
        ledger("dispatch_failed_retryable", job_id=job["id"],
               key=job["key"], gh_rc=rc,
               error=job["last_dispatch_error"])
    else:
        # gh claims success but we cannot identify the run: do NOT guess
        # and do NOT auto-redispatch (that is the double-dispatch trap).
        job["state"] = "dispatching"
        if "dispatch_unconfirmed" not in job["flags"]:
            job["flags"].append("dispatch_unconfirmed")
        save_job_safe(job, "dispatch_unconfirmed")
        ledger("dispatch_unconfirmed", job_id=job["id"], key=job["key"])
    return False


def _signal_hold_exempt(job):
    """route 2 exception: the gatekeeper's own signal
    jobs (maintenance jobs keyed gk-reboot-*, gk-hold-* or
    gk-unhold-* or gk-power-*) are exempt from a host dispatch hold. The
    hold exists to stop NEW work starting on a host that is
    going down; a signal job is not new work, it IS the
    going-down / drain mechanism — if the hold blocked it,
    the maintenance route could never deliver its own
    signal, and a drain could never deliver the checkpoint
    holds it exists to raise. One predicate, shared by the
    dispatch pass and the fleet snapshot's held marks."""
    return bool(job.get("maintenance")) and str(
        job.get("key") or "").startswith(
            (REBOOT_KEY_PREFIX, "gk-hold-", "gk-unhold-",
             "gk-power-"))


# --- Adaptive lanes: capability, history, auto routing -----------

def _run_duration_min(job):
    """A completed job's actual run duration in minutes:
    first-seen-in-progress to completion, falling back to
    dispatch-to-completion. None when the record cannot say."""
    end = parse_iso(job.get("completed_at"))
    start = parse_iso(job.get("first_seen_in_progress_at")
                      or job.get("dispatched_at"))
    if start is None or end is None:
        return None
    mins = minutes_between(start, end)
    return mins if mins is not None and mins >= 0 else None


def program_history(jobs, program):
    """The program's recent actuals: its ten most
    recent completed jobs — median run duration, the dominant
    resource class of the lanes they ran on, and the last lane.
    Computed from the queue records themselves; nothing is
    cached, so the estimate can never drift from the record."""
    done = [j for j in jobs
            if j.get("program") == program and j.get("lane")
            and j.get("completed_at")]
    done.sort(key=lambda j: j.get("completed_at") or "", reverse=True)
    recent = done[:10]
    durs = [d for d in (_run_duration_min(j) for j in recent)
            if d is not None]
    classes = {}
    for j in recent:
        cls = LANE_CLASS.get(j["lane"], "any")
        classes[cls] = classes.get(cls, 0) + 1
    dominant = None
    if classes:
        dominant = max(sorted(classes), key=lambda c: classes[c])
    return {
        "samples": len(recent),
        "median_min": (round(statistics.median(durs), 1) if durs
                       else None),
        "dominant_class": dominant,
        "last_lane": recent[0]["lane"] if recent else None,
        "durations_min": [round(d, 1) for d in durs],
    }


def capability_view(host, hosts_state=None, now=None):
    """(snapshot, stale) for a host. The snapshot is
    the record stored by `gk probe-host`; a missing snapshot
    reads as (None, True). Staleness is judged against
    lanes.capability_max_age_min; an unparseable probed_at is
    stale — unknown age is never treated as fresh."""
    if hosts_state is None:
        hosts_state = load_hosts_state()
    rec = (hosts_state.get(host) or {}).get("capability")
    if not isinstance(rec, dict):
        return None, True
    age = minutes_between(parse_iso(rec.get("probed_at")), now or now_dt())
    return rec, (age is None or age > CAPABILITY_MAX_AGE_MIN)


def _venue_match(job, lane_name):
    """Does the lane's venue match the job's venue preference?
    A scoring term only — eligibility is resolve_auto_lane's."""
    venue = job.get("venue") or "auto"
    if venue == "auto":
        return False
    host = LANE_HOST.get(lane_name)
    htype = HOST_TYPE.get(host)
    if venue == "docker":
        return htype == "docker"
    if venue == "wsl":
        return htype == "wsl2" or job.get("workflow") == "wsl.yml"
    if venue == "native":
        return htype not in ("wsl2", "docker")
    return False


def resolve_auto_lane(job, ctx):
    """The auto scorer: a deterministic pure function
    of its recorded inputs. ctx carries the lane table
    (LANES order), per-lane load, the locks map, the held-host
    set, per-host capability views, the program history, and
    the evaluation instant. Returns (lane_name | None,
    snapshot) — the snapshot is the audit record: every input
    and every per-lane verdict, eligible or not."""
    needs = job.get("needs") or {}
    venue = job.get("venue") or "auto"
    history = ctx["history"]
    expected = job.get("expected_min")
    if expected is None:
        expected = history.get("median_min")
    want_kind = "grab" if job.get("workflow") == "grab.yml" else "execute"
    lanes_eval = {}
    cap_facts = {}
    degraded = False
    best = None
    for name in sorted(ctx["lanes"]):
        lane = ctx["lanes"][name]
        host = lane["host"]
        cap, stale = ctx["capabilities"].get(host, (None, True))
        usable = cap if (cap is not None and not stale) else None
        if usable is None:
            degraded = True
        elif host not in cap_facts:
            cap_facts[host] = {
                "probed_at": cap.get("probed_at"), "stale": stale,
                "cpu_cores": cap.get("cpu_cores"),
                "ram_total_mb": cap.get("ram_total_mb"),
                "ram_free_mb": cap.get("ram_free_mb"),
                "storage_free_gb": cap.get("storage_free_gb"),
                "gpus": cap.get("gpus"), "venues": cap.get("venues"),
            }
        load = ctx["load"].get(name, {"executing": 0, "waiting": 0})
        reasons = []
        route = route_check(name, job.get("workflow"))
        if route is None or route[1] != want_kind:
            reasons.append("lane does not serve workflow %s as %s"
                           % (job.get("workflow"), want_kind))
        if host in ctx["held_hosts"]:
            reasons.append("host %s held (going down)" % host)
        lock_rec = ctx["locks"].get(name)
        if (lock_rec and lock_rec.get("state") == "active"
                and lock_rec.get("program") != job.get("program")
                and not job.get("maintenance")):
            reasons.append("lane locked by %s"
                           % lock_rec.get("program"))
        # Hard resource hints: a hard hint is never
        # guessed at — a GPU need requires an affirmative lane
        # class or affirmative fresh probe evidence.
        if needs.get("gpu"):
            cls = lane.get("resource_class", "any")
            if cls == "cpu":
                reasons.append("gpu need unmet: lane class is cpu")
            elif cls == "any" and not (usable and usable.get("gpus")):
                reasons.append(
                    "gpu need unmet: no GPU evidenced for this lane's "
                    "host (class 'any' needs a fresh probe listing one)")
            vram = needs.get("gpu_vram_mb")
            if vram is not None:
                biggest = max([g.get("vram_mb") or 0
                               for g in (usable or {}).get("gpus") or []],
                              default=0)
                if not usable or biggest < vram:
                    reasons.append(
                        "gpu vram need %d MB unmet (largest evidenced "
                        "GPU: %s)" % (vram, biggest if usable else "none"))
        if needs.get("ram_mb") is not None and usable is not None \
                and usable.get("ram_total_mb") is not None \
                and usable["ram_total_mb"] < needs["ram_mb"]:
            reasons.append("ram need %d MB exceeds host total %d MB"
                           % (needs["ram_mb"], usable["ram_total_mb"]))
        if needs.get("cpu_cores") is not None and usable is not None \
                and usable.get("cpu_cores") is not None \
                and usable["cpu_cores"] < needs["cpu_cores"]:
            reasons.append("cpu need %d cores exceeds host cores %d"
                           % (needs["cpu_cores"], usable["cpu_cores"]))
        if needs.get("storage_mb") is not None and usable is not None \
                and usable.get("storage_free_gb") is not None \
                and usable["storage_free_gb"] * 1024 < needs["storage_mb"]:
            reasons.append("storage need %d MB exceeds host free %d MB"
                           % (needs["storage_mb"],
                              int(usable["storage_free_gb"] * 1024)))
        # Venue eligibility: eligibility plus the
        # _venue_match scoring bonus — never a translation.
        if venue == "docker":
            if not job.get("image"):
                reasons.append("docker venue requires --image")
            elif usable is not None \
                    and "docker" not in (usable.get("venues") or []):
                reasons.append("docker venue not probed on host %s" % host)
        elif venue == "wsl":
            # Through route_check, not the host table
            # alone, so a lane addition counts here too.
            serves_wsl = route_check(name, "wsl.yml") is not None
            if HOST_TYPE.get(host) != "wsl2" and not serves_wsl:
                reasons.append("wsl venue: lane %s serves no wsl.yml"
                               % name)
            elif usable is not None and HOST_TYPE.get(host) == "windows" \
                    and "wsl" not in (usable.get("venues") or []):
                reasons.append("wsl venue not probed on host %s" % host)
        elif venue == "native":
            if HOST_TYPE.get(host) in ("wsl2", "docker"):
                reasons.append("native venue excludes %s hosts"
                               % HOST_TYPE.get(host))
        if reasons:
            lanes_eval[name] = {"host": host, "eligible": False,
                                "reasons": reasons, "score": None,
                                "load": load}
            continue
        score = 100
        score -= 15 * load["executing"] + 5 * load["waiting"]
        if expected is not None:
            lo, hi = lane.get("duration_band") or (None, None)
            if lo is not None and expected < lo:
                score -= 40
            elif hi is not None and expected > hi:
                score -= 10
            else:
                score += 20
        if history.get("dominant_class") is not None \
                and history["dominant_class"] == lane.get(
                    "resource_class", "any"):
            score += 10
        if history.get("last_lane") == name:
            score += 5
        if _venue_match(job, name):
            score += 10
        if needs.get("ram_mb") is not None and usable is not None \
                and usable.get("ram_free_mb") is not None \
                and usable["ram_free_mb"] >= 2 * needs["ram_mb"]:
            score += 5
        lanes_eval[name] = {"host": host, "eligible": True,
                            "reasons": [], "score": score, "load": load}
        if best is None or score > lanes_eval[best]["score"]:
            best = name
    snapshot = {
        "evaluated_at": ctx["now_iso"],
        "program": job.get("program"),
        "workflow": job.get("workflow"),
        "needs": needs,
        "venue": venue,
        "expected_min_used": expected,
        "expected_source": ("declared" if job.get("expected_min")
                            is not None else
                            "history" if history.get("median_min")
                            is not None else None),
        "history": history,
        "degraded": degraded,
        "capability": cap_facts,
        "lanes": lanes_eval,
        "chosen": best,
        "score": lanes_eval[best]["score"] if best else None,
    }
    return best, snapshot


def _resolve_auto_jobs(jobs, locks, held_hosts):
    """The impure shell: evaluate every
    lane-less submitted job once, persist the outcome through
    the verified-write path, ledger it. Placement writes the
    lane — from then on the job is an ordinary explicit-lane
    job and is never re-resolved. Non-placement records the
    evaluation and ledgers auto_no_fit once per distinct
    unmet-reason set, so a waiting job does not spam the
    ledger every sweep."""
    pending = [j for j in jobs
               if j.get("state") == "submitted" and j.get("lane") is None
               and "dispatch_hold" not in j]
    if not pending:
        return
    hosts_state = load_hosts_state()
    now = now_dt()
    load = {}
    for j in jobs:
        lane = j.get("lane")
        if not lane:
            continue
        entry = load.setdefault(lane, {"executing": 0, "waiting": 0})
        if j["state"] in RUN_HOLDING_STATES:
            entry["executing"] += 1
        elif j["state"] == "submitted":
            entry["waiting"] += 1
    lane_ctx = {n: {"host": LANE_HOST[n],
                    "resource_class": LANE_CLASS.get(n, "any"),
                    "duration_band": LANE_BAND.get(n, (None, None))}
                for n in LANES}
    capabilities = {}
    for host in {LANE_HOST[n] for n in LANES}:
        capabilities[host] = capability_view(host, hosts_state, now)
    for job in pending:
        ctx = {"lanes": lane_ctx, "load": load, "locks": locks,
               "held_hosts": held_hosts, "capabilities": capabilities,
               "history": program_history(jobs, job.get("program")),
               "now_iso": now_iso()}
        chosen, snapshot = resolve_auto_lane(job, ctx)
        if chosen is not None:
            job["lane"] = chosen
            if job.pop("cwd_auto", None):
                job["cwd"] = default_cwd(chosen, job["workflow"])
            job["auto_route"] = snapshot
            save_job_safe(job, "auto_routed")
            ledger("auto_routed", job_id=job["id"], key=job["key"],
                   program=job["program"], lane=chosen,
                   score=snapshot["score"], degraded=snapshot["degraded"])
            if snapshot["degraded"]:
                ledger("auto_degraded", job_id=job["id"],
                       key=job["key"], lane=chosen,
                       reason="capability snapshot missing or stale; "
                              "routed on bands, load and history")
        else:
            reasons = sorted({r for e in snapshot["lanes"].values()
                              for r in e["reasons"]})
            snapshot["unmet"] = reasons
            job["auto_wait"] = snapshot
            save_job_safe(job, "auto_wait")
            prev = (job.get("auto_no_fit_reasons") or [])
            if reasons != prev:
                job["auto_no_fit_reasons"] = reasons
                save_job_safe(job, "auto_no_fit")
                ledger("auto_no_fit", job_id=job["id"], key=job["key"],
                       program=job["program"], reasons=reasons)


def dispatch_pass(jobs, runs_by_id, only_job_id=None, sole_lifter=None):
    """Returns number of jobs dispatched this sweep. With
    only_job_id (the sole lifter's explicit path, spec 051) the
    pass considers that one job only and touches nothing else:
    no auto routing, no stale-dispatching flags for other jobs."""
    dispatched = 0
    # Lane locks: expiry is evaluated at
    # dispatch time, at the head of the pass — an expired lock
    # behaves exactly like a release from this pass on.
    locks = expire_locks(jobs=jobs)
    # Host dispatch holds (+ down holds
    # and drain holds alike) are computed here, ahead of their
    # use in the loop below, because auto routing must treat a
    # held host's lanes as ineligible too.
    held_hosts = {h for h, r in load_hosts_state().items()
                  if r.get("hold") or r.get("drain_hold")}
    # Auto routing: lane-less
    # submitted jobs are resolved against this landscape —
    # locks and holds already applied — before ordering. A
    # resolved job then faces every gate below exactly as an
    # explicit submission does; an unresolved one is skipped
    # by the loop and re-evaluated next pass.
    if only_job_id is None:
        _resolve_auto_jobs(jobs, locks, held_hosts)
    # Stale dispatching states: flag for a human, never auto-redispatch.
    for j in jobs if only_job_id is None else []:
        if j["state"] == "dispatching" and not j.get("run_id"):
            age = minutes_between(parse_iso(j.get("dispatching_at")), now_dt())
            if age is not None and age > STALE_DISPATCHING_MIN:
                if "stale_dispatching" not in j["flags"]:
                    j["flags"].append("stale_dispatching")
                    save_job_safe(j, "stale_dispatching")
                    ledger("stale_dispatching", job_id=j["id"], key=j["key"],
                           age_min=round(age, 1))
    holding = [j for j in jobs
               if j["state"] in RUN_HOLDING_STATES
               and j.get("run_status") != "completed"]
    active_count = len(holding)
    held_lane_counts = {}
    for j in holding:
        held_lane_counts[j["lane"]] = held_lane_counts.get(j["lane"], 0) + 1
    held_hashes = {(j["workflow"], j.get("script_sha256")) for j in holding
                   if j.get("script_sha256")}
    # Effective dispatch order: the
    # optimizer's unified key, evaluated once against a single
    # instant so the whole pass orders consistently.
    now = now_dt()
    waiting = sorted([j for j in jobs if j["state"] == "submitted"
                      and (only_job_id is None
                           or j["id"] == only_job_id)],
                     key=lambda j: dispatch_sort_key(j, now))
    # Admission under a pause/focus record is one rule,
    # evaluated before ordering: maintenance flows; a
    # job the focus record admits flows; the gatekeeper's own
    # reboot jobs flow via the maintenance exemption, as today.
    # A STOP record admits nothing beyond maintenance, exactly
    # as today's combined check did. Drain changes no
    # admission — it only adds the settle transition.
    prec = pause_record()
    gate_active = prec is not None or stop_state() is not None
    # Host dispatch holds: a host that
    # has gone down, or is under a deliberate drain hold, takes no
    # new dispatches on any of its lanes — maintenance included,
    # the host is going away — until the hold is cleared
    # (Phase 1: `gk host-resume`; the recovery handshake
    # replaces it in Phase 5). Queued jobs wait; nothing reroutes.
    # (held_hosts itself is computed at the head of the pass —
    # auto routing must exclude the same held set,
    # drain holds included.)
    # route 2 exception: the gatekeeper's own signal
    # jobs are exempt from the host hold (_signal_hold_exempt).
    lanes_live = os.path.isfile(LANES_LIVE_FILE)
    for job in waiting:
        if job.get("lane") is None:
            continue  # auto job with no fit yet: waits
        if "dispatch_hold" in job and sole_lifter is None:
            continue  # spec 051: only its named lifter, explicitly
        maint = bool(job.get("maintenance"))
        if gate_active and not maint:
            if prec is None or focus_match(job, prec) is None:
                continue  # held by the pause/focus/stop gate
        if LANE_HOST.get(job["lane"]) in held_hosts \
                and not _signal_hold_exempt(job):
            continue  # host going down: held (see status board)
        # Lane priority lock: while the lane
        # is ACTIVE-locked by another program, a non-maintenance
        # job waits — not refused, not reordered; its watermarks
        # escalate as the visibility mechanism. Priority is
        # never consulted here: it cannot trump a lock.
        # Maintenance bypasses and is ledgered when it
        # lands below.
        lock_rec = locks.get(job["lane"])
        lock_foreign_active = bool(
            lock_rec and lock_rec.get("state") == "active"
            and lock_rec.get("program") != job.get("program"))
        if lock_foreign_active and not maint:
            continue  # lane locked by another program
        if not lanes_live and active_count >= MAX_ACTIVE_DISPATCHED \
                and not maint:
            ledger("dispatch_deferred_cap", job_id=job["id"], key=job["key"],
                   active=active_count, cap=MAX_ACTIVE_DISPATCHED)
            continue
        if held_lane_counts.get(job["lane"], 0) \
                >= LANE_CONCURRENCY.get(job["lane"], 1) and not maint:
            continue  # lane serialization: another job of this class is live
        if (job["workflow"], job.get("script_sha256")) in held_hashes:
            ledger("dispatch_skipped_duplicate", job_id=job["id"],
                   key=job["key"], workflow=job["workflow"],
                   script_sha256=job.get("script_sha256"))
            continue
        # The ordinary pass keeps the two-argument call shape
        # existing callers and stubs use; only an explicit lift
        # names a lifter.
        if (dispatch_one(job, jobs) if sole_lifter is None
                else dispatch_one(job, jobs, sole_lifter=sole_lifter)):
            dispatched += 1
            if lock_foreign_active and maint:
                # the operator's class is
                # never locked out of his own door, and every
                # bypass of an ACTIVE lock is on the record.
                ledger("lock_bypassed", job_id=job["id"],
                       key=job["key"], lane=job["lane"],
                       holder=lock_rec.get("program"))
            active_count += 1
            held_lane_counts[job["lane"]] = \
                held_lane_counts.get(job["lane"], 0) + 1
            if job.get("script_sha256"):
                held_hashes.add((job["workflow"], job["script_sha256"]))
    return dispatched


# --- sweep: watch + watermarks ----------------------------------------------

def current_step(run_id):
    """One jobs call - used ONLY for a run that has breached executing W1,
    to compare step progression across breaches. Returns 'N:name' or None."""
    data, err = gh_json(["api", "repos/%s/actions/runs/%s/jobs"
                         % (REPO, run_id)])
    if err or not data or not data.get("jobs"):
        return None
    steps = data["jobs"][0].get("steps") or []
    for s in steps:
        if s.get("status") == "in_progress":
            return "%s:%s" % (s.get("number"), s.get("name"))
    return None


def extract_log_lines(raw):
    """gh run view --log lines are 'job<TAB>step<TAB>timestamp content'.
    Return content lines (prefix stripped when the shape matches)."""
    lines = []
    for line in raw.splitlines():
        parts = line.split("\t")
        content = parts[-1] if len(parts) >= 3 else line
        content = re.sub(r"^\d{4}-\d{2}-\d{2}T[0-9:.]+Z ", "", content)
        lines.append(content)
    return lines


def fetch_log_archive(run_id):
    """Fallback log source: the REST logs archive (a zip of per-step text
    files). Some runs' logs cannot be read by `gh run view --log` at all
    (observed 2026-10-27, run 40512763692: --log failed on every attempt
    while the archive read fine). Returns combined text or None."""
    import io
    import zipfile
    # Through run_cmd in binary mode (audit F7): the archive is zip
    # bytes, and the fetch keeps the helper's 124/127 exit-shape
    # normalization instead of bypassing it with a direct launch.
    rc, out, _err = run_cmd(
        ["gh", "api", "repos/%s/actions/runs/%s/logs" % (REPO, run_id)],
        timeout=180, binary=True)
    if rc != 0 or not out:
        return None
    try:
        zf = zipfile.ZipFile(io.BytesIO(out))
    except zipfile.BadZipFile:
        return None
    chunks = []
    for name in sorted(zf.namelist()):
        if name.endswith(".txt"):
            chunks.append(zf.read(name).decode("utf-8", "replace"))
    return "\n".join(chunks) if chunks else None


def fetch_log_once(job):
    rc, out, err = run_cmd(["gh", "run", "view", str(job["run_id"]), "-R",
                            REPO, "--log"], timeout=180)
    via = "gh-log"
    if rc != 0 or not out:
        out = fetch_log_archive(job["run_id"])
        via = "api-archive"
    if not out:
        job["log_pending"] = True
        ledger_soft("log_fetch_failed", job_id=job["id"], key=job["key"],
                    run_id=job["run_id"], rc=rc)
        return False
    lines = extract_log_lines(out)
    job["log_tail"] = lines[-200:]
    job["markers"] = [ln for ln in lines if MARKER_RE.match(ln.strip())]
    job["log_fetched_at"] = now_iso()
    job["log_pending"] = False
    job["log_source"] = via
    job["verdict_source"] = "markers"
    ledger_soft("log_harvested", job_id=job["id"], key=job["key"],
                run_id=job["run_id"], markers=len(job["markers"]),
                log_lines=len(lines), via=via)
    return True


# --- staging store harvest (staging-store build, 2026-11-09) ----------------
# The fleet staging store on mini-server (design recorded 2026-11-09,
# build record STAGING-STORE-BUILD-2026-11-09.md): producing hosts push
# files over 2 MB by SFTP into per-host subtrees of the store; this
# machinery pulls them for completed jobs whose logs carried STAGED_FILE
# markers. Design pins, from the two accepted red team passes:
#   - the marker governs, solely; the meta file is an advisory
#     cross-check (F9/FBB-2). Any marker/meta disagreement is the
#     mismatch path, after a stability re-read (D6).
#   - durable pending state on the job record (job["staging"]) plus a
#     pass over completed jobs with pending staging, ONE job per sweep
#     pass (FBB-1/FDB-6). watch_pass only initializes entries.
#   - verdict order: transport exit status, then byte count, then
#     hash (FBB-8). Transport failures and truncated pulls DEFER and
#     retry on a later pass; they never quarantine, never mismatch.
#   - marker fields are validated before they touch a path or an
#     argument vector (F5/FBB-3): job= must equal the record's own id,
#     name= the basename grammar, sha256= strict lowercase hex64,
#     bytes= an integer inside the per-file cap. All sftp calls use
#     fixed argument vectors; no shell strings anywhere in this path.
#   - the harvester lstat's (via the job-dir listing) before pulling
#     and refuses anything that is not a regular file (F6). Deletes
#     are conditional and exact-path only (meta re-read unchanged
#     immediately before; no recursive delete anywhere) (FBB-7).
#   - the staging verdict is ledgered and the job record saved BEFORE
#     any remote delete or quarantine move is issued (FDB-2); a
#     harvested verdict is re-derivable from the ledger alone.
#   - absence is not expiry (FDB-4): staging_expired is recorded only
#     with a sweeper tombstone naming the pair; absence with the pair
#     in quarantine resolves as the mismatch it was; any other absence
#     is staging_missing with the checks performed recorded.
#   - the run attempt is pinned on the job record at first processing
#     (FDB-5); a changed attempt stops the harvest and re-derives the
#     marker set from the new attempt's log.
#   - meta pulls are size-capped (FDB-8); three-way size agreement
#     (marker == meta == server listing) is required before any data
#     pull. TTL never runs on meta content here: expiry is the
#     sweeper's first-seen registry on mini-server (F3/FBB-4). The
#     gatekeeper's clock-skew cross-check compares the meta's
#     pushed_at against the job's own run window (a push cannot
#     postdate the job that printed its marker): disagreement over
#     STAGING_SKEW_S ledgers staging_clock_skew.

STAGING_SFTP_HOST = os.environ.get(
    "SYNCYARD_STAGING_HOST", "mini-server.tailbfa48d.ts.net")
STAGING_SFTP_USER = "staging"
STAGING_KEY = os.environ.get(
    "SYNCYARD_STAGING_KEY",
    os.path.join(os.path.expanduser("~"), ".ssh", "syncyard-staging-gk"))
STAGING_KNOWN_HOSTS = os.environ.get(
    "SYNCYARD_STAGING_KNOWN_HOSTS",
    os.path.join(os.path.expanduser("~"), ".ssh", "known_hosts_staging"))
# The gatekeeper reaches the tailnet through the runtime tunnel proxy;
# SYNCYARD_STAGING_PROXY=none disables the ProxyCommand (direct route).
STAGING_PROXY = os.environ.get(
    "SYNCYARD_STAGING_PROXY",
    os.path.join(os.path.expanduser("~"), "workspace", "tools",
                 "ts-connect.py"))
STAGING_HARVEST_DIR = os.path.join(BASE, "staging-harvest")
STAGING_META_MAX_BYTES = 65536
STAGING_FILE_CAP_BYTES = 4000000000
STAGING_SKEW_S = 600
STAGING_MIN_FREE_BYTES = 536870912
# Audit F9: a permanently failing transport must not defer once
# per sweep forever. After this many attempts the entry leaves
# the pending set with a named escalation event for a human.
STAGING_DEFER_ESCALATION_ATTEMPTS = 5

_STAGED_FILE_RE = re.compile(
    r"^STAGED_FILE job=(\S+) name=(\S+) bytes=(\S+) sha256=(\S+)\s*$")
_STAGED_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_STAGED_SHA_RE = re.compile(r"^[0-9a-f]{64}$")
_SFTP_LS_RE = re.compile(
    r"^([\-dl][rwxstST\-]{9})\s+\S+\s+\S+\s+\S+\s+(\d+)\s+"
    r"\S+\s+\S+\s+\S+\s+(.+)$")


def _staging_sftp_argv():
    argv = ["sftp", "-b", "-",
            "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes",
            "-oUserKnownHostsFile=" + STAGING_KNOWN_HOSTS,
            "-oConnectTimeout=25",
            "-oServerAliveInterval=15",
            "-oServerAliveCountMax=4",
            "-i", STAGING_KEY]
    if STAGING_PROXY and STAGING_PROXY != "none":
        argv.append("-oProxyCommand=%s %%h %%p" % STAGING_PROXY)
    argv.append("%s@%s" % (STAGING_SFTP_USER, STAGING_SFTP_HOST))
    return argv


def _sftp_run(commands, timeout=180):
    """One batch sftp session against the staging store. A command
    prefixed with '-' makes sftp log its failure and continue; an
    unprefixed failure aborts the batch with a non-zero exit.
    Returns (rc, stdout, stderr); rc 124 on timeout, 127 on spawn
    failure (the run_cmd discipline, via run_cmd itself so the
    launch goes through the gatekeeper's one disciplined helper)."""
    return run_cmd(_staging_sftp_argv(), timeout=timeout,
                   input_text="\n".join(commands) + "\n")


def _sftp_list(path):
    """List one remote directory. Returns (state, entries) where
    state is 'ok', 'absent' (the server said no such file), or
    'error' (transport or protocol failure), and entries maps
    basename -> (kind, size) with kind 'file', 'dir', 'link' or
    'other'. The listing doubles as the harvester's lstat."""
    rc, out, err = _sftp_run(["ls -l " + path], timeout=90)
    if rc != 0:
        if "no such file" in (err or "").lower():
            return "absent", {}
        return "error", {}
    entries = {}
    for line in out.splitlines():
        line = line.strip()
        if not line or line.startswith("sftp>"):
            continue
        m = _SFTP_LS_RE.match(line)
        if not m:
            continue
        perms, size, name = m.group(1), int(m.group(2)), m.group(3)
        if " -> " in name:
            name = name.split(" -> ")[0]
        name = name.rstrip("/").split("/")[-1]
        kind = {"-": "file", "d": "dir", "l": "link"}.get(perms[0],
                                                          "other")
        entries[name] = (kind, size)
    return "ok", entries


def _sftp_get(remote, local, timeout=180):
    rc, _out, _err = _sftp_run(["get %s %s" % (remote, local)],
                               timeout=timeout)
    return rc


def _sftp_put(local, remote):
    rc, _out, _err = _sftp_run(["put %s %s" % (local, remote)],
                               timeout=90)
    return rc


def _staging_remote(job, host):
    """Remote paths for one job, gatekeeper view (the gatekeeper
    account's chroot is the store root)."""
    store = "/hosts/%s/store" % host
    return {
        "dir": "%s/%s" % (store, job["id"]),
        "quarantine_dir": "%s/quarantine/%s" % (store, job["id"]),
        "quarantine_parent": "%s/quarantine" % store,
        "tombstones": "%s/.tombstones" % store,
    }


def _staging_ledger_has(event, job_id, filename):
    """True when the ledger already carries this event for this
    (job, filename) — the FDB-2 recovery source when a record save
    failed in a write wave."""
    try:
        with open(LEDGER, encoding="utf-8") as f:
            for raw in f:
                if event not in raw or job_id not in raw:
                    continue
                try:
                    ev = json.loads(raw)
                except ValueError:
                    continue
                if (ev.get("event") == event
                        and ev.get("job_id") == job_id
                        and ev.get("filename") == filename):
                    return True
    except OSError:
        pass
    return False


def staging_init(job, force=False):
    """Initialize durable pending-staging entries from the job's
    harvested STAGED_FILE markers (FBB-1). Pure record mutation
    (plus ledger lines for refused markers and conflicting
    duplicates); the caller saves. Returns True when the record
    changed."""
    markers = job.get("markers") or []
    lines = [m for m in markers
             if m.strip().startswith("STAGED_FILE")]
    if not lines:
        return False
    if (not force and job.get("staging")
            and job.get("staging_run_id") == job.get("run_id")):
        return False
    entries = {}
    order = []
    for line in lines:
        m = _STAGED_FILE_RE.match(line.strip())
        if not m:
            ledger("staging_refused", job_id=job["id"], key=job["key"],
                   run_id=job.get("run_id"), filename=None,
                   reason="marker_malformed", marker=line.strip()[:160])
            continue
        mjob, name, sbytes, sha = m.groups()
        problem = None
        nbytes = None
        if mjob != job["id"]:
            problem = "marker_job_mismatch"
        elif not _STAGED_NAME_RE.match(name):
            problem = "filename_grammar"
        elif not _STAGED_SHA_RE.match(sha):
            problem = "sha256_grammar"
        else:
            try:
                nbytes = int(sbytes)
            except ValueError:
                problem = "bytes_grammar"
            else:
                if not 0 < nbytes <= STAGING_FILE_CAP_BYTES:
                    problem = "bytes_out_of_range"
        if problem:
            ledger("staging_refused", job_id=job["id"], key=job["key"],
                   run_id=job.get("run_id"), filename=name,
                   reason=problem)
            continue
        if name in entries:
            prev = entries[name]
            if (prev["bytes"] != nbytes or prev["sha256"] != sha) \
                    and prev["status"] == "pending":
                prev["status"] = "hash_mismatch"
                prev["detail"] = "conflicting_duplicate_markers"
                prev["updated_at"] = now_iso()
                ledger("staging_hash_mismatch", job_id=job["id"],
                       key=job["key"], run_id=job.get("run_id"),
                       filename=name,
                       recorded_sha256=prev["sha256"],
                       other_sha256=sha, pulled_sha256=None,
                       meta_sha256=None,
                       detail="conflicting_duplicate_markers")
            continue
        entries[name] = {
            "name": name, "bytes": nbytes, "sha256": sha,
            "run_id": job.get("run_id"),
            "host": LANE_HOST.get(job.get("lane")),
            "status": "pending", "attempts": 0, "detail": None,
            "created_at": now_iso(), "updated_at": now_iso(),
        }
        order.append(name)
    job["staging"] = [entries[n] for n in order]
    job["staging_run_id"] = job.get("run_id")
    return True


def _staging_defer(job, entry, reason):
    """Transport-class failure: the entry stays pending and a later
    pass retries (FBB-1/FBB-8). Never a verdict about the bytes.
    Bounded (audit F9): at STAGING_DEFER_ESCALATION_ATTEMPTS the
    entry leaves the pending set as deferred_escalated, with the
    named event ledgered — a permanently failing transport gets a
    human, not an infinite one-line-per-sweep ledger drip."""
    entry["attempts"] = int(entry.get("attempts") or 0) + 1
    entry["detail"] = "deferred:" + reason
    entry["updated_at"] = now_iso()
    ledger("staging_deferred", job_id=job["id"], key=job["key"],
           run_id=job.get("run_id"), filename=entry["name"],
           reason=reason, attempts=entry["attempts"])
    if entry["attempts"] >= STAGING_DEFER_ESCALATION_ATTEMPTS:
        entry["status"] = "deferred_escalated"
        entry["detail"] = "deferred_escalated:" + reason
        entry["updated_at"] = now_iso()
        ledger("staging_deferred_escalated", job_id=job["id"],
               key=job["key"], run_id=job.get("run_id"),
               filename=entry["name"], reason=reason,
               attempts=entry["attempts"])


def _staging_save_or_stop(job):
    """Ledger-before-delete discipline (FDB-2): a remote delete or
    quarantine move is issued only after the verdict state is
    durably on record. A failed save stops the remote mutation;
    the next pass re-derives from the ledger and the store."""
    try:
        save_job(job)
        return True
    except (IOError, OSError) as exc:
        hlog("STAGING save failed pre-delete job=%s error=%s"
             % (job["id"], exc))
        return False


def _staging_quarantine(job, entry, paths, with_meta):
    """Move the staged pair into per-host quarantine (the evidence
    is kept, never deleted). Best-effort meta move; the data move
    is the verdict-bearing one."""
    cmds = ["-mkdir " + paths["quarantine_parent"],
            "-mkdir " + paths["quarantine_dir"],
            "rename %s/%s %s/%s" % (paths["dir"], entry["name"],
                                    paths["quarantine_dir"],
                                    entry["name"])]
    if with_meta:
        cmds.append("-rename %s/%s.meta.json %s/%s.meta.json"
                    % (paths["dir"], entry["name"],
                       paths["quarantine_dir"], entry["name"]))
    cmds.append("-rm %s/.claim-%s" % (paths["dir"], entry["name"]))
    rc, _out, _err = _sftp_run(cmds, timeout=120)
    if rc != 0:
        ledger("staging_quarantine_failed", job_id=job["id"],
               key=job["key"], run_id=job.get("run_id"),
               filename=entry["name"], rc=rc)


def _staging_conditional_delete(job, entry, paths, meta_bytes):
    """Harvest-then-delete, conditional (FBB-7): the meta is
    re-pulled and must be byte-identical to the meta the harvest
    verified against; only the two exact verified paths are
    removed, plus the claim, plus an rmdir of the job dir when it
    has become empty. No recursive delete exists in this path."""
    tmpd = tempfile.mkdtemp(prefix="gk-staging-recheck-")
    try:
        recheck = os.path.join(tmpd, "meta.json")
        rc = _sftp_get(paths["dir"] + "/" + entry["name"]
                       + ".meta.json", recheck, timeout=90)
        if rc != 0:
            ledger("staging_delete_skipped", job_id=job["id"],
                   key=job["key"], run_id=job.get("run_id"),
                   filename=entry["name"],
                   reason="meta_recheck_failed")
            _sftp_run(["-rm %s/.claim-%s"
                       % (paths["dir"], entry["name"])], timeout=60)
            return
        with open(recheck, "rb") as f:
            now_meta = f.read()
        if now_meta != meta_bytes:
            ledger("staging_delete_skipped", job_id=job["id"],
                   key=job["key"], run_id=job.get("run_id"),
                   filename=entry["name"], reason="meta_changed")
            _sftp_run(["-rm %s/.claim-%s"
                       % (paths["dir"], entry["name"])], timeout=60)
            return
    finally:
        try:
            os.unlink(os.path.join(tmpd, "meta.json"))
        except OSError:
            pass
        try:
            os.rmdir(tmpd)
        except OSError:
            pass
    _sftp_run(["-rm %s/%s" % (paths["dir"], entry["name"]),
               "-rm %s/%s.meta.json" % (paths["dir"], entry["name"]),
               "-rm %s/.claim-%s" % (paths["dir"], entry["name"]),
               "-rmdir %s" % paths["dir"]], timeout=90)
    state, _entries = _sftp_list(paths["dir"])
    if state == "ok":
        ledger("staging_delete_unverified", job_id=job["id"],
               key=job["key"], run_id=job.get("run_id"),
               filename=entry["name"])
    else:
        ledger("staging_deleted", job_id=job["id"], key=job["key"],
               run_id=job.get("run_id"), filename=entry["name"])


def _staging_absence(job, entry, paths):
    """The staged file is not where the marker says. Absence is
    not expiry (FDB-4): resolve from the ledger (FDB-2 recovery),
    the sweeper's tombstones, and quarantine, in that order; only
    a tombstone earns staging_expired."""
    if _staging_ledger_has("staging_harvested", job["id"],
                            entry["name"]):
        entry["status"] = "harvested"
        entry["detail"] = "recovered_from_ledger"
        entry["updated_at"] = now_iso()
        return
    state, tombs = _sftp_list(paths["tombstones"])
    if state == "error":
        _staging_defer(job, entry, "tombstone_list_failed")
        return
    if "%s--%s.tomb" % (job["id"], entry["name"]) in tombs:
        entry["status"] = "expired"
        entry["detail"] = "sweeper_tombstone"
        entry["updated_at"] = now_iso()
        ledger("staging_expired", job_id=job["id"], key=job["key"],
               run_id=job.get("run_id"), filename=entry["name"],
               host=entry.get("host"), bytes=entry["bytes"],
               sha256=entry["sha256"])
        return
    qstate, qentries = _sftp_list(paths["quarantine_dir"])
    if qstate == "error":
        _staging_defer(job, entry, "quarantine_list_failed")
        return
    if qstate == "ok" and entry["name"] in qentries:
        entry["status"] = "hash_mismatch"
        entry["detail"] = "found_in_quarantine"
        entry["updated_at"] = now_iso()
        if not _staging_ledger_has("staging_hash_mismatch",
                                   job["id"], entry["name"]):
            ledger("staging_hash_mismatch", job_id=job["id"],
                   key=job["key"], run_id=job.get("run_id"),
                   filename=entry["name"],
                   recorded_sha256=entry["sha256"],
                   pulled_sha256=None, meta_sha256=None,
                   detail="found_in_quarantine")
        return
    entry["status"] = "missing"
    entry["detail"] = "absent_no_tombstone"
    entry["updated_at"] = now_iso()
    ledger("staging_missing", job_id=job["id"], key=job["key"],
           run_id=job.get("run_id"), filename=entry["name"],
           host=entry.get("host"), bytes=entry["bytes"],
           checks="ledger,tombstones,quarantine")


def _staging_read_meta(job, entry, paths, listing):
    """Pull and parse the meta file (size-capped, FDB-8).
    Returns (meta_dict, meta_raw_bytes) or (None, reason) where
    reason is a defer or terminal classification string."""
    name = entry["name"]
    ment = listing.get(name + ".meta.json")
    if ment is None:
        return None, "terminal:meta_absent"
    if ment[0] != "file":
        return None, "terminal:meta_not_regular"
    if ment[1] > STAGING_META_MAX_BYTES:
        return None, "terminal:meta_oversize"
    tmpd = tempfile.mkdtemp(prefix="gk-staging-meta-")
    try:
        local = os.path.join(tmpd, "meta.json")
        rc = _sftp_get(paths["dir"] + "/" + name + ".meta.json",
                       local, timeout=90)
        if rc != 0:
            return None, "defer:meta_pull_failed"
        with open(local, "rb") as f:
            raw = f.read()
    finally:
        try:
            os.unlink(os.path.join(tmpd, "meta.json"))
        except OSError:
            pass
        try:
            os.rmdir(tmpd)
        except OSError:
            pass
    try:
        meta = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None, "terminal:meta_unparseable"
    if not isinstance(meta, dict):
        return None, "terminal:meta_unparseable"
    return (meta, raw), None


def _staging_mismatch(job, entry, paths, meta, detail,
                      pulled_sha256=None):
    """The records-mismatch path (F9/FBB-2): both hashes ledgered,
    no delivery, staged pair quarantined as evidence. The verdict
    is ledgered and saved BEFORE the quarantine move (FDB-2)."""
    entry["status"] = "hash_mismatch"
    entry["detail"] = detail
    entry["updated_at"] = now_iso()
    ledger("staging_hash_mismatch", job_id=job["id"], key=job["key"],
           run_id=job.get("run_id"), filename=entry["name"],
           host=entry.get("host"), bytes=entry["bytes"],
           recorded_sha256=entry["sha256"],
           pulled_sha256=pulled_sha256,
           meta_sha256=(meta or {}).get("sha256"),
           detail=detail)
    if _staging_save_or_stop(job):
        _staging_quarantine(job, entry, paths, with_meta=True)


def _staging_process_entry(job, entry):
    host = entry.get("host")
    name = entry["name"]
    if not host:
        entry["status"] = "refused"
        entry["detail"] = "no_host_for_lane"
        entry["updated_at"] = now_iso()
        ledger("staging_refused", job_id=job["id"], key=job["key"],
               run_id=job.get("run_id"), filename=name,
               reason="no_host_for_lane")
        return
    paths = _staging_remote(job, host)
    rdir = paths["dir"]

    # FDB-2 fast path: a prior pass delivered and ledgered this
    # pair but its record save failed in a wave. The delete was
    # never issued, so the staged copy still stands: re-verify the
    # landed bytes locally and finish the conditional delete.
    final_path = os.path.join(STAGING_HARVEST_DIR, job["id"], name)
    if _staging_ledger_has("staging_harvested", job["id"], name) \
            and os.path.isfile(final_path):
        h = hashlib.sha256()
        with open(final_path, "rb") as f:
            for chunk in iter(lambda: f.read(1048576), b""):
                h.update(chunk)
        if h.hexdigest() == entry["sha256"]:
            state, listing = _sftp_list(rdir)
            if state == "ok" and name in listing:
                got = _staging_read_meta(job, entry, paths, listing)
                if got[0] is not None:
                    entry["status"] = "harvested"
                    entry["detail"] = "recovered_from_ledger"
                    entry["updated_at"] = now_iso()
                    if _staging_save_or_stop(job):
                        _staging_conditional_delete(
                            job, entry, paths, got[0][1])
                    return
            entry["status"] = "harvested"
            entry["detail"] = "recovered_from_ledger"
            entry["updated_at"] = now_iso()
            return

    state, listing = _sftp_list(rdir)
    if state == "error":
        _staging_defer(job, entry, "job_dir_list_failed")
        return
    if state == "absent" or name not in listing:
        _staging_absence(job, entry, paths)
        return
    kind, size = listing[name]
    if kind != "file":
        entry["status"] = "refused"
        entry["detail"] = "not_a_regular_file:" + kind
        entry["updated_at"] = now_iso()
        ledger("staging_refused", job_id=job["id"], key=job["key"],
               run_id=job.get("run_id"), filename=name,
               reason="not_a_regular_file", remote_kind=kind)
        return

    got, why = _staging_read_meta(job, entry, paths, listing)
    if got is None:
        if why.startswith("defer:"):
            _staging_defer(job, entry, why[6:])
            return
        reason = why[9:]
        if reason == "meta_absent":
            entry["status"] = "missing"
            entry["detail"] = "incomplete_push_meta_absent"
            entry["updated_at"] = now_iso()
            ledger("staging_missing", job_id=job["id"],
                   key=job["key"], run_id=job.get("run_id"),
                   filename=name, host=host, bytes=entry["bytes"],
                   checks="meta_absent")
            return
        entry["status"] = "refused"
        entry["detail"] = reason
        entry["updated_at"] = now_iso()
        ledger("staging_refused", job_id=job["id"], key=job["key"],
               run_id=job.get("run_id"), filename=name,
               reason=reason)
        return
    meta, meta_raw = got

    # Clock-skew cross-check (F3): the meta's own pushed_at against
    # the job's run window. Advisory only; TTL is the sweeper's
    # registry clock on mini-server and never reads this.
    pushed = meta.get("pushed_at_epoch")
    if isinstance(pushed, (int, float)) \
            and not entry.get("skew_ledgered"):
        start = parse_iso(job.get("run_created_at") or "")
        end = parse_iso(job.get("log_fetched_at") or "")
        skew = None
        if start is not None and pushed < start.timestamp() \
                - STAGING_SKEW_S:
            skew = "meta predates run window"
        elif end is not None and pushed > end.timestamp() \
                + STAGING_SKEW_S:
            skew = "meta postdates run window"
        if skew:
            entry["skew_ledgered"] = True
            ledger("staging_clock_skew", job_id=job["id"],
                   key=job["key"], run_id=job.get("run_id"),
                   filename=name, pushed_at_epoch=pushed,
                   detail=skew)

    # Three-way agreement before any data pull (FDB-8), and the
    # marker governs over the meta on every field (F9/FBB-2). On a
    # records disagreement the meta is re-read once (D6 stability)
    # before the mismatch verdict.
    def _records_agree(meta, size):
        return (meta.get("job_id") == job["id"]
                and meta.get("filename") == name
                and meta.get("bytes") == entry["bytes"]
                and meta.get("sha256") == entry["sha256"]
                and size == entry["bytes"])

    if not _records_agree(meta, size):
        got2, _why2 = _staging_read_meta(job, entry, paths, listing)
        if got2 is not None:
            meta, meta_raw = got2
        if not _records_agree(meta, size):
            _staging_mismatch(job, entry, paths, meta,
                              "records_disagree")
            return

    # Free-space gate on this VM before the pull (D10/FDB-6).
    try:
        st = os.statvfs(BASE)
        free = st.f_bavail * st.f_frsize
    except OSError:
        free = 0
    if free < entry["bytes"] + STAGING_MIN_FREE_BYTES:
        _staging_defer(job, entry, "vm_disk_low")
        return

    # Claim the pair so the sweeper leaves it alone mid-pull (F4).
    incoming = os.path.join(STAGING_HARVEST_DIR,
                            ".incoming-" + job["id"])
    os.makedirs(incoming, exist_ok=True)
    claim_local = os.path.join(incoming, ".claim-" + name)
    with open(claim_local, "w", encoding="utf-8") as f:
        f.write("%s %s %s\n" % (job["id"], name, now_iso()))
    if _sftp_put(claim_local, rdir + "/.claim-" + name) != 0:
        _staging_defer(job, entry, "claim_failed")
        return

    scratch = os.path.join(incoming, name)
    timeout = min(3600, 180 + entry["bytes"] // 200000)
    rc = _sftp_get(rdir + "/" + name, scratch, timeout=timeout)
    if rc != 0:
        _sftp_run(["-rm %s/.claim-%s" % (rdir, name)], timeout=60)
        _staging_defer(job, entry, "data_pull_failed")
        return
    pulled_size = os.path.getsize(scratch)
    if pulled_size != entry["bytes"]:
        # FBB-8 step 2: a short or long pull is a pull failure,
        # never a mismatch verdict against the staged bytes.
        try:
            os.unlink(scratch)
        except OSError:
            pass
        _sftp_run(["-rm %s/.claim-%s" % (rdir, name)], timeout=60)
        _staging_defer(job, entry, "pull_size_mismatch")
        return
    h = hashlib.sha256()
    with open(scratch, "rb") as f:
        for chunk in iter(lambda: f.read(1048576), b""):
            h.update(chunk)
    pulled_sha = h.hexdigest()

    if pulled_sha != entry["sha256"]:
        # D6: re-read the meta before quarantining. If the staged
        # pair was replaced mid-harvest by a newer push under the
        # same key, the pulled bytes matching the CURRENT meta
        # means requeue against the newer state, not quarantine.
        got3, _why3 = _staging_read_meta(job, entry, paths, listing)
        if got3 is not None:
            meta3 = got3[0]
            if meta3.get("sha256") == pulled_sha \
                    and meta3.get("bytes") == pulled_size \
                    and meta3.get("sha256") != entry["sha256"]:
                try:
                    os.unlink(scratch)
                except OSError:
                    pass
                _sftp_run(["-rm %s/.claim-%s" % (rdir, name)],
                          timeout=60)
                entry["attempts"] = int(entry.get("attempts")
                                        or 0) + 1
                entry["detail"] = "duplicate_push_race_requeue"
                entry["updated_at"] = now_iso()
                ledger("staging_requeued", job_id=job["id"],
                       key=job["key"], run_id=job.get("run_id"),
                       filename=name, pulled_sha256=pulled_sha,
                       meta_sha256=meta3.get("sha256"))
                return
            meta = meta3
        try:
            os.unlink(scratch)
        except OSError:
            pass
        _staging_mismatch(job, entry, paths, meta,
                          "pulled_hash_mismatch",
                          pulled_sha256=pulled_sha)
        return

    # Verified. Deliver locally, ledger, save, THEN delete (FDB-2).
    final_dir = os.path.join(STAGING_HARVEST_DIR, job["id"])
    os.makedirs(final_dir, exist_ok=True)
    os.replace(scratch, os.path.join(final_dir, name))
    entry["status"] = "harvested"
    entry["detail"] = None
    entry["harvested_at"] = now_iso()
    entry["updated_at"] = now_iso()
    entry["harvest_path"] = os.path.join(final_dir, name)
    ledger("staging_harvested", job_id=job["id"], key=job["key"],
           run_id=job.get("run_id"), filename=name, host=host,
           bytes=entry["bytes"], sha256=entry["sha256"])
    if _staging_save_or_stop(job):
        _staging_conditional_delete(job, entry, paths, meta_raw)


def _staging_run_attempt(job):
    rc, out, _err = run_cmd(
        ["gh", "api", "repos/%s/actions/runs/%s"
         % (REPO, job["run_id"]), "--jq", ".run_attempt"],
        timeout=60)
    if rc != 0:
        return None
    try:
        return int(out.strip())
    except (ValueError, AttributeError):
        return None


def staging_pass(jobs, only_job_id=None, limit=1):
    """Process completed jobs with pending staging entries, ONE
    job per pass inside the sweep (FBB-1/FDB-6); the staging-run
    verb raises the limit for operator-paced work. Returns the
    number of jobs processed. Every verdict is read from records
    and listings, never from a wrapper's completion state."""
    processed = 0
    for job in sorted(jobs, key=lambda j: j["id"]):
        if processed >= limit:
            break
        if only_job_id and job["id"] != only_job_id:
            continue
        if job.get("state") != "completed":
            continue
        pending = [e for e in job.get("staging") or []
                   if e.get("status") == "pending"]
        if not pending:
            continue
        # FDB-5: pin the run attempt; a change re-derives the
        # marker set from the new attempt's log before any pull.
        attempt = _staging_run_attempt(job)
        if attempt is not None:
            if job.get("run_attempt") is None:
                job["run_attempt"] = attempt
                save_job_safe(job, "staging_attempt_pin")
            elif job["run_attempt"] != attempt:
                ledger("staging_attempt_changed", job_id=job["id"],
                       key=job["key"], run_id=job.get("run_id"),
                       from_attempt=job["run_attempt"],
                       to_attempt=attempt)
                job["run_attempt"] = attempt
                job["log_fetched_at"] = None
                fetch_log_once(job)
                staging_init(job, force=True)
                save_job_safe(job, "staging_attempt_rederive")
                processed += 1
                continue
        for entry in pending:
            try:
                _staging_process_entry(job, entry)
            except Exception as exc:  # one bad entry never wedges
                hlog("STAGING entry error job=%s file=%s error=%s"
                     % (job["id"], entry.get("name"), exc))
                _staging_defer(job, entry,
                               "internal_error:" + type(exc).__name__)
            save_job_safe(job, "staging_pass")
        processed += 1
    return processed


def cmd_staging_run(args):
    """Operator-paced staging harvest: the same staging_pass the
    sweep runs (one job per pass there), driven by hand for the
    acceptance proof and for incident recovery. Takes the sweep
    lock (audit F6): a manual run racing a sweep could otherwise
    double-process an entry."""
    if not acquire_lock():
        print("STAGING_RUN skipped: another sweep holds the lock")
        return 0
    try:
        jobs = load_jobs()
        limit = 1000000 if args.all else 1
        n = staging_pass(jobs, only_job_id=args.job, limit=limit)
        print("STAGING_RUN processed=%d" % n)
        return 0
    finally:
        release_lock()


def exec_thresholds(job):
    exp = job.get("expected_min")
    lane = job["lane"]
    if lane in EXEC_WM_FIXED:
        return EXEC_WM_FIXED[lane]
    f1, f2 = EXEC_WM_FLOOR[lane]
    if exp:
        return (max(exp * 1.5, f1), max(exp * 2.0, f2))
    return (f1, f2)


def eval_watermarks(job, run):
    """Record Part 4 watermark breaches. Never cancels, never escalates
    beyond the ledger + job flags. Queued W1 is record-only during the
    pre-lane transition; queued W2 escalates (flag + ledger)."""
    events = 0
    wm = job.setdefault("watermarks", {})
    status = run.get("status")
    if status == "queued" or status in ("waiting", "requested", "pending"):
        start = parse_iso(job.get("run_created_at") or run.get("createdAt"))
        age = minutes_between(start, now_dt())
        if age is None:
            return 0
        w1, w2 = QUEUED_WM[job["lane"]]
        if age >= w1 and "queued_w1" not in wm:
            wm["queued_w1"] = now_iso()
            ledger_soft("watermark_breach", job_id=job["id"], key=job["key"],
                   run_id=job["run_id"], lane=job["lane"], level="W1",
                   state="queued", age_min=round(age, 1), threshold_min=w1,
                   classification="starvation")
            events += 1
        if age >= w2 and "queued_w2" not in wm:
            wm["queued_w2"] = now_iso()
            if "watermark_queued_w2" not in job["flags"]:
                job["flags"].append("watermark_queued_w2")
            ledger_soft("watermark_escalation", job_id=job["id"], key=job["key"],
                   run_id=job["run_id"], lane=job["lane"], level="W2",
                   state="queued", age_min=round(age, 1), threshold_min=w2,
                   classification="starvation")
            events += 1
    elif status == "in_progress":
        start = parse_iso(job.get("first_seen_in_progress_at"))
        age = minutes_between(start, now_dt())
        if age is None:
            return 0
        w1, w2 = exec_thresholds(job)
        if age >= w1 and "exec_w1" not in wm:
            wm["exec_w1"] = now_iso()
            step = current_step(job["run_id"])
            job["last_step_at_w1"] = step
            ledger_soft("watermark_breach", job_id=job["id"], key=job["key"],
                   run_id=job["run_id"], lane=job["lane"], level="W1",
                   state="executing", age_min=round(age, 1),
                   threshold_min=w1, current_step=step)
            events += 1
        if age >= w2 and "exec_w2" not in wm:
            wm["exec_w2"] = now_iso()
            if "watermark_exec_w2" not in job["flags"]:
                job["flags"].append("watermark_exec_w2")
            step = current_step(job["run_id"])
            prev = job.get("last_step_at_w1")
            progression = ("step_advanced" if step != prev
                           else "step_frozen_or_unknown")
            job["last_step_at_w2"] = step
            ledger_soft("watermark_escalation", job_id=job["id"], key=job["key"],
                   run_id=job["run_id"], lane=job["lane"], level="W2",
                   state="executing", age_min=round(age, 1),
                   threshold_min=w2, current_step=step,
                   step_progression=progression)
            events += 1
    return events


def watch_pass(jobs, runs_by_id):
    changes = 0
    breaches = 0
    for job in jobs:
        if job["state"] not in ("dispatched", "watching"):
            continue
        if not job.get("run_id"):
            continue
        run = runs_by_id.get(str(job["run_id"]))
        if run is None:
            # Audit F5: the batched list is a 50-run window; a long
            # job falls out of it by construction and would ghost
            # here forever. Resolve a missing watched id with ONE
            # bounded per-id lookup (the missing watched set is
            # small); only a run the lookup also cannot find earns
            # the not-in-list note.
            run = fetch_run_by_id(job["run_id"])
            if run is not None:
                runs_by_id[str(job["run_id"])] = run
        if run is None:
            if not job.get("not_in_list_noted"):
                job["not_in_list_noted"] = True
                save_job_safe(job, "run_not_in_list")
                ledger_soft("run_not_in_list", job_id=job["id"], key=job["key"],
                       run_id=job["run_id"])
            continue
        job["not_in_list_noted"] = False
        if not job.get("run_created_at"):
            job["run_created_at"] = run.get("createdAt")
        if run.get("updatedAt"):
            # Already in the batched list / per-id read: recording
            # it costs no API call, and without it a late harvest
            # is indistinguishable from a long run (spec 051).
            job["run_updated_at"] = run.get("updatedAt")
        old_status = job.get("run_status")
        new_status = run.get("status")
        if new_status == "in_progress" and not job.get(
                "first_seen_in_progress_at"):
            job["first_seen_in_progress_at"] = now_iso()
        if new_status != old_status:
            job["run_status"] = new_status
            job["run_conclusion"] = run.get("conclusion")
            changes += 1
            ledger_soft("state_change", job_id=job["id"], key=job["key"],
                   run_id=job["run_id"], from_status=old_status,
                   to_status=new_status,
                   conclusion=run.get("conclusion"))
        if new_status == "completed":
            job["run_conclusion"] = run.get("conclusion")
            _timings = _job_timings(job)
            if not job.get("log_fetched_at"):
                if _timings is not None:
                    _timings["log_fetch_started_at"] = now_ms_iso()
                fetch_log_once(job)
                if _timings is not None:
                    _timings["log_fetch_returned_at"] = now_ms_iso()
            if checkpoint_marker_seen(job):
                # the job stopped itself at a
                # cooperative checkpoint. A distinct terminal
                # state — not a completion, not a failure —
                # whatever the run's conclusion says; the
                # conclusion is kept on the record verbatim.
                job["state"] = "held_at_checkpoint"
                job["held_at_checkpoint_at"] = now_iso()
                if _timings is not None:
                    _timings["queue_closed_at"] = now_ms_iso()
                save_job_safe(job, "held_at_checkpoint")
                ledger_soft("held_at_checkpoint", job_id=job["id"],
                       key=job["key"], run_id=job["run_id"],
                       run_conclusion=job["run_conclusion"])
            else:
                job["state"] = "completed"
                job["completed_at"] = (job.get("completed_at")
                                        or now_iso())
                # a completed probe job's
                # harvested log becomes the host's capability
                # snapshot (its flags persist with this save).
                _maybe_ingest_probe(job)
                # Staging store (FBB-1): completing a job only
                # INITIALIZES its pending-staging entries from the
                # harvested markers; the sweep's staging pass (and
                # the staging-run verb) do the pulling.
                staging_init(job)
                _gap = minutes_between(
                    parse_iso(job.get("run_updated_at")),
                    parse_iso(job.get("completed_at")))
                if _gap is not None:
                    # Queue harvest gap: the run's last GitHub
                    # update to this queue completion. A scheduler
                    # that does not invoke the sweep shows up here,
                    # never as payload runtime.
                    job["harvest_gap_s"] = round(_gap * 60)
                    ledger_soft("harvest_gap", job_id=job["id"],
                                key=job["key"], run_id=job["run_id"],
                                run_updated_at=job.get("run_updated_at"),
                                completed_at=job.get("completed_at"),
                                harvest_gap_s=job["harvest_gap_s"])
                if _timings is not None:
                    # Inside the closure mutation, immediately
                    # before the save (job-timings/1).
                    _timings["queue_closed_at"] = now_ms_iso()
                save_job_safe(job, "completed")
        else:
            breaches += eval_watermarks(job, run)
            save_job_safe(job, "watch_update")
    return changes, breaches


# --- sweep: main ------------------------------------------------------------

def _write_lock_owner():
    """Best-effort owner attribution beside the lock dir. The lock
    dir's mtime is stamped in, so a reader can tell this holder's
    record from a crashed holder's leavings or a foreign holder
    (an external dispatcher takes the same lock and writes no
    owner file). Attribution never gates the lock itself."""
    try:
        rec = {"pid": os.getpid(),
               "verb": sys.argv[1] if len(sys.argv) > 1 else None,
               "started_at": now_iso(),
               "lock_mtime_ns": os.stat(LOCK_DIR).st_mtime_ns}
        _write_text_file(LOCK_OWNER_FILE, json.dumps(rec, sort_keys=True))
    except (OSError, IOError):
        pass


def lock_owner():
    """The current holder's owner record, or None when absent,
    unreadable, or stamped for a different lock dir instance."""
    try:
        with open(LOCK_OWNER_FILE, encoding="utf-8") as f:
            rec = json.load(f)
        if rec.get("lock_mtime_ns") != os.stat(LOCK_DIR).st_mtime_ns:
            return None
        return rec
    except (OSError, ValueError, AttributeError):
        return None


def acquire_lock():
    global _SWEEP_LOCK_HELD
    try:
        os.mkdir(LOCK_DIR)
        _SWEEP_LOCK_HELD = True
        _write_lock_owner()
        return True
    except FileExistsError:
        age = minutes_between(
            datetime.fromtimestamp(os.path.getmtime(LOCK_DIR),
                                   tz=timezone.utc), now_dt())
        if age is not None and age > LOCK_STALE_MIN:
            try:
                os.rmdir(LOCK_DIR)
                os.mkdir(LOCK_DIR)
                _SWEEP_LOCK_HELD = True
                _write_lock_owner()
                return True
            except OSError:
                return False
        return False



def release_lock():
    """Release the sweep lock this process holds, resetting the
    in-process held flag. Every release path goes through here
    (sweep, staging-run, the dispatch guard), so a long-lived
    importer that acquired and released can never still believe
    it holds the lock. A no-op when this process does not hold
    it: never remove another process's lock."""
    global _SWEEP_LOCK_HELD
    if not _SWEEP_LOCK_HELD:
        return
    _SWEEP_LOCK_HELD = False
    owner = lock_owner()
    if owner is not None and owner.get("pid") == os.getpid():
        try:
            os.unlink(LOCK_OWNER_FILE)
        except OSError:
            pass
    try:
        os.rmdir(LOCK_DIR)
    except OSError:
        pass

def maybe_settle_drain(jobs=None):
    """The drain settle: when a draining
    pause/focus record has nothing left executing outside its
    admitted set, the drain completes — the record stays (the
    pause itself stands) with `drain` cleared and the settle
    stamped and ledgered. Maintenance jobs never block a
    settle: they flow under every mode and are not what a
    drain waits for. Admitted jobs still executing DO block
    it under focus (the pipeline drains toward the focus set);
    under a plain pause nothing program-side is admitted, so
    any executing program job blocks."""
    prec = pause_record()
    if prec is None or not prec.get("drain"):
        return False
    if jobs is None:
        jobs = load_jobs()
    for j in jobs:
        if j.get("maintenance"):
            continue
        if j["state"] not in RUN_HOLDING_STATES:
            continue
        if j.get("run_status") == "completed":
            continue
        if focus_match(j, prec) is not None:
            continue
        return False
    rec = pause_state()
    rec["drain"] = False
    rec["drain_settled_at"] = now_iso()
    _write_text_file(PAUSE_FILE,
                     json.dumps(rec, indent=2, sort_keys=True))
    ledger("drain_settled", mode=prec["mode"])
    hlog("DRAIN SETTLED at %s — the pause stands, fully "
         "quiescent." % rec["drain_settled_at"])
    return True


def cmd_sweep(_args):
    if not acquire_lock():
        owner = lock_owner()
        print("SWEEP skipped: another sweep holds the lock (%s)"
              % ("pid=%s verb=%s since=%s"
                 % (owner.get("pid"), owner.get("verb"),
                    owner.get("started_at")) if owner
                 else "owner unknown: foreign holder or no owner "
                      "record"))
        return 0
    try:
        stopped = stop_state()
        if stopped is not None:
            print("SWEEP %s STOPPED since %s (%s) — nothing spent, "
                  "nothing watched, nothing dispatched"
                  % (now_iso(), stopped.get("ts"),
                     stopped.get("reason") or "no reason recorded"))
            return 0
        remaining, err = rate_limit_remaining()
        if err:
            ledger("api_error", where="rate_limit", error=err)
            print("SWEEP budget=unknown (rate_limit error) dispatched=0 "
                  "changes=0 breaches=0")
            return 0
        if remaining < CRITICAL_REMAINING:
            ledger("budget_critical", remaining=remaining)
            print("SWEEP budget_remaining=%d CRITICAL: no dispatch, no "
                  "watch calls" % remaining)
            hlog("SWEEP budget_remaining=%d CRITICAL: no dispatch, no "
                 "watch calls" % remaining)
            return 0
        standdown = remaining < STANDDOWN_REMAINING
        if standdown:
            ledger("budget_standdown", remaining=remaining)
        runs, lerr = list_runs(50)
        runs_by_id = {}
        if lerr:
            ledger("api_error", where="run_list", error=lerr)
        else:
            runs_by_id = {str(r["databaseId"]): r for r in runs}
        jobs = load_jobs()
        # Host liveness + going-down ingest:
        # one backchannel contents read, before dispatch so a
        # just-ingested hold blocks this same pass. A liveness
        # failure is ledgered inside and never breaks the sweep.
        sweep_liveness(jobs)
        # Tray drift judgement: one release-manifest
        # read on this same sweep cadence, judged against the
        # recorded tray beats; fail-soft inside, never breaks
        # the sweep.
        sweep_tray_drift()
        dispatched = 0
        if not standdown and not lerr:
            # Audit E1: the queue is loaded ONCE per sweep (above)
            # and threaded through every pass. dispatch_one mutates
            # and saves the very job objects in this list, so the
            # watch pass sees the post-dispatch records without a
            # reload; the staging pass and the summary counts read
            # the same list. (Pre-fix, one sweep parsed the whole
            # queue five times.)
            dispatched = dispatch_pass(jobs, runs_by_id)
        changes = breaches = 0
        if not lerr:
            changes, breaches = watch_pass(jobs, runs_by_id)
            maybe_settle_drain(jobs)
            # Controlled power (spec 042): fire
            # due scheduled actions and settle open ones
            # (boot-back verification, CONFIRMED-DOWN,
            # cancel verdicts) from observed host state.
            # Contained like the staging pass: a power
            # failure never breaks the fleet's only watcher.
            try:
                _settled = power_pass(jobs)
                if _settled:
                    hlog("POWER pass: settled %d action(s)"
                         % _settled)
            except Exception as _exc:
                ledger("power_pass_error", error=str(_exc)[:200])
                hlog("POWER pass error: %s" % _exc)
            # Recovery ladder (spec 042): one
            # stage per open downtime record per sweep,
            # plus the slow re-probe for flipped records.
            # Contained the same way.
            try:
                _touched = ladder_pass(jobs)
                if _touched:
                    hlog("LADDER pass: touched %d record(s)"
                         % _touched)
            except Exception as _exc:
                ledger("ladder_pass_error",
                       error=str(_exc)[:200])
                hlog("LADDER pass error: %s" % _exc)
            # Staging store (FBB-1): one pending-staging job per
            # sweep pass. A staging failure must never break the
            # fleet's only watcher, so the pass is fully contained.
            try:
                _staged = staging_pass(jobs)
                if _staged:
                    hlog("STAGING pass: processed %d job(s)"
                         % _staged)
            except Exception as _exc:
                ledger("staging_pass_error",
                       error=str(_exc)[:200])
                hlog("STAGING pass error: %s" % _exc)
        active = len([j for j in jobs
                      if j["state"] in RUN_HOLDING_STATES
                      and j.get("run_status") != "completed"])
        waiting = len([j for j in jobs if j["state"] == "submitted"])
        prec_now = pause_record()
        mode_tok = ""
        if prec_now is not None:
            mode_tok = (" FOCUSED" if prec_now["mode"] == "focused"
                        else " PAUSED")
            if prec_now.get("drain"):
                mode_tok += " DRAINING"
        summary = ("SWEEP %s budget_remaining=%d%s%s dispatched=%d "
                   "changes=%d breaches=%d active=%d waiting=%d"
                   % (now_iso(), remaining,
                      " STANDDOWN" if standdown else "",
                      mode_tok,
                      dispatched, changes, breaches, active, waiting))
        print(summary)
        hlog(summary)
        return 0
    finally:
        release_lock()


# --- status ------------------------------------------------------------------

def job_issues(j):
    """One job's current issue list, derived from its saved state only."""
    out = []
    for fl in j.get("flags", []):
        if fl.startswith("watermark"):
            out.append(fl.replace("_", " "))
    _hold, _hold_err = _dispatch_hold(j)
    if _hold_err:
        out.append("malformed dispatch hold (%s); dispatches for nobody"
                   % _hold_err)
    elif _hold and j["state"] == "submitted":
        out.append("sole-lifter dispatch hold: only %s may lift it"
                   % _hold["sole_lifter"])
    if j.get("log_pending"):
        out.append("log harvest failed/pending (verdict not yet readable)")
    if j["state"] == "dispatching":
        out.append("dispatch in progress (stale-dispatching is flagged "
                   "for a human, never auto-redispatched)")
    if j["state"] == "completed" and j.get("run_conclusion") not in (
            None, "success") and not j.get("markers"):
        out.append("completed with conclusion=%s and no markers"
                   % j.get("run_conclusion"))
    if j["state"] == "completed" and j.get("run_conclusion") == "success" \
            and j.get("verdict_source") != "markers":
        out.append("completed successfully but no marker verdict harvested")
    return out


def repo_health():
    """Project-repo health for `status --repo`: latest CI runs on main,
    open Dependabot alerts, and open Dependabot pull requests. Three API
    calls, made only when the flag is passed (never in the default
    local-only status). Failures degrade to an 'unavailable' line."""
    print("\nrepo health (%s):" % PROJECT_REPO)
    rc, out, _ = run_cmd(["gh", "run", "list", "-R", PROJECT_REPO, "-L", "3",
                          "--json", "workflowName,status,conclusion,"
                          "createdAt"], timeout=60)
    if rc == 0 and out:
        try:
            for r in json.loads(out):
                print("  CI %-10s %-12s %s (%s)"
                      % (r.get("workflowName"), r.get("status"),
                         r.get("conclusion") or "-", r.get("createdAt")))
        except ValueError:
            print("  CI unavailable (unparsable response)")
    else:
        print("  CI unavailable")
    rc, out, _ = run_cmd(["gh", "api", "repos/%s/dependabot/alerts"
                          "?state=open&per_page=30" % PROJECT_REPO],
                         timeout=60)
    if rc == 0 and out is not None:
        try:
            alerts = json.loads(out or "[]")
            if alerts:
                for a in alerts:
                    adv = a.get("security_advisory") or {}
                    print("  DEPENDABOT ALERT #%s %s (%s)"
                          % (a.get("number"), adv.get("summary", "?"),
                             adv.get("severity", "?")))
            else:
                print("  dependabot alerts: none open")
        except ValueError:
            print("  dependabot alerts: unavailable (unparsable response)")
    else:
        print("  dependabot alerts: unavailable")
    rc, out, _ = run_cmd(["gh", "pr", "list", "-R", PROJECT_REPO,
                          "--author", "app/dependabot", "--json",
                          "number,title"], timeout=60)
    if rc == 0 and out:
        try:
            prs = json.loads(out)
            for pr in prs:
                print("  DEPENDABOT PR #%s %s" % (pr.get("number"),
                                                  pr.get("title")))
            if not prs:
                print("  dependabot PRs: none open")
        except ValueError:
            print("  dependabot PRs: unavailable (unparsable response)")
    else:
        print("  dependabot PRs: unavailable")


def fetch_backchannel_heartbeat():
    """(heartbeat dict, error) — ONE contents-API read of the
    backchannel heartbeat, parsed exactly as backchannel_status_line
    always parsed it (ts / host / stopped / self_test ride the
    payload). Shared by the status line and the sweep's liveness
    pass so there is one heartbeat format, read
    one way."""
    data, err = gh_json(["api", "repos/%s/contents/%s"
                         % (BC_REPO, BC_HEARTBEAT_PATH)])
    if err or not data:
        return None, err or "empty response"
    try:
        hb = json.loads(base64.b64decode(data["content"]).decode("utf-8"))
        datetime.strptime(hb["ts"], "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc)
    except Exception as e:
        return None, "unreadable heartbeat (%s)" % e
    return hb, None


def backchannel_status_line():
    """One status line for the failsafe backchannel:
    heartbeat age from the channel repo, with a stale alarm past
    BC_STALE_S. Fail-soft: any read error reports 'unknown', never
    breaks status. Costs one contents-API call per status run."""
    hb, err = fetch_backchannel_heartbeat()
    if hb is None:
        return "backchannel: heartbeat unknown (%s)" % err
    ts = datetime.strptime(hb["ts"], "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc)
    age = int((datetime.now(timezone.utc) - ts).total_seconds())
    st = hb.get("self_test") or {}
    st_txt = "ok" if st.get("ok") else ("FAILED" if st else "absent")
    line = ("backchannel: heartbeat %ds old host=%s stopped=%s self_test=%s"
            % (age, hb.get("host"), hb.get("stopped"), st_txt))
    if age > BC_STALE_S:
        line = ("!! BACKCHANNEL STALE: heartbeat %ds old (limit %ds) — %s"
                % (age, BC_STALE_S, line))
    return line


# --- Host liveness + going-down records ------
#
# The gatekeeper keeps its own per-host liveness record in
# hosts.json beside the queue (verified writes, like every other
# gatekeeper state file):
#
#   { "<host>": {
#       "last_seen":         ISO ts of the last sweep that read a
#                            heartbeat for this host,
#       "last_heartbeat_ts": the heartbeat's own ts at that read,
#       "down":              last computed age verdict (bool),
#       "hold":              dispatch hold in effect (bool),
#       "hold_since":        going-down ts that set the hold,
#       "going_down":        the last ingested going-down record
#                            (with an added "ingested_at"), or null
#   } }
#
# A host is DOWN when its heartbeat age exceeds
# liveness.down_after_s (config), or while a dispatch hold stands.
# DOWN is a record/display state; dispatch is held only by the
# hold, which only a going-down ingest sets — a merely
# stale heartbeat never blocks dispatch in this phase.

GOING_DOWN_TRIGGERS = ("shutdown", "logoff", "update", "unknown",
                       "remote-reboot", "remote-poweroff")


def load_hosts_state():
    try:
        with open(HOSTS_FILE, encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else {}
    except (OSError, ValueError):
        return {}


def save_hosts_state(state):
    _write_text_file(HOSTS_FILE,
                     json.dumps(state, indent=2, sort_keys=True))


def _host_record(state, host):
    return state.setdefault(host, {
        "last_seen": None, "last_heartbeat_ts": None, "down": False,
        "hold": False, "hold_since": None, "going_down": None,
        "drain_hold": False, "drain_since": None,
        "guard": None, "guard_stale": False,
        "tray": None, "tray_stale": False, "tray_drift": None})


def heartbeat_hosts():
    """Config hosts whose liveness the backchannel heartbeat proves.
    The channel agent runs inside a WSL2 distro, so its heartbeat
    proves that distro's host and every host it rides `via`, in
    chain order. (The heartbeat's own `host` field is the machine
    hostname, not a config name, so attribution is by config
    shape, not by that field.)"""
    out = []
    for name, htype in HOST_TYPE.items():
        if htype != "wsl2":
            continue
        chain = [name]
        via = HOST_VIA.get(name)
        while via and via not in chain:
            chain.append(via)
            via = HOST_VIA.get(via)
        for h in chain:
            if h not in out:
                out.append(h)
    return out


def sweep_liveness(jobs):
    """The sweep's liveness pass (+ detection): one
    backchannel contents read — the same read class the sweep
    already spends, one extra call per sweep — refreshing the
    per-host last-seen record from the heartbeat, then ingesting
    a going-down record if the heartbeat carries one (a
    `going_down` field the host adds to its heartbeat payload).
    Fail-soft: a read failure is ledgered and the pass returns;
    liveness never breaks a sweep."""
    state = load_hosts_state()
    hb, err = fetch_backchannel_heartbeat()
    if hb is None:
        ledger("api_error", where="backchannel_heartbeat", error=err)
        return state
    ts = parse_iso(hb["ts"])
    age = (now_dt() - ts).total_seconds() if ts else None
    was_down = {}
    for host in heartbeat_hosts():
        rec = _host_record(state, host)
        was_down[host] = bool(rec.get("down"))
        rec["last_seen"] = now_iso()
        rec["last_heartbeat_ts"] = hb["ts"]
        rec["down"] = bool(age is not None
                           and age > LIVENESS_DOWN_AFTER_S)
    try:
        save_hosts_state(state)
    except (IOError, OSError) as exc:
        hlog("HOSTS_SAVE_FAILED %s" % exc)
    gd = hb.get("going_down")
    if isinstance(gd, dict) and gd:
        ingest_going_down(gd, jobs=jobs)
    guard = hb.get("guard")
    if isinstance(guard, dict) and guard:
        _record_guard_beat(guard, hb.get("ts"))
    tray = hb.get("tray")
    if isinstance(tray, dict) and tray:
        _record_tray_beat(tray, hb.get("ts"))
    # Spec 042 downtime detection: a
    # liveness down-transition (with no DOWN-BY-ACTION
    # expected state) opens the host's downtime record; a
    # return closes an open one. Fully contained — a
    # downtime failure never breaks the liveness pass.
    for host in heartbeat_hosts():
        try:
            _downtime_detect(host, was_down.get(host, False), jobs)
        except Exception as exc:
            ledger_soft("downtime_detect_error", host=host,
                        error=str(exc)[:200])
    return state


def _record_guard_beat(guard, hb_ts):
    """Record the host guard's latest beat (Phase 3,
    ). The guard beats into a host file; the backchannel
    agent merges it into the heartbeat payload as `guard`
    ({host, ts, active, draining}) and this pass stores it on
    the host's liveness record. Staleness is judged against the
    heartbeat carrying the beat — both timestamps come from the
    host's own clock, so the comparison needs no trust in the
    gatekeeper's clock: a beat older than
    drain.guard_stale_after_s relative to its carrier is stale.
    Transitions ledger exactly once (guard_stale /
    guard_recovered), so a stopped guard is a standing,
    visible loss of protection — never a silent one."""
    host = guard.get("host")
    if not host:
        return
    state = load_hosts_state()
    rec = _host_record(state, host)
    rec["guard"] = {"ts": guard.get("ts"),
                    "active": guard.get("active"),
                    "draining": bool(guard.get("draining")),
                    "seen_at": now_iso()}
    gts = parse_iso(guard.get("ts"))
    hts = parse_iso(hb_ts)
    stale = bool(gts is not None and hts is not None
                 and (hts - gts).total_seconds() > DRAIN_GUARD_STALE_S)
    was = bool(rec.get("guard_stale"))
    rec["guard_stale"] = stale
    try:
        save_hosts_state(state)
    except (IOError, OSError) as exc:
        hlog("HOSTS_SAVE_FAILED %s" % exc)
        return
    if stale and not was:
        ledger("guard_stale", host=host, guard_ts=guard.get("ts"),
               heartbeat_ts=hb_ts)
        hlog("GUARD STALE host=%s guard_ts=%s heartbeat_ts=%s"
             % (host, guard.get("ts"), hb_ts))
    elif was and not stale:
        ledger("guard_recovered", host=host,
               guard_ts=guard.get("ts"))


def _record_tray_beat(tray, hb_ts):
    """Record the tray's latest beat. The tray
    beats into a host file; the backchannel agent merges it
    into the heartbeat payload as `tray` ({host, build, pid,
    session, started_at, ts, tick, lanes}) and this pass
    stores it on the host's liveness record. Staleness is
    judged against the heartbeat carrying the beat — both
    timestamps come from the host's own clock, so the
    comparison needs no trust in the gatekeeper's clock: a
    beat older than liveness.tray_stale_after_s relative to
    its carrier means the agent is alive and the tray is
    dead. (A dead agent freezes the carrier too, so this
    judge never fires for a down host — that state is the
    liveness rule's DOWN.) Transitions ledger exactly once
    (tray_stale / tray_recovered), so a dead tray is a
    standing, visible defect — never a discovery the owner
    makes at the taskbar."""
    host = tray.get("host")
    if not host:
        return
    state = load_hosts_state()
    rec = _host_record(state, host)
    rec["tray"] = {"ts": tray.get("ts"),
                   "build": tray.get("build"),
                   "pid": tray.get("pid"),
                   "started_at": tray.get("started_at"),
                   "tick": tray.get("tick"),
                   "lanes": tray.get("lanes"),
                   "seen_at": now_iso()}
    tts = parse_iso(tray.get("ts"))
    hts = parse_iso(hb_ts)
    stale = bool(tts is not None and hts is not None
                 and (hts - tts).total_seconds() > TRAY_STALE_AFTER_S)
    was = bool(rec.get("tray_stale"))
    rec["tray_stale"] = stale
    try:
        save_hosts_state(state)
    except (IOError, OSError) as exc:
        hlog("HOSTS_SAVE_FAILED %s" % exc)
        return
    if stale and not was:
        ledger("tray_stale", host=host, tray_ts=tray.get("ts"),
               heartbeat_ts=hb_ts, build=tray.get("build"))
        hlog("TRAY STALE host=%s tray_ts=%s heartbeat_ts=%s"
             % (host, tray.get("ts"), hb_ts))
    elif was and not stale:
        ledger("tray_recovered", host=host,
               tray_ts=tray.get("ts"))


# --- Tray version drift --------------------------------------
#
# A dead tray is visible; nothing made an OLD tray
# visible — the laptop sat two builds behind with a broken
# update click path, so it could neither catch up nor be
# caught. This pass judges every recorded tray beat against
# the current published tray release and stores the verdict
# on the host record:
#
#   tray_drift = {"state": "current" | "behind" | "unknown",
#                 "build": <the beat's running build>,
#                 "release": <the release version judged
#                             against, or None>,
#                 "judged_at": <ISO ts of this judgement>}
#
# `current` — the running build is the published release (or
# newer: a build ahead of the feed is not behind it);
# `behind` — the running build is older than the release;
# `unknown` — no judgement was possible: no usable beat build,
# or the release-manifest read failed. An unread manifest is
# NEVER read as "everyone is current" (the failure
# this guard exists to prevent).

def _version_tuple(text):
    """Parse a dotted version stamp ("0.4.4.0", optional
    leading "v") into a comparable tuple of ints, or None when
    any part is not a number. The tray's stamps and
    the manifest's version field both use this shape."""
    if not isinstance(text, str):
        return None
    t = text.strip()
    if t[:1] in ("v", "V"):
        t = t[1:]
    if not t:
        return None
    parts = []
    for part in t.split("."):
        if not part.isdigit():
            return None
        parts.append(int(part))
    return tuple(parts)


def _version_cmp(a, b):
    n = max(len(a), len(b))
    a = a + (0,) * (n - len(a))
    b = b + (0,) * (n - len(b))
    return (a > b) - (a < b)


def fetch_tray_release_version():
    """(version, error) — the current published tray release
    version, read from the release manifest the updater itself
    consumes ('s tray-update.json asset on the latest
    release of the project repo). Two API calls: the release
    record, then the manifest asset. Any failure returns
    (None, error); the caller judges drift unknown."""
    rel, err = gh_json(["api", "repos/%s/releases/latest"
                        % PROJECT_REPO])
    if err or not isinstance(rel, dict):
        return None, err or "empty release response"
    asset_id = None
    for asset in rel.get("assets") or []:
        if asset.get("name") == "tray-update.json":
            asset_id = asset.get("id")
            break
    if asset_id is None:
        return None, ("latest release carries no "
                      "tray-update.json asset")
    rc, out, rerr = run_cmd(
        ["gh", "api", "repos/%s/releases/assets/%s"
         % (PROJECT_REPO, asset_id),
         "-H", "Accept: application/octet-stream"], timeout=60)
    if rc != 0:
        return None, "manifest asset read failed rc=%d: %s" % (
            rc, (rerr or "").strip()[:300])
    try:
        version = json.loads(out)["version"]
    except (ValueError, KeyError, TypeError):
        return None, "tray-update.json unreadable or has no version"
    if _version_tuple(version) is None:
        return None, "manifest version %r is not a version" % (version,)
    return version, None


def load_tray_release_cache():
    try:
        with open(TRAY_RELEASE_FILE, encoding="utf-8") as f:
            cache = json.load(f)
        return cache if isinstance(cache, dict) else {}
    except (OSError, ValueError):
        return {}


def save_tray_release_cache(cache):
    _write_text_file(TRAY_RELEASE_FILE,
                     json.dumps(cache, indent=2, sort_keys=True))


def sweep_tray_drift():
    """The sweep's tray drift pass.

    The manifest read rides this sweep: at most one read per
    sweep, only when some host carries a tray beat, and the
    read's outcome is cached to tray-release.json — no
    per-status or per-minute poll is added, and `gk status`
    renders from the host record alone. The judge uses only
    this sweep's read: a failed or absent read judges every
    beaten host `unknown` for this sweep, never `current`
   ; a stale cache is never judged from.

    Transitions ledger exactly once, after the record save
    (the pattern): `tray_drift` carrying both
    versions when a host enters `behind`, `tray_current` when
    it enters `current`. Entering `unknown` is recorded on
    the host record but ledgers nothing — the spec names no
    event for it. Fail-soft like the liveness pass: a failure
    here is logged and never breaks the sweep."""
    try:
        state = load_hosts_state()
        beats = {h: r for h, r in state.items()
                 if isinstance(r, dict) and r.get("tray")}
        if not beats:
            return
        version, err = fetch_tray_release_version()
        try:
            save_tray_release_cache({"version": version,
                                     "fetched_at": now_iso(),
                                     "error": err})
        except (IOError, OSError) as exc:
            hlog("TRAY_RELEASE_SAVE_FAILED %s" % exc)
        if err:
            ledger("api_error", where="tray_release_manifest",
                   error=err)
        release_t = _version_tuple(version)
        pending = []
        for host, rec in beats.items():
            build = (rec.get("tray") or {}).get("build")
            build_t = _version_tuple(build)
            if release_t is None or build_t is None:
                new = "unknown"
            elif _version_cmp(build_t, release_t) < 0:
                new = "behind"
            else:
                new = "current"
            prev = (rec.get("tray_drift") or {}).get("state")
            rec["tray_drift"] = {"state": new, "build": build,
                                 "release": version,
                                 "judged_at": now_iso()}
            if new == "behind" and prev != "behind":
                pending.append(("tray_drift", host, build, version))
            elif new == "current" and prev != "current":
                pending.append(("tray_current", host, build, version))
        try:
            save_hosts_state(state)
        except (IOError, OSError) as exc:
            hlog("HOSTS_SAVE_FAILED %s" % exc)
            return
        for event, host, build, version in pending:
            ledger(event, host=host, build=build, release=version)
            hlog("TRAY %s host=%s build=%s release=%s"
                 % ("DRIFT" if event == "tray_drift" else "CURRENT",
                    host, build, version))
    except Exception as exc:  # fail-soft: never break the sweep
        hlog("TRAY_DRIFT_PASS_FAILED %s" % exc)


def ingest_going_down(record, jobs=None):
    """Ingest one going-down record (gatekeeper
    side). The host side writes the record at the START
    of a drain and pushes it through the backchannel; the sweep
    detects it as the heartbeat's `going_down` field and calls
    this. It is also directly callable (tests, operator use).

    Record format (JSON object):
      host:           config host name the record is about
      ts:             ISO-8601 UTC timestamp the host wrote the
                      record (the drain's start)
      trigger:        shutdown | logoff | update | unknown
      active_run_ids: [run ids active on the host at drain start]
      supervised:     [{ "id": ..., "checkpoint": <pointer|null> }]
                      supervised-work ids + checkpoint pointers
      uncheckpointed: [ids that did not checkpoint in the window]

    Effects, exactly once per (host, ts) — a re-sweep that sees
    the same record again is a no-op (dedupe is recorded in the
    liveness state file):
      - ledger `host_going_down` (host, ts, trigger, counts)
      - each affected job record gains interrupted_by=
        "host-shutdown" and interrupted_at=<record ts>, plus a
        ledger `interrupted` line — which is what the outbox
        turns into one push per affected notify registration
       . Affected = an active job on one of the host's
        lanes whose run id the record names; when the record
        names no runs, every active job on the host's lanes.
      - a per-host dispatch hold: dispatch_pass skips every lane
        of the host until the hold clears. Phase 5's recovery
        handshake clears it then; in Phase 1 the
        stand-in is the operator command `gk host-resume <host>`.
    The gatekeeper never cancels and never re-dispatches: an
    annotated run may still complete in GitHub while the host
    dies, and the watch pass adopts that truth as usual.
    Returns a summary dict, or None when the record was already
    ingested or is malformed (no host / no ts)."""
    host = record.get("host")
    ts = record.get("ts")
    if not host or not ts:
        return None
    state = load_hosts_state()
    rec = _host_record(state, host)
    prior = rec.get("going_down") or {}
    if prior.get("ts") == ts:
        return None  # already ingested: no duplicate effects
    if jobs is None:
        jobs = load_jobs()
    trigger = record.get("trigger")
    if trigger not in GOING_DOWN_TRIGGERS:
        trigger = "unknown"
    run_ids = {str(r) for r in record.get("active_run_ids") or []}
    affected = []
    for j in jobs:
        if LANE_HOST.get(j.get("lane")) != host:
            continue
        if run_ids:
            if str(j.get("run_id")) not in run_ids:
                continue
        elif j["state"] not in ACTIVE_STATES:
            continue
        affected.append(j)
    stored = {
        "host": host, "ts": ts, "trigger": trigger,
        "active_run_ids": sorted(run_ids),
        "supervised": record.get("supervised") or [],
        "uncheckpointed": record.get("uncheckpointed") or [],
        "ingested_at": now_iso(),
    }
    rec["going_down"] = stored
    rec["hold"] = True
    rec["hold_since"] = ts
    rec["down"] = True
    save_hosts_state(state)
    ledger("host_going_down", host=host, ts=ts, trigger=trigger,
           active_runs=len(run_ids), affected_jobs=len(affected),
           supervised=len(stored["supervised"]),
           uncheckpointed=len(stored["uncheckpointed"]))
    for j in affected:
        j["interrupted_by"] = "host-shutdown"
        j["interrupted_at"] = ts
        j["interrupted_host"] = host
        save_job_safe(j, "host_going_down")
        ledger("interrupted", job_id=j["id"], key=j["key"],
               run_id=j.get("run_id"), host=host, ts=ts,
               trigger=trigger)
    hlog("HOST_GOING_DOWN host=%s ts=%s trigger=%s affected=%d"
         % (host, ts, trigger, len(affected)))
    return {"host": host, "ts": ts, "trigger": trigger,
            "affected": affected}


def host_status_lines(state=None):
    """Per-host liveness for `gk status`: UP/DOWN plus
    heartbeat age, rendered from the persisted last-seen record —
    status spends no API on this; the sweep refreshes the record.
    A host never seen renders UNKNOWN, never DOWN: no heartbeat
    source has spoken for it yet."""
    if state is None:
        state = load_hosts_state()
    out = []
    for host in sorted(_CFG["hosts"]):
        rec = state.get(host) or {}
        hb_ts = parse_iso(rec.get("last_heartbeat_ts"))
        if hb_ts is None:
            line = "host %s: UNKNOWN (no heartbeat seen)" % host
            line += _power_line_suffix(rec)
            out.append(line)
            continue
        age = int((now_dt() - hb_ts).total_seconds())
        down = bool(rec.get("hold")) or age > LIVENESS_DOWN_AFTER_S
        line = "host %s: %s heartbeat %ds old (limit %ds)" % (
            host, "DOWN" if down else "UP", age, LIVENESS_DOWN_AFTER_S)
        if rec.get("hold"):
            line += (" — dispatch HELD since %s (going down; "
                     "`gk host-resume %s` clears)"
                     % (rec.get("hold_since"), host))
        gd = rec.get("going_down")
        if gd:
            line += " — going-down %s trigger=%s" % (
                gd.get("ts"), gd.get("trigger"))
        if rec.get("drain_hold"):
            line += (" — dispatch HELD (drain since %s; "
                     "`gk host-resume %s` clears)"
                     % (rec.get("drain_since"), host))
        guard = rec.get("guard")
        if guard:
            line += " — guard beat %s%s" % (
                guard.get("ts"),
                " STALE (protection not reporting)"
                if rec.get("guard_stale") else "")
        tray = rec.get("tray")
        if tray:
            line += " — tray beat %s build %s%s" % (
                tray.get("ts"), tray.get("build"),
                " TRAY STALE (agent alive, tray not reporting)"
                if rec.get("tray_stale") else "")
            # Drift: the judged state rides
            # beside the beat. A beat never yet judged renders
            # unknown — the honest word, and never "current"
            # without a successful manifest read behind it
            #.
            drift = rec.get("tray_drift") or {}
            dstate = drift.get("state")
            if dstate == "behind":
                line += (" — tray drift BEHIND (running %s, "
                         "current %s)"
                         % (drift.get("build"),
                            drift.get("release")))
            elif dstate == "current":
                line += " — tray drift current"
            else:
                line += " — tray drift unknown"
        line += _power_line_suffix(rec)
        out.append(line)
    return out


def _power_line_suffix(rec):
    """The spec 042 power section of a host status line
    (FR-008): rendered only when the host carries one, so
    a host with no power history renders exactly as
    before. A planned-down host (DOWN-BY-ACTION) and a
    crashed host (plain DOWN) never render identically."""
    power = rec.get("power")
    if not power:
        return ""
    line = " — power %s" % (power.get("power_state")
                            or "UNKNOWN")
    la = power.get("last_action")
    if la:
        line += " (last action %s by %s at %s%s)" % (
            la.get("action"), la.get("requested_by"),
            la.get("ts"),
            (", verdict %s" % la["verdict"])
            if la.get("verdict") else "")
    if power.get("expected_return_by"):
        line += " expected back by %s" % (
            power["expected_return_by"])
    return line


def cmd_host_resume(args):
    """Clear a host's dispatch holds — the going-down hold
    and the drain hold, either or both.
    Phase-1 stand-in for the recovery handshake
    (Phase 5): an operator clears the holds by hand once the
    host is back and verified."""
    state = load_hosts_state()
    rec = state.get(args.host)
    if rec is None or not (rec.get("hold") or rec.get("drain_hold")):
        print("host %s: no dispatch hold in effect" % args.host)
        return 0
    rec["hold"] = False
    rec["hold_since"] = None
    rec["drain_hold"] = False
    rec["drain_since"] = None
    save_hosts_state(state)
    ledger("host_resumed", host=args.host)
    hlog("HOST_RESUMED %s at %s" % (args.host, now_iso()))
    print("host %s: dispatch hold cleared (Phase-1 stand-in for "
          "the recovery handshake)" % args.host)
    return 0


# --- Host capability probes -------------------------------
#
# `gk probe-host --host <host>` records a normalized capability
# snapshot for a host — the facts auto routing reads.
# The probe scripts only PRINT their platform's own tool output
# under section headers; all interpretation lives in the three
# parsers here, so a report produced anywhere parses the same
# way everywhere. Two recording routes, one parser:
#   dispatch: where this door has a transport for the host
#     (windows via run.yml, wsl2 via its via host's wsl.yml),
#     the probe rides as a maintenance job and the watch pass
#     files the completed job's harvested log;
#   ingest: `--ingest <file>` records a report produced by
#     running the shipped script on the host by any other
#     means — the route for macOS and Linux hosts.
# The script bodies below are the same bytes as the files in
# gatekeeper/probes/ (a battery check pins them equal).

PROBE_KEY_PREFIX = "gk-probe-"

PROBE_SCRIPT_WINDOWS = r"""#Requires -Version 7.0
Write-Output "SYNCYARD_PROBE 1 platform=windows"
Write-Output "## hostname"
hostname
Write-Output "## cpu"
Get-CimInstance Win32_Processor | Select-Object -First 1 | Format-List Name,NumberOfCores,NumberOfLogicalProcessors
Write-Output "## os"
Get-CimInstance Win32_OperatingSystem | Format-List TotalVisibleMemorySize,FreePhysicalMemory
Write-Output "## disk"
Get-CimInstance Win32_LogicalDisk -Filter "DriveType=3" | Format-List DeviceID,FreeSpace,Size
Write-Output "## nvidia"
if (Get-Command nvidia-smi -ErrorAction SilentlyContinue) { nvidia-smi --query-gpu=name,memory.total --format=csv,noheader } else { Write-Output "nvidia-smi: not found" }
Write-Output "## venues"
if (Get-Command wsl -ErrorAction SilentlyContinue) { Write-Output "venue wsl" }
if (Get-Command docker -ErrorAction SilentlyContinue) { Write-Output "venue docker" }
Write-Output "PROBE_END"
"""

PROBE_SCRIPT_LINUX = """#!/bin/sh
echo "SYNCYARD_PROBE 1 platform=linux"
echo "## hostname"
hostname
echo "## cpuinfo"
grep -m1 "model name" /proc/cpuinfo
grep -c "^processor" /proc/cpuinfo | sed 's/^/processors: /'
echo "## meminfo"
grep -E "^(MemTotal|MemAvailable):" /proc/meminfo
echo "## loadavg"
cat /proc/loadavg
echo "## df"
df -kP / | tail -1
echo "## nvidia"
if command -v nvidia-smi >/dev/null 2>&1; then nvidia-smi --query-gpu=name,memory.total --format=csv,noheader; else echo "nvidia-smi: not found"; fi
echo "## venues"
if command -v docker >/dev/null 2>&1; then echo "venue docker"; fi
echo "PROBE_END"
"""

PROBE_SCRIPT_DARWIN = """#!/bin/sh
echo "SYNCYARD_PROBE 1 platform=darwin"
echo "## hostname"
hostname
echo "## sysctl"
sysctl -n machdep.cpu.brand_string
echo "cores: $(sysctl -n hw.ncpu)"
echo "memsize: $(sysctl -n hw.memsize)"
echo "## vm_stat"
vm_stat | head -5
echo "## loadavg"
sysctl -n vm.loadavg
echo "## df"
df -k / | tail -1
echo "## gpu"
system_profiler SPDisplaysDataType | grep -E "Chipset Model|VRAM|Metal"
echo "## venues"
if command -v docker >/dev/null 2>&1; then echo "venue docker"; fi
echo "PROBE_END"
"""

PROBE_SCRIPTS = {"windows": ("probe-windows.ps1", PROBE_SCRIPT_WINDOWS),
                 "linux": ("probe-linux.sh", PROBE_SCRIPT_LINUX),
                 "darwin": ("probe-darwin.sh", PROBE_SCRIPT_DARWIN)}


def _probe_sections(text):
    """Split a probe report into (platform, {section: [lines]}).
    (None, {}) when the report header is absent."""
    platform = None
    sections = {}
    current = None
    for line in (text or "").splitlines():
        m = re.match(r"SYNCYARD_PROBE\s+1\s+platform=(\w+)", line.strip())
        if m:
            platform = m.group(1)
            continue
        if line.startswith("## "):
            current = line[3:].strip()
            sections[current] = []
            continue
        if current is not None:
            sections[current].append(line)
    return platform, sections


def _probe_hostname(sections):
    for line in sections.get("hostname") or []:
        if line.strip():
            return line.strip()
    return None


def _probe_nvidia(lines):
    """nvidia-smi CSV rows -> discrete GPU records."""
    gpus = []
    for line in lines or []:
        m = re.match(r"\s*(.+?),\s*(\d+)\s*MiB\s*$", line)
        if m:
            gpus.append({"name": m.group(1), "vram_mb": int(m.group(2)),
                         "class": "discrete"})
    return gpus


def _probe_venues(lines):
    venues = ["native"]
    for line in lines or []:
        m = re.match(r"\s*venue\s+(\w+)", line)
        if m and m.group(1) not in venues:
            venues.append(m.group(1))
    return venues


def _cim_pairs(lines):
    out = {}
    for line in lines or []:
        if ":" in line:
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def _to_int(s):
    try:
        return int(str(s).strip())
    except (TypeError, ValueError):
        return None


def parse_probe_windows(sections):
    if "cpu" not in sections and "os" not in sections:
        return None
    snap = {"platform": "windows", "hostname": _probe_hostname(sections),
            "cpu_cores": None, "cpu_model": None, "cpu_load_1m": None,
            "ram_total_mb": None, "ram_free_mb": None,
            "storage_free_gb": None, "gpus": [], "venues": ["native"]}
    cpu = _cim_pairs(sections.get("cpu"))
    snap["cpu_model"] = cpu.get("Name") or None
    snap["cpu_cores"] = _to_int(cpu.get("NumberOfCores"))
    osinfo = _cim_pairs(sections.get("os"))
    total_kb = _to_int(osinfo.get("TotalVisibleMemorySize"))
    free_kb = _to_int(osinfo.get("FreePhysicalMemory"))
    snap["ram_total_mb"] = total_kb // 1024 if total_kb else None
    snap["ram_free_mb"] = free_kb // 1024 if free_kb else None
    disks = sections.get("disk") or []
    blocks, cur = [], {}
    for line in disks + [""]:
        if ":" in line:
            k, v = line.split(":", 1)
            cur[k.strip()] = v.strip()
        elif cur:
            blocks.append(cur)
            cur = {}
    chosen = next((b for b in blocks if b.get("DeviceID") == "C:"),
                  blocks[0] if blocks else None)
    if chosen:
        free_b = _to_int(chosen.get("FreeSpace"))
        snap["storage_free_gb"] = (round(free_b / (1024 ** 3), 1)
                                   if free_b is not None else None)
        snap["storage_root"] = chosen.get("DeviceID")
    snap["gpus"] = _probe_nvidia(sections.get("nvidia"))
    snap["venues"] = _probe_venues(sections.get("venues"))
    return snap


def parse_probe_linux(sections):
    if "meminfo" not in sections and "cpuinfo" not in sections:
        return None
    snap = {"platform": "linux", "hostname": _probe_hostname(sections),
            "cpu_cores": None, "cpu_model": None, "cpu_load_1m": None,
            "ram_total_mb": None, "ram_free_mb": None,
            "storage_free_gb": None, "gpus": [], "venues": ["native"]}
    for line in sections.get("cpuinfo") or []:
        if ":" in line:
            k, v = line.split(":", 1)
            if k.strip() == "model name":
                snap["cpu_model"] = v.strip()
            elif k.strip() == "processors":
                snap["cpu_cores"] = _to_int(v)
    for line in sections.get("meminfo") or []:
        m = re.match(r"(MemTotal|MemAvailable):\s+(\d+)\s*kB", line)
        if m:
            key = "ram_total_mb" if m.group(1) == "MemTotal" \
                else "ram_free_mb"
            snap[key] = int(m.group(2)) // 1024
    for line in sections.get("loadavg") or []:
        parts = line.split()
        if parts:
            try:
                snap["cpu_load_1m"] = float(parts[0])
            except ValueError:
                pass
        break
    for line in sections.get("df") or []:
        parts = line.split()
        if len(parts) >= 6:
            avail_kb = _to_int(parts[3])
            snap["storage_free_gb"] = (round(avail_kb / 1048576, 1)
                                       if avail_kb is not None else None)
            snap["storage_root"] = parts[5]
    snap["gpus"] = _probe_nvidia(sections.get("nvidia"))
    snap["venues"] = _probe_venues(sections.get("venues"))
    return snap


def parse_probe_darwin(sections):
    if "sysctl" not in sections:
        return None
    snap = {"platform": "darwin", "hostname": _probe_hostname(sections),
            "cpu_cores": None, "cpu_model": None, "cpu_load_1m": None,
            "ram_total_mb": None, "ram_free_mb": None,
            "storage_free_gb": None, "gpus": [], "venues": ["native"]}
    sysctl = [l.strip() for l in (sections.get("sysctl") or []) if l.strip()]
    if sysctl:
        snap["cpu_model"] = sysctl[0]
    for line in sysctl:
        if line.startswith("cores:"):
            snap["cpu_cores"] = _to_int(line.split(":", 1)[1])
        elif line.startswith("memsize:"):
            size = _to_int(line.split(":", 1)[1])
            snap["ram_total_mb"] = size // 1048576 if size else None
    page_size, free_pages = None, None
    for line in sections.get("vm_stat") or []:
        m = re.search(r"page size of (\d+) bytes", line)
        if m:
            page_size = int(m.group(1))
        m = re.match(r"\s*Pages free:\s+(\d+)\.", line)
        if m:
            free_pages = int(m.group(1))
    if page_size and free_pages is not None:
        snap["ram_free_mb"] = free_pages * page_size // 1048576
    for line in sections.get("loadavg") or []:
        m = re.search(r"\{\s*([0-9.]+)", line)
        if m:
            snap["cpu_load_1m"] = float(m.group(1))
        break
    for line in sections.get("df") or []:
        parts = line.split()
        if len(parts) >= 6:
            avail_kb = _to_int(parts[3])
            snap["storage_free_gb"] = (round(avail_kb / 1048576, 1)
                                       if avail_kb is not None else None)
            snap["storage_root"] = parts[5]
    # GPUs: a `VRAM (Total)` line after a chipset makes it
    # discrete; an Apple chipset is unified memory (vram = the
    # machine's RAM pool, flagged shared — never a discrete
    # budget); anything else is recorded honestly as none.
    pending = None
    for line in sections.get("gpu") or []:
        m = re.search(r"Chipset Model:\s*(.+)$", line)
        if m:
            if pending:
                snap["gpus"].append(pending)
            name = m.group(1).strip()
            if "Apple" in name:
                pending = {"name": name,
                           "vram_mb": snap["ram_total_mb"],
                           "class": "unified", "vram_shared": True}
            else:
                pending = {"name": name, "vram_mb": None, "class": "none"}
            continue
        m = re.search(r"VRAM \(Total\):\s*(\d+)\s*GB", line)
        if m and pending is not None:
            pending["vram_mb"] = int(m.group(1)) * 1024
            pending["class"] = "discrete"
            pending.pop("vram_shared", None)
    if pending:
        snap["gpus"].append(pending)
    snap["venues"] = _probe_venues(sections.get("venues"))
    if "wsl" in snap["venues"]:
        snap["venues"].remove("wsl")  # WSL does not exist on macOS
    return snap


_PROBE_PARSERS = {"windows": parse_probe_windows,
                  "linux": parse_probe_linux,
                  "darwin": parse_probe_darwin}


def parse_probe_report(text):
    """One interface for all three platforms: a probe
    report (any route) -> the normalized snapshot, or None
    when the report is not a probe report we can read."""
    platform, sections = _probe_sections(text)
    parser = _PROBE_PARSERS.get(platform or "")
    if parser is None:
        return None
    return parser(sections)


def store_capability(host, snapshot):
    """File a snapshot under the host's record in hosts.json,
    through the same verified-write discipline as liveness."""
    snap = dict(snapshot)
    snap["host"] = host
    snap["probed_at"] = now_iso()
    state = load_hosts_state()
    rec = _host_record(state, host)
    rec["capability"] = snap
    save_hosts_state(state)
    return snap


def cmd_probe_host(args):
    host = args.host
    if host not in HOST_TYPE:
        print("ERROR: unknown host '%s' (configured: %s)"
              % (host, ", ".join(sorted(HOST_TYPE))))
        return 2
    if getattr(args, "ingest", None):
        try:
            with open(args.ingest, "r", encoding="utf-8",
                      errors="replace") as f:
                text = f.read()
        except OSError as e:
            print("ERROR: cannot read probe report %s: %s"
                  % (args.ingest, e))
            return 2
        snap = parse_probe_report(text)
        if snap is None:
            print("ERROR: %s is not a readable SYNCYARD_PROBE report; "
                  "nothing stored" % args.ingest)
            return 3
        stored = store_capability(host, snap)
        ledger("capability_probed", host=host, route="ingest",
               platform=stored.get("platform"))
        hlog("PROBED %s (%s via ingest) at %s"
             % (host, stored.get("platform"), stored["probed_at"]))
        print("PROBED %s platform=%s cpus=%s ram_mb=%s gpus=%d "
              "venues=%s probed_at=%s"
              % (host, stored.get("platform"), stored.get("cpu_cores"),
                 stored.get("ram_total_mb"), len(stored.get("gpus") or []),
                 ",".join(stored.get("venues") or []),
                 stored["probed_at"]))
        return 0
    htype = HOST_TYPE[host]
    plat = {"windows": "windows", "wsl2": "linux"}.get(htype)
    if plat is None:
        fname = {"linux": "probe-linux.sh",
                 "macos": "probe-darwin.sh"}.get(htype, "probe script")
        print("REFUSED: this door has no transport workflow for "
              "%s hosts, so the probe cannot be dispatched. Run "
              "gatekeeper/probes/%s on the host and record it "
              "with: gk probe-host --host %s --ingest <report-file>"
              % (htype, fname, host))
        return 3
    fname, body = PROBE_SCRIPTS[plat]
    probes_dir = os.path.join(BASE, "probes")
    os.makedirs(probes_dir, exist_ok=True)
    script_path = os.path.join(probes_dir, "%s-%s" % (host, fname))
    _write_text_file(script_path, body)
    if htype == "windows":
        workflow = "run.yml"
        lane = next((n for n in sorted(LANES)
                     if LANE_HOST.get(n) == host
                     and route_check(n, workflow)), None)
    else:  # wsl2: the probe rides the via host's wsl.yml lane
        workflow = "wsl.yml"
        via = HOST_VIA.get(host)
        lane = next((n for n in sorted(LANES)
                     if LANE_HOST.get(n) == via
                     and route_check(n, workflow)), None)
    if lane is None:
        print("REFUSED: no lane serves %s for host '%s'; the probe "
              "cannot ride" % (workflow, host))
        return 3
    key = "%s%s-%s" % (PROBE_KEY_PREFIX, host,
                       now_dt().strftime("%Y%m%d%H%M%S"))
    ns = types.SimpleNamespace(
        program="syncyard", lane=lane, workflow=workflow,
        script=script_path, cwd=None, expected_min=5, key=key,
        grab_path=None, maintenance=True, image=None, mounts=None,
        notify_chat=None, priority=None)
    rc = cmd_submit(ns)
    if rc != 0:
        return rc
    job = find_active(load_jobs(), key=key)
    if job is not None:
        job["probe_host"] = host
        save_job(job)
    ledger("capability_probe_dispatched", host=host, key=key,
           job_id=job["id"] if job else None, lane=lane,
           workflow=workflow)
    print("PROBE QUEUED %s key=%s lane=%s workflow=%s — the snapshot "
          "lands when the probe job completes"
          % (host, key, lane, workflow))
    return 0


def _maybe_ingest_probe(job):
    """Watch-pass hook: a completed probe job's
    harvested log is parsed and filed under its probed host.
    Mutates the job's ingest flags only; the caller's save
    persists them."""
    if not str(job.get("key") or "").startswith(PROBE_KEY_PREFIX):
        return
    if job.get("capability_ingested") or job.get("capability_ingest_failed"):
        return
    host = job.get("probe_host") or LANE_HOST.get(job.get("lane"))
    snap = parse_probe_report("\n".join(job.get("log_tail") or []))
    if snap is None or host is None:
        job["capability_ingest_failed"] = True
        ledger("capability_probe_unparseable", job_id=job["id"],
               key=job["key"], host=host)
        return
    stored = store_capability(host, snap)
    job["capability_ingested"] = True
    ledger("capability_probed", host=host, route="probe-job",
           job_id=job["id"], platform=stored.get("platform"))


# --- Controlled reboot ------------------------------------
#
# `gk reboot --host <host>` requests a controlled reboot of a fleet
# host under the drain discipline. Route determination is reads-only
# and happens FIRST; with neither route live the host is reported
# unreachable and nothing is written but the ledger event. With
# active jobs on the host's lanes and no --force, the command
# refuses and names them (the polite path is `gk drain` or
# waiting). On acceptance the going-down record goes through the
# EXISTING ingest_going_down — annotations, dispatch hold, and
# outbox pushes are Phase 1 semantics exactly — then the request is
# ledgered, and only then is the host signaled:
#   route backchannel: the backchannel agent runs the host OS's
#     shutdown with a grace delay (the agent sits in the host's
#     WSL2 distro, so the Windows shutdown.exe is invoked through
#     its /mnt/c path);
#   route maintenance: a maintenance job carrying the same delayed
#     shutdown is submitted and the next sweep dispatches it (it
#     is exempt from the going-down hold it rides under — see
#     dispatch_pass).
# Exit codes: 0 signaled (or queued to signal), 3 refused (active
# jobs, no --force), 4 host unreachable, 1 the chosen route was
# live but the signal itself failed, 2 usage error.

REBOOT_KEY_PREFIX = "gk-reboot-"
REBOOT_SIGNAL_TEXT = "Syncyard gatekeeper reboot"
# A job in one of these states on one of the host's lanes makes
# the host busy for reboot purposes.
REBOOT_ACTIVE_STATES = ("submitted", "dispatching", "dispatched")


def _host_lanes(host):
    return [ln for ln in LANES if LANE_HOST.get(ln) == host]


def _host_active_jobs(host, jobs):
    lanes = set(_host_lanes(host))
    return [j for j in jobs if j.get("lane") in lanes
            and j["state"] in REBOOT_ACTIVE_STATES]


def _reboot_route(host):
    """Reads-only route determination. Returns (route, detail):
    ("backchannel", heartbeat) when the backchannel heartbeat is
    fresh (age <= BC_STALE_S) and actually proves this host;
    ("maintenance", online_runners) when at least one runner of
    the door repo is online; (None, None) when neither is live.

    Runner names are not part of config, so the mapping is honest
    about its limit: any online runner proves the lane-owning
    host (the host every lane names) is up; the maintenance route
    is viable only for that host."""
    hb, _err = fetch_backchannel_heartbeat()
    if hb is not None and host in heartbeat_hosts() \
            and not hb.get("stopped"):
        ts = parse_iso(hb.get("ts"))
        age = (now_dt() - ts).total_seconds() if ts else None
        if age is not None and age <= BC_STALE_S:
            return "backchannel", hb
    data, err = gh_json(["api", "repos/%s/actions/runners" % REPO])
    if not err and data:
        online = [r for r in data.get("runners") or []
                  if r.get("status") == "online"]
        lane_hosts = {LANE_HOST.get(ln) for ln in LANES}
        if online and host in lane_hosts:
            return "maintenance", online
    return None, None


def _bc_client_path():
    """Locate the backchannel client (bc.py): $SYNCYARD_BC first,
    then the repo layout (../backchannel beside gatekeeper/),
    then the canonical project checkout."""
    cands = []
    if os.environ.get("SYNCYARD_BC"):
        cands.append(os.environ["SYNCYARD_BC"])
    cands.append(os.path.join(BASE, "..", "backchannel", "bc.py"))
    cands.append(os.path.expanduser(
        "~/workspace/syncyard-build/backchannel/bc.py"))
    for c in cands:
        if c and os.path.isfile(c):
            return c
    return None


def cmd_reboot(args):
    host = args.host
    delay = REBOOT_GRACE_S if args.delay is None else args.delay
    if delay < 0:
        print("ERROR: --delay must be >= 0 seconds")
        return 2
    # 1. Route determination FIRST (reads only).
    route, _detail = _reboot_route(host)
    if route is None:
        print("REBOOT UNREACHABLE host=%s" % host)
        ledger("host_reboot_unreachable", host=host,
               requested_by=args.requested_by)
        return 4
    # 2. Refusal: active jobs and no --force. No signal, no
    # going-down record — the drain or waiting is the
    # polite path.
    jobs = load_jobs()
    active = _host_active_jobs(host, jobs)
    if active and not args.force:
        print("REFUSED reboot: host %s has active jobs: %s"
              % (host, ", ".join(j["id"] for j in active)))
        ledger("host_reboot_refused", host=host,
               requested_by=args.requested_by,
               active_jobs=[j["id"] for j in active])
        return 3
    # 3. Acceptance, in pinned order: the going-down record
    # through the existing ingest (annotations + hold + outbox),
    # then the request ledger line, then the signal.
    ts = now_iso()
    record = {
        "host": host,
        "ts": ts,
        "trigger": "remote-reboot",
        "active_run_ids": [j["run_id"] for j in active
                           if j.get("run_id")],
        "supervised": [],
        "uncheckpointed": [j["id"] for j in active],
    }
    ingest_going_down(record, jobs=jobs)
    ledger("host_reboot_requested", host=host,
           requested_by=args.requested_by, route=route, delay_s=delay)
    # 4. Signal.
    if route == "backchannel":
        body = ("/mnt/c/Windows/System32/shutdown.exe /r /t %d "
                "/c \"%s\"" % (delay, REBOOT_SIGNAL_TEXT))
        bc = _bc_client_path()
        if bc is None:
            print("REBOOT SIGNAL FAILED host=%s route=backchannel: "
                  "backchannel client (bc.py) not found" % host)
            ledger("host_reboot_signal_failed", host=host, route=route,
                   error="bc.py not found")
            return 1
        rc, out, err = run_cmd([sys.executable, bc, "send", "--cmd",
                                body], timeout=120)
        if rc != 0:
            print("REBOOT SIGNAL FAILED host=%s route=backchannel "
                  "rc=%d: %s" % (host, rc, (err or out or "").strip()[:300]))
            ledger("host_reboot_signal_failed", host=host, route=route,
                   error=("bc send rc=%d" % rc))
            return 1
        hlog("HOST_REBOOT host=%s route=backchannel delay_s=%s ts=%s"
             % (host, delay, ts))
        print("REBOOT SIGNALED host=%s route=backchannel delay_s=%s "
              "— the going-down record is written and dispatch to "
              "the host is held until it returns (`gk host-resume %s`)"
              % (host, delay, host))
        return 0
    # Maintenance route: the signal is a normal maintenance job
    # through the existing submit machinery; the next sweep
    # dispatches it (hold-exempt, see dispatch_pass).
    lanes = _host_lanes(host)
    if not lanes:
        print("REBOOT SIGNAL FAILED host=%s route=maintenance: "
              "no lane is configured for this host" % host)
        ledger("host_reboot_signal_failed", host=host, route=route,
               error="no lane configured for host")
        return 1
    script_path = os.path.join(BASE, "reboot-signal-%s.ps1" % host)
    script = ("shutdown.exe /r /t %d /c \"%s\"; exit 0\n"
              % (delay, REBOOT_SIGNAL_TEXT))
    try:
        _write_text_file(script_path, script)
    except (IOError, OSError) as exc:
        print("REBOOT SIGNAL FAILED host=%s route=maintenance: "
              "could not write the signal script (%s)" % (host, exc))
        ledger("host_reboot_signal_failed", host=host, route=route,
               error=str(exc)[:200])
        return 1
    import types as _types
    sub_args = _types.SimpleNamespace(
        key="%s%s-%s" % (REBOOT_KEY_PREFIX, host,
                         now_dt().strftime("%Y%m%dT%H%M%SZ")),
        program="syncyard", workflow="run.yml", lane=lanes[0],
        script=script_path, grab_path=None, cwd=None, image=None,
        mounts=None, expected_min=1.0, maintenance=True,
        notify_chat=None)
    rc = cmd_submit(sub_args)
    if rc != 0:
        print("REBOOT SIGNAL FAILED host=%s route=maintenance: "
              "the signal job was not accepted (submit rc=%d)"
              % (host, rc))
        ledger("host_reboot_signal_failed", host=host, route=route,
               error="submit rc=%d" % rc)
        return 1
    hlog("HOST_REBOOT host=%s route=maintenance delay_s=%s ts=%s"
         % (host, delay, ts))
    print("REBOOT SIGNAL QUEUED host=%s route=maintenance delay_s=%s "
          "— the signal job rides the next sweep; the going-down "
          "record is written and dispatch to the host is held "
          "until it returns (`gk host-resume %s`)"
          % (host, delay, host))
    return 0


# --- Host drain -------------------------------------------
#
# `gk drain --host <host>` is the deliberate, operator-invoked
# drain of ONE host: hold the host's dispatch, signal its
# running checkpoint-capable jobs through the hold
# contract, wait out the checkpoint window (drain.window_s,
# per-lane overrides), then print the verdict in plain
# language. The command never shuts anything down itself.
#
# Reconciliation with the operator drain (`gk pause
# --drain` / `gk focus --drain`), stated once, here: the two
# are different scopes of one idea and neither replaces the
# other. The 013 drain is pipeline-scoped and passive — it
# changes admission on the global pause/focus record and
# settles itself in the sweep when the non-admitted set stops
# executing; it signals nothing and holds no host. The 011
# drain is host-scoped and active — it sets a per-host drain
# hold in the liveness record (dispatch_pass treats it exactly
# like the going-down hold), raises checkpoint holds
# on the host's running jobs, waits, and reports. They
# compose: admission is the conjunction of both (a job must
# pass the global gate AND its host's holds), and each clears
# only its own state — `gk resume` clears the global record,
# `gk host-resume <host>` clears the host's holds. The
# gatekeeper's own signal jobs (gk-hold-*, gk-unhold-*,
# gk-reboot-*) are exempt from host holds in dispatch_pass,
# or a drain could never deliver the signals it exists to
# raise.
#
# Exit codes: 0 = CLEAN verdict, 1 = INTERRUPTING verdict,
# 2 = usage error (unknown host).

DRAIN_TERMINAL_STATES = ("held_at_checkpoint", "completed",
                         "cancelled")


def drain_window_for_lane(lane):
    """The checkpoint window for one lane: the
    per-lane override when configured, else the host window."""
    return DRAIN_PER_LANE_WINDOW_S.get(lane, DRAIN_WINDOW_S)


def _drain_tracked_jobs(host, jobs):
    """The jobs a host drain accounts for: non-maintenance jobs
    on the host's lanes that hold a live run. Maintenance jobs
    are operator mechanisms (the drain's own signal jobs among
    them) and are never signaled or counted; queued jobs are
    not interrupted — the drain hold simply keeps them waiting,
    and the verdict says how many are waiting."""
    lanes = set(_host_lanes(host))
    return [j for j in jobs if j.get("lane") in lanes
            and not j.get("maintenance")
            and j["state"] in RUN_HOLDING_STATES
            and j.get("run_status") != "completed"]


def _drain_probe(tracked):
    """One drain wait-loop poll: ask GitHub for each tracked
    run's status (one run-view call per still-running run) and
    feed the results through the SAME watch_pass the sweep
    uses, so a checkpoint harvest during a drain lands in the
    identical state, with the identical markers and ledger
    lines, as a sweep harvest."""
    runs = {}
    for j in tracked:
        if j["state"] not in ("dispatched", "watching") \
                or not j.get("run_id"):
            continue
        data, err = gh_json(["run", "view", str(j["run_id"]),
                             "-R", REPO, "--json",
                             "status,conclusion,createdAt"])
        if err or not data:
            continue
        runs[str(j["run_id"])] = {
            "status": data.get("status"),
            "conclusion": data.get("conclusion"),
            "createdAt": data.get("createdAt")
            or j.get("run_created_at") or now_iso()}
    if runs:
        watch_pass(tracked, runs)


def _drain_host(host, requested_by, window=None, jobs=None):
    """The host drain itself (spec 011 Phase 2),
    shared by `gk drain` and the spec 042 power verb:
    signal the tracked jobs' checkpoint holds, set the
    host's drain hold, wait out the per-lane windows, and
    return the verdict as data. The ledger pair
    (host_drain_started / host_drain_verdict) is written
    here, exactly as `gk drain` has always written it; the
    caller renders the verdict in its own words."""
    if jobs is None:
        jobs = load_jobs()
    tracked = _drain_tracked_jobs(host, jobs)
    lanes = set(_host_lanes(host))
    queued = [j for j in jobs if j.get("lane") in lanes
              and j["state"] == "submitted"
              and not j.get("maintenance")]
    started = now_iso()
    if window is not None:
        windows = {j["id"]: float(window) for j in tracked}
    else:
        windows = {j["id"]: float(drain_window_for_lane(j["lane"]))
                   for j in tracked}
    ledger("host_drain_started", host=host,
           requested_by=requested_by, tracked=len(tracked),
           queued_waiting=len(queued))
    hlog("HOST_DRAIN host=%s tracked=%d at %s"
         % (host, len(tracked), started))
    # 1. Signal first: raise the checkpoint hold on every
    # tracked job whose workflow has a hold venue, through the
    # shared helper, so the signal is byte-identical
    # to an operator `gk hold`. Jobs with no venue (grab) or a
    # signal that could not be queued are accounted by name in
    # the verdict — they cannot checkpoint under this drain.
    signal_failed = []
    for j in tracked:
        if j.get("workflow") not in CHECKPOINT_HOLDS_DIR:
            continue
        _sid, err = _request_checkpoint_hold(j)
        if err:
            signal_failed.append(j["id"])
            hlog("HOST_DRAIN signal failed host=%s job=%s: %s"
                 % (host, j["id"], err))
    # 2. The drain hold: dispatch to this host stops (the
    # gatekeeper's own signal jobs stay exempt, above). The
    # hold stands after the verdict until `gk host-resume`.
    state = load_hosts_state()
    rec = _host_record(state, host)
    rec["drain_hold"] = True
    rec["drain_since"] = started
    rec["drain_by"] = requested_by
    save_hosts_state(state)
    # 3. Wait out the windows. Each tracked job is classified
    # at its own lane's deadline: checkpointed
    # (held_at_checkpoint), finished (completed), ended
    # (cancelled), or — still running at its deadline —
    # uncheckpointed. Terminal truth comes from the records,
    # refreshed by the same watch machinery the sweep runs.
    outcomes = {}
    pending = list(tracked)
    start_mono = time.monotonic()
    max_window = max(windows.values(), default=0.0)
    while pending:
        _drain_probe(pending)
        fresh = {j["id"]: j for j in load_jobs()}
        elapsed = time.monotonic() - start_mono
        still = []
        for j in pending:
            cur = fresh.get(j["id"], j)
            if cur["state"] in DRAIN_TERMINAL_STATES:
                outcomes[j["id"]] = cur["state"]
            elif elapsed >= windows[j["id"]]:
                outcomes[j["id"]] = "uncheckpointed"
            else:
                still.append(cur)
        pending = still
        if not pending:
            break
        if elapsed >= max_window:
            for j in pending:
                outcomes[j["id"]] = "uncheckpointed"
            break
        time.sleep(DRAIN_POLL_S if DRAIN_POLL_S > 0 else 0.05)
    # 4. The verdict, as data.
    by_id = {j["id"]: j for j in tracked}
    checkpointed = [i for i, o in outcomes.items()
                    if o == "held_at_checkpoint"]
    finished = [i for i, o in outcomes.items() if o == "completed"]
    ended = [i for i, o in outcomes.items() if o == "cancelled"]
    uncp = [i for i, o in outcomes.items()
            if o == "uncheckpointed"]
    clean = not uncp
    ledger("host_drain_verdict", host=host,
           verdict="clean" if clean else "interrupting",
           checkpointed=checkpointed, finished=finished,
           ended=ended, uncheckpointed=uncp,
           signal_failed=signal_failed)
    whys = {}
    for i in uncp:
        j = by_id[i]
        if j.get("workflow") not in CHECKPOINT_HOLDS_DIR:
            whys[i] = ("it runs %s, which has no checkpoint hold "
                       "venue" % j.get("workflow"))
        elif i in signal_failed:
            whys[i] = "its hold signal could not be queued"
        else:
            whys[i] = ("it did not honor the checkpoint hold "
                       "inside its window (%gs)" % windows[i])
    return {"host": host, "tracked": tracked, "queued": queued,
            "by_id": by_id, "windows": windows,
            "checkpointed": checkpointed, "finished": finished,
            "ended": ended, "uncheckpointed": uncp,
            "signal_failed": signal_failed, "whys": whys,
            "clean": clean, "started": started}


def cmd_drain(args):
    host = args.host
    if host not in _CFG["hosts"]:
        print("ERROR: unknown host '%s' (config hosts: %s)"
              % (host, ", ".join(sorted(_CFG["hosts"]))))
        return 2
    d = _drain_host(host, args.requested_by, window=args.window)
    tracked = d["tracked"]
    queued = d["queued"]
    by_id = d["by_id"]
    checkpointed = d["checkpointed"]
    finished = d["finished"]
    ended = d["ended"]
    uncp = d["uncheckpointed"]
    clean = d["clean"]
    print("DRAIN host=%s — tracked %d running job(s), %d queued "
          "job(s) waiting under the drain hold"
          % (host, len(tracked), len(queued)))
    for i in checkpointed:
        print("  CHECKPOINTED %s key=%s — stopped at its "
              "checkpoint; the owning program resubmits to "
              "continue" % (i, by_id[i].get("key")))
    for i in finished:
        print("  FINISHED %s key=%s — completed during the "
              "window; not interrupted" % (i, by_id[i].get("key")))
    for i in ended:
        print("  ENDED %s key=%s — cancelled during the window"
              % (i, by_id[i].get("key")))
    for i in uncp:
        j = by_id[i]
        why = d["whys"][i]
        print("  UNCHECKPOINTED %s key=%s — %s; if the host "
              "goes down now this job is interrupted and its "
              "in-flight work is lost (resubmission is the "
              "owning program's call)" % (i, j.get("key"), why))
    print("  supervised work: none registered — the "
          "vehicle is Phase 4, so this verdict covers "
          "gatekeeper jobs only")
    if clean:
        print("DRAIN CLEAN host=%s — nothing will be "
              "interrupted. Dispatch to the host stays held "
              "until `gk host-resume %s`." % (host, host))
        return 0
    print("DRAIN INTERRUPTING host=%s — %d job(s) named above "
          "had not checkpointed when their window expired. "
          "Dispatch to the host stays held until "
          "`gk host-resume %s`." % (host, len(uncp), host))
    return 1


# --- Fleet downtime records (spec 042, FR-011..FR-013, FR-016) ------------
#
# One record per (host, incident), keyed by the host while
# open: the fleet's standing account of a machine being
# down. Detectors conclude a host is down (the sweep
# liveness transition, a power action's missed return
# window, an unreturned non-initiated going-down, an
# operator's hand filing); the FIRST detection opens the
# record, later detections of the same incident append
# evidence and detectors only — no second record, no
# second push. The class comes from evidence only, never
# from a guess. Push scope is the owner's narrow ruling
# (2026-11-17, decision D4): ONLY the flip to
# NEEDS-PHYSICAL pushes, exactly once per registered
# escalation target (the main chat), through the ledger
# outbox (downtime_notify events, rendered by cmd_outbox).
# Open and close transitions are written to the record
# and the ledger but never pushed; ladder progress never
# pushes either.
#
# FR-016 exceptions are enforced here, in code: a host
# flagged roaming in config never opens a record at any
# silence length, whatever the detector; a host flagged
# off_fleet opens records by hand filing only.

DOWNTIME_CLASSES = ("ORDERLY", "BY-ACTION", "NETWORK", "UNKNOWN")
DOWNTIME_CLOSINGS = ("RECOVERED-BY-LADDER", "RECOVERED-UNASSISTED")


def load_downtime():
    """The downtime store: {"open": {host: record},
    "closed": [record, ...]}. A missing or unreadable store
    reads as empty — the next detection re-opens what it
    must, and the ledger keeps the durable account."""
    try:
        with open(DOWNTIME_FILE, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            data.setdefault("open", {})
            data.setdefault("closed", [])
            return data
    except (OSError, ValueError):
        pass
    return {"open": {}, "closed": []}


def save_downtime(data):
    _write_text_file(DOWNTIME_FILE,
                     json.dumps(data, indent=2, sort_keys=True))


def downtime_open_record(host):
    return load_downtime()["open"].get(host)


def _downtime_push(rec):
    """Ledger the ONE downtime push the ruling allows:
    the NEEDS-PHYSICAL escalation, one downtime_notify
    event per registered escalation chat. The caller
    guarantees exactly-once by recording the transition in
    rec["pushes"] before saving; the outbox renders each
    event once, addressed by the event itself (the
    lane-lock notice pattern). The push names the fields
    FR-013 lists: machine, state, first-detected,
    last-seen-alive, class, jobs-affected count, record
    id."""
    count = len((rec.get("jobs_affected") or {}).get("interrupted")
                or []) + len((rec.get("jobs_affected") or {})
                             .get("waiting") or [])
    for chat in DOWNTIME_ESCALATION_CHATS:
        ledger("downtime_notify", notify_chat=chat,
               host=rec["host"], transition="NEEDS-PHYSICAL",
               record_id=rec["id"], state=rec["state"],
               **{"class": rec["class"]},
               first_detected=rec["first_detected"],
               last_seen_alive=rec.get("last_seen_alive"),
               jobs_affected=count,
               detector=rec["detectors"][0])


def downtime_classify(evidence):
    """(class, evidence lines) from evidence only
    (FR-012). evidence keys: going_down (a stored
    going-down record or None), open_action (an open power
    action record or None), lan_reachable (True when a
    LAN-resident prober still reaches the host while its
    heartbeat/tailnet presence is gone, else None/False),
    mid_job (a job was in flight when contact was lost).
    No evidence for a stronger class is UNKNOWN — a class
    is never upgraded on a guess."""
    lines = []
    gd = evidence.get("going_down")
    if evidence.get("open_action"):
        a = evidence["open_action"]
        lines.append("initiated power action %s (%s, requested "
                     "by %s) is open for this window"
                     % (a.get("id"), a.get("action"),
                        a.get("requested_by")))
        return "BY-ACTION", lines
    if gd:
        lines.append("going-down record at %s (trigger %s) "
                     "covers this window"
                     % (gd.get("ts"), gd.get("trigger")))
        return "ORDERLY", lines
    if evidence.get("lan_reachable"):
        lines.append("heartbeat / tailnet presence lost while "
                     "a LAN-resident prober still reaches the "
                     "host — the machine is up, a network path "
                     "is down")
        return "NETWORK", lines
    if evidence.get("mid_job"):
        lines.append("heartbeat lost mid-job; no going-down "
                     "record; no channel answers")
    else:
        lines.append("no going-down record; no initiated "
                     "action; no channel answers")
    return "UNKNOWN", lines


def _downtime_jobs_affected(host, jobs):
    """Jobs-affected accounting from the gatekeeper's own
    records at detection (FR-012): jobs active on the host
    (interrupted) and jobs queued for it (waiting), each
    named."""
    lanes = set(_host_lanes(host))
    interrupted, waiting = [], []
    for j in jobs or []:
        if j.get("lane") not in lanes or j.get("maintenance"):
            continue
        if j["state"] in RUN_HOLDING_STATES \
                and j.get("run_status") != "completed":
            interrupted.append(j["id"])
        elif j["state"] == "submitted":
            waiting.append(j["id"])
    return {"interrupted": interrupted, "waiting": waiting}


def open_downtime(host, detector, evidence=None, note=None,
                  jobs=None):
    """Open the host's downtime record, or append to the
    one already open. Returns the record, or None when the
    FR-016 exceptions refuse the opening: roaming hosts
    never open; off_fleet hosts open by hand filing
    (detector "operator") only. Opening never pushes
    (ruling D4); a re-detection changes nothing but the
    record's evidence."""
    if HOST_ROAMING.get(host):
        return None
    if HOST_OFF_FLEET.get(host) and detector != "operator":
        return None
    if jobs is None:
        jobs = load_jobs()
    data = load_downtime()
    existing = data["open"].get(host)
    if existing is not None:
        changed = False
        if detector not in existing["detectors"]:
            existing["detectors"].append(detector)
            changed = True
        for line in (evidence or {}).get("extra_lines") or []:
            if line not in existing["evidence"]:
                existing["evidence"].append(line)
                changed = True
        if note and note not in (existing.get("notes") or []):
            existing.setdefault("notes", []).append(note)
            changed = True
        if changed:
            save_downtime(data)
        return existing
    ev = dict(evidence or {})
    cls, lines = downtime_classify(ev)
    for line in ev.get("extra_lines") or []:
        if line not in lines:
            lines.append(line)
    state = load_hosts_state()
    hrec = state.get(host) or {}
    rec = {
        "id": new_job_id("downtime-%s" % host),
        "host": host,
        "first_detected": now_iso(),
        "detector": detector,
        "detectors": [detector],
        "last_seen_alive": hrec.get("last_heartbeat_ts"),
        "class": cls,
        "evidence": lines,
        "jobs_affected": _downtime_jobs_affected(host, jobs),
        "state": "OPEN",
        "ladder": [],
        "pushes": [],
        "physical_owner": HOST_PHYSICAL_OWNER.get(host)
                          or "Tristen Pierson",
        "notes": [note] if note else [],
        "closed_at": None,
        "closing": None,
    }
    if cls != "BY-ACTION":
        # The recovery ladder (FR-014) arms at
        # opening; ladder_pass runs its steps on the sweep
        # cadence. BY-ACTION records never ladder — the
        # action's own machinery owns that host's return.
        rec["ladder_state"] = {
            "started_at": rec["first_detected"], "stage": "start",
            "backoff_idx": 0, "next_due": None,
            "reboot_action": None, "wake_attempted": False,
            "active_step": None, "first_probe": None,
            "last_slow_reprobe": None}
    data["open"][host] = rec
    save_downtime(data)
    ledger("downtime_opened", host=host, record_id=rec["id"],
           detector=detector, **{"class": cls},
           first_detected=rec["first_detected"],
           last_seen_alive=rec["last_seen_alive"])
    hlog("DOWNTIME OPEN host=%s class=%s detector=%s record=%s"
         % (host, cls, detector, rec["id"]))
    return rec


def _downtime_checklist(rec):
    """The on-site checklist carried by a NEEDS-PHYSICAL
    flip (FR-015): per-class lines, plus the standing
    physical checks. Written for the hand-filed
    layer1labs-inference case as much as any other — the
    record is what the person on site works from."""
    lines = ["confirm power at the machine (PSU switch, "
             "breaker, UPS state)",
             "confirm the network cable and dock connection "
             "where the host has one",
             "look for a boot prompt on the console (disk "
             "unlock / passphrase prompts included)"]
    if rec["class"] == "NETWORK":
        lines.append("the machine was reachable on the LAN "
                     "at classification: check the switch "
                     "port, the cable run, and the tailnet "
                     "client state before power work")
    if rec["class"] == "ORDERLY":
        lines.append("the host announced its own shutdown "
                     "(see the record's evidence): check for "
                     "a pending update or a stopped boot "
                     "before forcing power")
    lines.append("do not force power cycles beyond one "
                 "attempt without the named owner")
    return lines


def escalate_downtime(host, by="operator"):
    """Flip the host's open record to NEEDS-PHYSICAL
    (FR-015): the named owner and the on-site checklist
    attach to the record, and the flip pushes exactly once
    per escalation target — the only downtime push there
    is (ruling D4). Returns the record, or None when no
    record is open. A repeat flip is a no-op (no second
    push)."""
    data = load_downtime()
    rec = data["open"].get(host)
    if rec is None or rec["state"] == "NEEDS-PHYSICAL":
        return rec
    rec["state"] = "NEEDS-PHYSICAL"
    rec["physical"] = {
        "owner": rec["physical_owner"],
        "flipped_at": now_iso(),
        "flipped_by": by,
        "checklist": _downtime_checklist(rec),
        "ladder_so_far": list(rec.get("ladder") or []),
    }
    save_downtime(data)
    ledger("downtime_escalated", host=host, record_id=rec["id"],
           owner=rec["physical_owner"], by=by)
    hlog("DOWNTIME NEEDS-PHYSICAL host=%s owner=%s record=%s"
         % (host, rec["physical_owner"], rec["id"]))
    if "NEEDS-PHYSICAL" not in rec["pushes"]:
        rec["pushes"].append("NEEDS-PHYSICAL")
        _downtime_push(rec)
        save_downtime(data)
    return rec


def close_downtime(host, closing, account=None):
    """Close the host's open record exactly once
    (FR-011): the record moves to the closed history with
    its closing state and account. Closing never pushes
    (ruling D4). Returns the closed record, or None when
    no record is open."""
    if closing not in DOWNTIME_CLOSINGS:
        raise ValueError("unknown downtime closing %r" % closing)
    data = load_downtime()
    rec = data["open"].pop(host, None)
    if rec is None:
        return None
    rec["state"] = closing
    rec["closing"] = closing
    rec["closed_at"] = now_iso()
    rec["closing_account"] = account or ""
    data["closed"].append(rec)
    save_downtime(data)
    ledger("downtime_closed", host=host, record_id=rec["id"],
           closing=closing)
    hlog("DOWNTIME CLOSED host=%s closing=%s record=%s"
         % (host, closing, rec["id"]))
    return rec


def _downtime_detect(host, was_down, jobs):
    """The sweep detector (FR-011): judge the host's
    liveness transition this pass. Down with no
    DOWN-BY-ACTION expected state opens a record (class
    from the stored evidence); back closes an open one as
    RECOVERED-UNASSISTED. Roaming hosts are refused inside
    open_downtime itself."""
    state = load_hosts_state()
    rec = state.get(host) or {}
    down = bool(rec.get("down"))
    if down and not was_down:
        if (rec.get("power") or {}).get("power_state") \
                == "DOWN-BY-ACTION":
            return
        lanes = set(_host_lanes(host))
        mid_job = any(
            j.get("lane") in lanes and not j.get("maintenance")
            and j["state"] in RUN_HOLDING_STATES
            and j.get("run_status") != "completed"
            for j in jobs or [])
        open_downtime(host, "sweep-liveness",
                      evidence={"going_down": rec.get("going_down"),
                                "mid_job": mid_job},
                      jobs=jobs)
    elif not down and was_down:
        if downtime_open_record(host) is not None:
            close_downtime(
                host, "RECOVERED-UNASSISTED",
                account="heartbeat fresh again at %s"
                        % rec.get("last_heartbeat_ts"))


def cmd_downtime(args):
    """`gk downtime --host <host> [--note <text>]` —
    hand-file (or append to) the host's downtime record;
    --escalate flips it to NEEDS-PHYSICAL; --close closes
    it as RECOVERED-UNASSISTED with the operator's account.
    """
    host = args.host
    if host not in _CFG["hosts"]:
        print("ERROR: unknown host '%s' (config hosts: %s)"
              % (host, ", ".join(sorted(_CFG["hosts"]))))
        return 2
    if args.escalate:
        rec = escalate_downtime(host, by=args.requested_by
                                or "operator")
        if rec is None:
            print("DOWNTIME host=%s — no open record to "
                  "escalate" % host)
            return 1
        print("DOWNTIME host=%s NEEDS-PHYSICAL owner=%s "
              "record=%s" % (host, rec["physical_owner"],
                             rec["id"]))
        return 0
    if args.close:
        rec = close_downtime(host, "RECOVERED-UNASSISTED",
                             account=args.note
                             or "closed by operator")
        if rec is None:
            print("DOWNTIME host=%s — no open record to close"
                  % host)
            return 1
        print("DOWNTIME host=%s CLOSED %s record=%s"
              % (host, rec["closing"], rec["id"]))
        return 0
    rec = open_downtime(host, "operator", note=args.note)
    if rec is None:
        print("DOWNTIME host=%s — no record opened: the host "
              "is excepted (FR-016)" % host)
        return 1
    print("DOWNTIME host=%s state=%s class=%s record=%s "
          "first-detected %s last-seen-alive %s"
          % (host, rec["state"], rec["class"], rec["id"],
             rec["first_detected"],
             rec.get("last_seen_alive") or "unknown"))
    return 0


# --- Controlled power (spec 042, FR-001..FR-007) ---------------------------
#
# `gk power` generalizes `gk reboot` (which stays, a
# byte-identical compatibility alias) to reboot / poweroff
# / cancel over every host OS the fleet runs. Route proof
# is spec 011's, unchanged (_reboot_route): the backchannel
# when the host's heartbeat proves it, else a maintenance
# dispatch to a door runner that proves the host, else
# POWER UNREACHABLE. Drain-before-signal reuses spec 011's
# drain machinery unchanged (_drain_host). Every initiated
# action writes one action record beside the queue, and
# its closing verdict is the PAYLOAD verdict — the host's
# observed state, settled by power_pass — never "signal
# sent". macOS takes no initiated power action in this
# spec (Part D: designed, not built); off-fleet hosts take
# no power verbs at all (FR-016).

POWER_KEY_PREFIX = "gk-power-"
POWER_SIGNAL_TEXT = "Syncyard gatekeeper power"
POWER_ACTIONS = ("reboot", "poweroff")
POWER_OPEN_STATES = ("OPEN", "SCHEDULED", "SIGNALED", "CANCELLING")
POWER_VERDICTS = ("VERIFIED", "VERIFIED-LATE", "RETURN-MISSED",
                  "CONFIRMED-DOWN", "CANCELLED-CONFIRMED",
                  "CANCEL-FAILED", "NOT-CANCELLABLE",
                  "UNREACHABLE", "REFUSED", "UNVERIFIED")
_POWER_CLOSE_EVENTS = {
    "VERIFIED": "host_power_verified",
    "VERIFIED-LATE": "host_power_verified",
    "RETURN-MISSED": "host_power_return_missed",
    "CONFIRMED-DOWN": "host_power_confirmed_down",
    "CANCELLED-CONFIRMED": "host_power_cancelled",
    "CANCEL-FAILED": "host_power_cancelled",
    "REFUSED": "host_power_refused",
    "UNREACHABLE": "host_power_unreachable",
}


def _power_path(action_id):
    return os.path.join(POWER_ACTIONS_DIR, action_id + ".json")


def save_power_action(rec):
    """Persist a power action record with the same
    discipline as save_job: WRITE-VERIFY-RETRY to a temp
    file, atomic swap, verify at the final path. Raises
    IOError when no attempt lands, leaving any prior record
    standing."""
    payload = json.dumps(rec, indent=2, sort_keys=True).encode(
        "utf-8")
    os.makedirs(POWER_ACTIONS_DIR, exist_ok=True)
    final = _power_path(rec["id"])
    tmps = []
    try:
        for i in range(8):
            tmp = os.path.join(
                POWER_ACTIONS_DIR, ".%s.%d.%d.%s.tmp"
                % (rec["id"], os.getpid(), i, uuid.uuid4().hex[:6]))
            tmps.append(tmp)
            if _write_verified_bytes(tmp, payload):
                try:
                    os.replace(tmp, final)
                except OSError:
                    pass
                else:
                    try:
                        with open(final, "rb") as f:
                            landed = f.read()
                    except OSError:
                        landed = None
                    if landed == payload:
                        _fsync_dir(POWER_ACTIONS_DIR)
                        return
            if i + 1 < 8:
                time.sleep(min(0.25 * (2 ** i), 8.0))
        raise IOError("save_power_action could not verify a "
                      "write for action %s" % rec["id"])
    finally:
        for t in tmps:
            try:
                os.unlink(t)
            except OSError:
                pass


def load_power_actions():
    out = []
    try:
        names = os.listdir(POWER_ACTIONS_DIR)
    except OSError:
        return out
    for name in sorted(names):
        if not name.endswith(".json"):
            continue
        try:
            with open(os.path.join(POWER_ACTIONS_DIR, name),
                      encoding="utf-8") as f:
                out.append(json.load(f))
        except (OSError, ValueError):
            continue
    out.sort(key=lambda a: a.get("created_at") or "")
    return out


def _open_power_actions(host=None):
    return [a for a in load_power_actions()
            if not a.get("verdict")
            and (host is None or a.get("host") == host)]


def _set_host_power(host, **kw):
    """Merge fields into the host liveness record's power
    section (FR-008). Values are taken as given — pass
    expected_return_by=None to clear it."""
    state = load_hosts_state()
    rec = _host_record(state, host)
    pw = rec.get("power")
    if not isinstance(pw, dict):
        pw = {"power_state": "UNKNOWN", "last_action": None,
              "expected_return_by": None}
        rec["power"] = pw
    pw.update(kw)
    save_hosts_state(state)
    return pw


def _power_last_action(rec, verdict=None):
    return {"id": rec["id"], "action": rec["action"],
            "requested_by": rec["requested_by"],
            "ts": rec.get("signaled_at") or rec["created_at"],
            "verdict": verdict}


POWER_SCHEDULED_FILE = "/run/systemd/shutdown/scheduled"


def _power_marker(text, name):
    """The value a marker line carries, or None when the
    marker is absent: 'POWER_SIGNAL_VERDICT OK' -> 'OK',
    'POWER_SIGNAL_DETAIL x y' -> 'x y'. Works on a job's
    harvested marker list joined back into text, or on a
    backchannel command's raw output."""
    if isinstance(text, (list, tuple)):
        text = "\n".join(str(x) for x in text)
    for ln in str(text or "").splitlines():
        ln = ln.strip()
        if ln == name:
            return ""
        if ln.startswith(name + " "):
            return ln[len(name) + 1:].strip()
    return None


def _linux_power_prelude():
    """The preamble every Linux power body starts with
    (spec 042 amendment, 2026-11-17): resolve the
    scheduled-shutdown file (a test seam may redirect it
    via POWER_SIGNAL_SCHEDULED_FILE) and refuse to run at
    all when sudo is absent — there is no unprivileged
    fallback, by design."""
    return (
        'SD=${POWER_SIGNAL_SCHEDULED_FILE:-%s}; '
        'if ! command -v sudo >/dev/null 2>&1; then '
        'echo "POWER_SIGNAL_VERDICT FAIL"; '
        'echo "POWER_SIGNAL_DETAIL sudo is not installed '
        'on this host — the privileged power route is '
        'unavailable and no unprivileged fallback is '
        'permitted (see gatekeeper/power-actions/'
        'sudoers-syncyard-power)"; exit 1; fi; '
        % POWER_SCHEDULED_FILE)


def _linux_signal_body(action, delay_s):
    """The Linux power signal body: ONE shell program whose
    exit code is its payload verdict (spec 042 amendment,
    2026-11-17, from field leg A).

    Field leg A's body ran `shutdown` as the unprivileged
    runner account; logind refused it ("Interactive
    authentication required"), nothing was scheduled, and
    the body's unconditional `exit 0` reported success
    anyway. The amended body therefore:
      - invokes ONLY through `sudo -n` — the scoped
        drop-in at gatekeeper/power-actions/
        sudoers-syncyard-power grants the runner account
        exactly these commands; a missing drop-in is a
        loud FAIL, never a silent fallback to the
        unprivileged call;
      - for a delayed action, verifies the shutdown was
        actually scheduled before claiming OK: systemd
        records a scheduled shutdown at
        /run/systemd/shutdown/scheduled with a MODE line
        naming the action;
      - prints POWER_SIGNAL_VERDICT / POWER_SIGNAL_DETAIL
        markers on every path and exits non-zero on every
        failure. There is no unconditional exit 0.
    An immediate (delay 0) action rides systemctl through
    the same privileged route; it has no scheduled state
    to inspect, so its OK claims only logind's acceptance
    — the record's closing verdict still comes from the
    host's observed state, as FR-005/FR-006 require."""
    if delay_s and delay_s > 0:
        mins = max(1, int(math.ceil(delay_s / 60.0)))
        flag = "-r" if action == "reboot" else "-h"
        mode = "reboot" if action == "reboot" else "poweroff"
        invoke = '/usr/sbin/shutdown %s +%d "%s"' % (
            flag, mins, POWER_SIGNAL_TEXT)
        verify = (
            'sleep 1; '
            'if [ -f "$SD" ] && grep -q "^MODE=%s" "$SD"; '
            'then echo "POWER_SIGNAL_VERDICT OK"; '
            'echo "POWER_SIGNAL_DETAIL scheduled shutdown '
            'verified at $SD: $(cat $SD | tr \'\\n\' \' \')"; '
            'exit 0; fi; '
            'echo "POWER_SIGNAL_VERDICT FAIL"; '
            'echo "POWER_SIGNAL_DETAIL shutdown accepted '
            '(rc=0) but no scheduled state with MODE=%s at '
            '$SD — the signal did not take"; exit 1'
            % (mode, mode))
    else:
        verb = "reboot" if action == "reboot" else "poweroff"
        invoke = "/usr/bin/systemctl %s" % verb
        verify = (
            'echo "POWER_SIGNAL_VERDICT OK"; '
            'echo "POWER_SIGNAL_DETAIL immediate %s accepted '
            'via the privileged route (sudo -n %s, rc=0); '
            'an immediate action has no scheduled state to '
            'inspect — the closing verdict comes from '
            'observed host state"; exit 0' % (verb, invoke))
    label = invoke.replace('"', "")
    return (
        _linux_power_prelude()
        + ('out=$(sudo -n %s 2>&1); rc=$?; '
           'if [ $rc -ne 0 ]; then '
           'echo "POWER_SIGNAL_VERDICT FAIL"; '
           'echo "POWER_SIGNAL_DETAIL sudo -n %s refused '
           '(rc=$rc): $out"; exit 1; fi; ' % (invoke, label))
        + verify)


def _linux_abort_body():
    """The Linux abort body, through the same privileged
    route as the signal (spec 042 amendment, 2026-11-17):
    cancel with `sudo -n /usr/sbin/shutdown -c`, then prove
    the cancellation — no scheduled state may still stand.
    Same marker + exit discipline as the signal body. The
    cancel VERDICT still settles from observed host state
    (FR-006); this body only proves the abort itself."""
    return (
        _linux_power_prelude()
        + ('out=$(sudo -n /usr/sbin/shutdown -c 2>&1); '
           'rc=$?; '
           'if [ $rc -ne 0 ]; then '
           'echo "POWER_SIGNAL_VERDICT FAIL"; '
           'echo "POWER_SIGNAL_DETAIL sudo -n '
           '/usr/sbin/shutdown -c refused (rc=$rc): $out"; '
           'exit 1; fi; '
           'if [ -f "$SD" ]; then '
           'echo "POWER_SIGNAL_VERDICT FAIL"; '
           'echo "POWER_SIGNAL_DETAIL abort accepted '
           '(rc=0) but a scheduled shutdown still stands '
           'at $SD — the cancel did not take"; exit 1; fi; '
           'echo "POWER_SIGNAL_VERDICT OK"; '
           'echo "POWER_SIGNAL_DETAIL abort verified: no '
           'scheduled shutdown stands at $SD"; exit 0'))


def _power_body(host, action, delay_s):
    """The OS command body for a power signal, or None
    when the host's OS takes no initiated power action
    (macOS, FR-001). Windows/WSL2 ride shutdown.exe exactly
    as `gk reboot` sends it; Linux rides the privileged,
    self-verifying body from _linux_signal_body (spec 042
    amendment, 2026-11-17)."""
    os_ = HOST_TYPE.get(host)
    if os_ in ("windows", "wsl2"):
        verb = "/r" if action == "reboot" else "/s"
        return ("/mnt/c/Windows/System32/shutdown.exe %s /t %d "
                "/c \"%s\"" % (verb, int(delay_s),
                               POWER_SIGNAL_TEXT))
    if os_ == "linux":
        return _linux_signal_body(action, delay_s)
    return None


def _power_abort_body(host):
    """The OS abort body for an in-grace action, or None
    when the OS has none reachable this way."""
    os_ = HOST_TYPE.get(host)
    if os_ in ("windows", "wsl2"):
        return "/mnt/c/Windows/System32/shutdown.exe /a"
    if os_ == "linux":
        return _linux_abort_body()
    return None


def _power_signal(host, rec, route):
    """Send the action's signal over a proven route.
    Returns (ok, detail, job_key). The two transports are
    spec 011's, unchanged: a backchannel command, or a
    maintenance job through the existing submit machinery
    (hold-exempt under the gk-power- key prefix).

    ok is True only when the signal's payload verdict is
    already known good: the backchannel route runs the body
    synchronously, and with the amended Linux body its exit
    code IS the body's own verdict (a FAIL marker in the
    output trumps even a clean exit). ok is False when the
    send itself failed. ok is None when a maintenance job
    was queued and the payload verdict is still owed —
    queueing is transport, not a verdict (spec 020; spec
    042 amendment, 2026-11-17: field leg A's record called
    a merely-queued job signal-ok while the host had
    refused the signal). power_pass folds the harvested
    verdict in via _power_signal_settle."""
    body = _power_body(host, rec["action"], rec["delay_s"])
    if body is None:
        return False, "no initiated power action for this host OS", None
    if route == "backchannel":
        bc = _bc_client_path()
        if bc is None:
            return False, "backchannel client (bc.py) not found", None
        rc, out, err = run_cmd([sys.executable, bc, "send",
                                "--cmd", body], timeout=120)
        verdict = _power_marker(out, "POWER_SIGNAL_VERDICT")
        detail = _power_marker(out, "POWER_SIGNAL_DETAIL")
        if verdict == "FAIL":
            return False, "signal payload verdict FAIL: %s" % (
                detail or (err or out or "").strip()[:200]), None
        if rc != 0:
            return False, "bc send rc=%d: %s" % (
                rc, (err or out or "").strip()[:200]), None
        return True, detail or "backchannel send ok", None
    lanes = _host_lanes(host)
    if not lanes:
        return False, "no lane is configured for this host", None
    os_ = HOST_TYPE.get(host)
    if os_ == "linux":
        workflow = "linux.yml"
        script_name = "power-signal-%s.sh" % host
        # No trailing exit 0: the body's own exit code is
        # the payload verdict (amendment, 2026-11-17).
        script = "#!/bin/sh\n%s\n" % body
    else:
        workflow = "run.yml"
        script_name = "power-signal-%s.ps1" % host
        exe = body.replace("/mnt/c/Windows/System32/", "")
        script = "%s; exit 0\n" % exe
    script_path = os.path.join(BASE, script_name)
    try:
        _write_text_file(script_path, script)
    except (IOError, OSError) as exc:
        return False, "could not write the signal script (%s)" % exc, None
    key = "%s%s-%s-%s" % (POWER_KEY_PREFIX, host, rec["action"],
                          now_dt().strftime("%Y%m%dT%H%M%SZ"))
    sub_args = types.SimpleNamespace(
        key=key,
        program="syncyard", workflow=workflow, lane=lanes[0],
        script=script_path, grab_path=None, cwd=None, image=None,
        mounts=None, expected_min=1.0, maintenance=True,
        notify_chat=None)
    rc = cmd_submit(sub_args)
    if rc != 0:
        return False, "signal job not accepted (submit rc=%d)" % rc, None
    return None, ("signal job queued via %s — payload verdict "
                  "pending harvest" % workflow), key


def _power_abort_signal(host, rec):
    """Send the OS abort for an in-grace action over the
    route the action itself signaled on. Returns
    (ok, detail, job_key) with _power_signal's semantics:
    True only on a payload verdict known good at send time
    (the synchronous backchannel route), False on a failed
    send, None when a maintenance job was queued and the
    abort's payload verdict is still owed."""
    body = _power_abort_body(host)
    if body is None:
        return False, "no abort body for this host OS", None
    route = (rec.get("signal") or {}).get("route")
    if route == "backchannel":
        bc = _bc_client_path()
        if bc is None:
            return False, "backchannel client (bc.py) not found", None
        rc, out, err = run_cmd([sys.executable, bc, "send",
                                "--cmd", body], timeout=120)
        verdict = _power_marker(out, "POWER_SIGNAL_VERDICT")
        detail = _power_marker(out, "POWER_SIGNAL_DETAIL")
        if verdict == "FAIL":
            return False, "abort payload verdict FAIL: %s" % (
                detail or (err or out or "").strip()[:200]), None
        if rc != 0:
            return False, "bc send rc=%d: %s" % (
                rc, (err or out or "").strip()[:200]), None
        return True, detail or "backchannel abort sent", None
    lanes = _host_lanes(host)
    if not lanes:
        return False, "no lane is configured for this host", None
    os_ = HOST_TYPE.get(host)
    if os_ == "linux":
        workflow = "linux.yml"
        script_name = "power-abort-%s.sh" % host
        # No trailing exit 0, as in _power_signal.
        script = "#!/bin/sh\n%s\n" % body
    else:
        workflow = "run.yml"
        script_name = "power-abort-%s.ps1" % host
        script = "%s; exit 0\n" % body.replace(
            "/mnt/c/Windows/System32/", "")
    script_path = os.path.join(BASE, script_name)
    try:
        _write_text_file(script_path, script)
    except (IOError, OSError) as exc:
        return False, "could not write the abort script (%s)" % exc, None
    key = "%s%s-abort-%s" % (POWER_KEY_PREFIX, host,
                             now_dt().strftime("%Y%m%dT%H%M%SZ"))
    sub_args = types.SimpleNamespace(
        key=key,
        program="syncyard", workflow=workflow, lane=lanes[0],
        script=script_path, grab_path=None, cwd=None, image=None,
        mounts=None, expected_min=1.0, maintenance=True,
        notify_chat=None)
    rc = cmd_submit(sub_args)
    if rc != 0:
        return False, "abort job not accepted (submit rc=%d)" % rc, None
    return None, ("abort job queued via %s — payload verdict "
                  "pending harvest" % workflow), key


def _power_host_back(host, since_iso):
    """(back, evidence): the host proves itself back with
    evidence NEWER than `since_iso` — a heartbeat stamp
    after it, or one of the host's runners online. This is
    the FR-005 interim identity (fresh heartbeat + runner
    state); records closed on it say so, and the spec 011
    T014 handshake replaces the standard when it lands."""
    state = load_hosts_state()
    rec = state.get(host) or {}
    hb_ts = rec.get("last_heartbeat_ts")
    if hb_ts and since_iso and hb_ts > since_iso:
        return True, "heartbeat %s" % hb_ts
    data, err = gh_json(["api", "repos/%s/actions/runners" % REPO])
    if not err and isinstance(data, dict):
        for r in data.get("runners") or []:
            if str(r.get("name") or "").startswith(host) \
                    and r.get("status") == "online":
                return True, "runner %s online" % r.get("name")
    return False, "no heartbeat or runner evidence"


def _power_close(rec, verdict, detail=None):
    """Close an action record with its payload verdict:
    stamp it, ledger the verdict's event from FR-007's
    vocabulary, and carry the verdict onto the host's
    power section. Returns the record."""
    rec["verdict"] = verdict
    rec["verdict_ts"] = now_iso()
    if detail:
        rec["verdict_detail"] = detail
    save_power_action(rec)
    ev = _POWER_CLOSE_EVENTS.get(verdict)
    if ev:
        ledger(ev, host=rec["host"], action=rec["action"],
               record_id=rec["id"], verdict=verdict,
               requested_by=rec["requested_by"])
    state = {"VERIFIED": "UP", "VERIFIED-LATE": "UP",
             "CANCELLED-CONFIRMED": "UP",
             "RETURN-MISSED": "RETURN-MISSED",
             "CANCEL-FAILED": "DOWN"}.get(verdict)
    kw = {}
    if state:
        kw["power_state"] = state
    hrec = load_hosts_state().get(rec["host"]) or {}
    if (hrec.get("power") or {}).get("last_action", {}) \
            and hrec["power"]["last_action"].get("id") == rec["id"]:
        kw["last_action"] = _power_last_action(rec, verdict)
        if verdict in ("VERIFIED", "VERIFIED-LATE",
                       "CANCELLED-CONFIRMED"):
            kw["expected_return_by"] = None
    if kw:
        _set_host_power(rec["host"], **kw)
    hlog("POWER VERDICT host=%s action=%s verdict=%s record=%s"
         % (rec["host"], rec["action"], verdict, rec["id"]))
    return rec


def _power_job_by_key(jobs, key):
    if not key:
        return None
    return next((j for j in jobs if j.get("key") == key), None)


def _signal_markers(job):
    """(verdict, detail) from a settled signal/abort job's
    harvested POWER_SIGNAL_* markers."""
    verdict = _power_marker(job.get("markers"),
                            "POWER_SIGNAL_VERDICT")
    detail = _power_marker(job.get("markers"),
                           "POWER_SIGNAL_DETAIL")
    return verdict, detail


def _power_signal_settle(rec, jobs):
    """Fold a settled Linux signal job's harvested payload
    verdict into its action record (spec 042 amendment,
    2026-11-17). Returns True when the record changed.

    signal.ok starts None (queued — no verdict yet) and is
    set ONLY from the job's POWER_SIGNAL_VERDICT marker:
    OK confirms it and host-state settling proceeds; FAIL
    closes the action UNVERIFIED with the payload's own
    detail, immediately — the fleet must not wait out a
    return window for a reboot the host already refused.
    A job that concluded success WITHOUT the marker is
    equally unproven (the amended body prints the marker
    before it may exit 0) and closes UNVERIFIED. A job
    that died with its host — an immediate action's runner
    is killed by the very reboot it fired — carries no
    marker and no success conclusion; that shape is left
    to the observed-state settling, which owns it. The
    closing-verdict discipline is unchanged: VERIFIED
    still requires observed silence, then fresh identity."""
    sig = rec.get("signal") or {}
    if sig.get("verdict") is not None or not sig.get("job_key"):
        return False
    if HOST_TYPE.get(rec["host"]) != "linux":
        return False
    job = _power_job_by_key(jobs, sig["job_key"])
    if job is None or job.get("state") != "completed":
        return False
    verdict, detail = _signal_markers(job)
    if verdict == "OK":
        sig["ok"] = True
        sig["verdict"] = "OK"
        if detail:
            sig["payload_detail"] = detail
        save_power_action(rec)
        return True
    if verdict == "FAIL":
        sig["ok"] = False
        sig["verdict"] = "FAIL"
        if detail:
            sig["payload_detail"] = detail
        save_power_action(rec)
        _power_close(rec, "UNVERIFIED",
                     "signal payload verdict FAIL: %s"
                     % (detail or "no detail marker"))
        _set_host_power(rec["host"], power_state="UP")
        return True
    if job.get("run_conclusion") == "success":
        sig["ok"] = False
        sig["verdict"] = "MISSING"
        save_power_action(rec)
        _power_close(rec, "UNVERIFIED",
                     "signal job concluded success without a "
                     "POWER_SIGNAL_VERDICT marker — the "
                     "signal is unproven")
        _set_host_power(rec["host"], power_state="UP")
        return True
    return False


def _power_abort_settle(rec, jobs):
    """Record a settled Linux abort job's payload verdict
    on the record's cancel section (spec 042 amendment,
    2026-11-17). Informational only: FR-006 settles the
    cancel verdict from observed host state, never from
    the abort's exit — this keeps the record honest about
    what the abort itself reported."""
    c = rec.get("cancel") or {}
    if c.get("abort_verdict") is not None \
            or not c.get("abort_job_key"):
        return False
    if HOST_TYPE.get(rec["host"]) != "linux":
        return False
    job = _power_job_by_key(jobs, c["abort_job_key"])
    if job is None or job.get("state") != "completed":
        return False
    verdict, detail = _signal_markers(job)
    c["abort_verdict"] = verdict if verdict is not None \
        else "MISSING"
    if detail:
        c["abort_payload_detail"] = detail
    save_power_action(rec)
    return True


def _power_execute(rec, jobs):
    """The accept path for one action record, shared by
    `gk power` (immediate) and power_pass (a due scheduled
    action): route proof, drain / active-job accounting,
    the expected state and the going-down record — both
    BEFORE any signal — then the signal itself. Returns
    (outcome, rc): signaled / refused / unreachable /
    signal-failed."""
    host = rec["host"]
    if jobs is None:
        jobs = load_jobs()
    route, _proof = _reboot_route(host)
    if route is None:
        ledger("host_power_requested", host=host, action=rec["action"],
               requested_by=rec["requested_by"], route=None,
               delay_s=rec["delay_s"])
        _power_close(rec, "UNREACHABLE",
                     "no live route proves the host (heartbeat "
                     "stale and no runner online for it)")
        return "unreachable", 4
    rec["route"] = route
    active = _host_active_jobs(host, jobs)
    accounting = [j["id"] for j in active]
    if rec.get("drain_requested"):
        d = _drain_host(host, rec["requested_by"], jobs=jobs)
        rec["drain"] = {
            "verdict": "clean" if d["clean"] else "interrupting",
            "checkpointed": d["checkpointed"],
            "finished": d["finished"], "ended": d["ended"],
            "uncheckpointed": d["uncheckpointed"],
            "waiting": [j["id"] for j in d["queued"]]}
        accounting = list(d["uncheckpointed"])
        if accounting and not rec.get("override"):
            save_power_action(rec)
            ledger("host_power_requested", host=host,
                   action=rec["action"],
                   requested_by=rec["requested_by"], route=route,
                   delay_s=rec["delay_s"])
            _power_close(rec, "REFUSED",
                         "drain left job(s) uncheckpointed: %s"
                         % ", ".join(accounting))
            return "refused", 3
    elif accounting and not rec.get("override"):
        ledger("host_power_requested", host=host,
               action=rec["action"],
               requested_by=rec["requested_by"], route=route,
               delay_s=rec["delay_s"])
        _power_close(rec, "REFUSED",
                     "active job(s) on the host: %s"
                     % ", ".join(accounting))
        return "refused", 3
    ledger("host_power_requested", host=host, action=rec["action"],
           requested_by=rec["requested_by"], route=route,
           delay_s=rec["delay_s"],
           override=bool(rec.get("override")))
    ts = now_iso()
    # The expected state lands BEFORE any signal (FR-002):
    # a poweroff's DOWN-BY-ACTION is what keeps the sweep
    # from reading the planned down as an incident.
    if rec["action"] == "poweroff":
        _set_host_power(host, power_state="DOWN-BY-ACTION",
                        last_action=_power_last_action(rec))
        rec["expected_state_set_at"] = ts
    # The going-down record, before the signal (FR-003),
    # through spec 011's ingest unchanged.
    gd = {"host": host, "ts": ts,
          "trigger": "remote-poweroff" if rec["action"] == "poweroff"
                     else "remote-reboot",
          "active_run_ids": [j["run_id"] for j in active
                             if j.get("run_id")],
          "supervised": [],
          "uncheckpointed": accounting}
    ingest_going_down(gd, jobs=jobs)
    rec["going_down"] = {"host": host, "ts": ts}
    save_power_action(rec)
    ok, detail, job_key = _power_signal(host, rec, route)
    rec["signal"] = {"route": route, "ok": ok, "detail": detail,
                    "ts": now_iso(), "job_key": job_key,
                    "verdict": "OK" if ok is True else None}
    if ok is False:
        _power_close(rec, "UNVERIFIED",
                     "signal failed: %s" % detail)
        return "signal-failed", 1
    rec["state"] = "SIGNALED"
    rec["signaled_at"] = rec["signal"]["ts"]
    fire = parse_iso(rec["signaled_at"]) \
        + timedelta(seconds=rec["delay_s"])
    rec["fire_at"] = fire.strftime("%Y-%m-%dT%H:%M:%SZ")
    if rec["action"] == "reboot":
        back_by = fire + timedelta(seconds=POWER_RETURN_WINDOW_S)
        rec["expected_return_by"] = back_by.strftime(
            "%Y-%m-%dT%H:%M:%SZ")
        _set_host_power(host, power_state="REBOOTING",
                        last_action=_power_last_action(rec),
                        expected_return_by=rec["expected_return_by"])
    save_power_action(rec)
    ledger("host_power_signaled", host=host, action=rec["action"],
           record_id=rec["id"], route=route, delay_s=rec["delay_s"])
    hlog("POWER SIGNALED host=%s action=%s route=%s record=%s"
         % (host, rec["action"], route, rec["id"]))
    return "signaled", 0


def cmd_power(args):
    host = args.host
    action = args.action
    if action == "cancel":
        return _power_cancel(args)
    if host not in _CFG["hosts"]:
        print("ERROR: unknown host '%s' (config hosts: %s)"
              % (host, ", ".join(sorted(_CFG["hosts"]))))
        return 2
    if not args.requested_by:
        print("ERROR: --requested-by is required (the chat "
              "requesting the action is part of its audit "
              "record)")
        return 2
    at = None
    if getattr(args, "at", None):
        at = parse_iso(args.at)
        if at is None:
            print("ERROR: --at must be an ISO timestamp "
                  "(e.g. 2026-11-18T03:00:00Z)")
            return 2
    delay = REBOOT_GRACE_S if args.delay is None \
        else max(0, int(args.delay))
    rec = {"id": new_job_id("power-%s-%s" % (action, host)),
           "host": host, "action": action,
           "requested_by": args.requested_by,
           "confirmer": getattr(args, "confirm", None)
           if action == "poweroff" else None,
           "override": ({"force": True,
                         "reason": args.override_reason}
                        if args.force else None),
           "drain_requested": bool(getattr(args, "drain", False)),
           "state": "OPEN", "created_at": now_iso(),
           "scheduled_for": at.strftime("%Y-%m-%dT%H:%M:%SZ")
           if at else None,
           "delay_s": delay, "route": None, "drain": None,
           "going_down": None, "signal": None,
           "signaled_at": None, "fire_at": None,
           "expected_return_by": None, "down_since": None,
           "observed_down_at": None,
           "cancel": None, "cancel_attempts": [],
           "identity": None, "verdict": None, "verdict_ts": None}
    save_power_action(rec)
    # The gates. Each refusal closes the record REFUSED —
    # the audit record is the point of the verb family.
    if HOST_OFF_FLEET.get(host):
        _power_close(rec, "REFUSED",
                     "host is off-fleet (FR-016): no power verbs")
        print("POWER REFUSED host=%s — off-fleet hosts take "
              "no power verbs (FR-016)" % host)
        return 3
    if _power_body(host, action, delay) is None:
        _power_close(rec, "REFUSED",
                     "macOS takes no initiated power action in "
                     "this spec (designed, not built)")
        print("POWER REFUSED host=%s — no initiated power "
              "action for macOS in this spec" % host)
        return 3
    if action == "poweroff" and args.confirm != host:
        _power_close(rec, "REFUSED",
                     "poweroff requires --confirm %s (the host "
                     "name, repeated)" % host)
        print("POWER REFUSED host=%s action=poweroff — "
              "--confirm must repeat the host name" % host)
        return 3
    if args.force and not (args.override_reason
                           and args.override_reason.strip()):
        _power_close(rec, "REFUSED",
                     "--force requires --override-reason")
        print("POWER REFUSED host=%s — --force requires "
              "--override-reason <text>" % host)
        return 3
    if at is not None and at > now_dt():
        rec["state"] = "SCHEDULED"
        save_power_action(rec)
        ledger("host_power_requested", host=host, action=action,
               requested_by=args.requested_by, route=None,
               delay_s=delay, scheduled_for=rec["scheduled_for"])
        print("POWER SCHEDULED host=%s action=%s at=%s "
              "record=%s — route and drain accounting are "
              "re-proven at fire time"
              % (host, action, rec["scheduled_for"], rec["id"]))
        return 0
    outcome, rc = _power_execute(rec, None)
    if outcome == "signaled":
        print("POWER SIGNALED host=%s action=%s route=%s "
              "delay_s=%s record=%s — the closing verdict "
              "comes from the host's observed state, never "
              "from the signal"
              % (host, action, rec["route"], delay, rec["id"]))
    elif outcome == "refused":
        print("POWER REFUSED host=%s action=%s — %s "
              "(record %s)" % (host, action,
                                rec.get("verdict_detail"),
                                rec["id"]))
    elif outcome == "unreachable":
        print("POWER UNREACHABLE host=%s action=%s — no live "
              "route proves the host (record %s)"
              % (host, action, rec["id"]))
    else:
        print("POWER SIGNAL FAILED host=%s action=%s — %s "
              "(record %s)" % (host, action,
                                rec.get("verdict_detail"),
                                rec["id"]))
    return rc


def _power_cancel(args):
    """`gk power --action cancel`: withdraw a scheduled
    action outright, or send the OS abort for an in-grace
    one. The verdict is settled later, from observed host
    state at the fire time (power_pass) — never from the
    abort's exit code (FR-006)."""
    host = args.host
    if host not in _CFG["hosts"]:
        print("ERROR: unknown host '%s' (config hosts: %s)"
              % (host, ", ".join(sorted(_CFG["hosts"]))))
        return 2
    if not args.requested_by:
        print("ERROR: --requested-by is required")
        return 2
    open_recs = _open_power_actions(host)
    rec = None
    if getattr(args, "id", None):
        rec = next((a for a in open_recs
                    if a["id"] == args.id), None)
        if rec is None:
            print("POWER CANCEL host=%s — no open power action "
                  "with id %s" % (host, args.id))
            return 1
    elif len(open_recs) == 1:
        rec = open_recs[0]
    elif not open_recs:
        print("POWER CANCEL host=%s — no open power action"
              % host)
        return 0
    else:
        print("POWER CANCEL host=%s — %d open power actions; "
              "name one with --id: %s"
              % (host, len(open_recs),
                 ", ".join(a["id"] for a in open_recs)))
        return 2
    if rec["state"] == "SCHEDULED":
        rec["cancel"] = {"by": args.requested_by, "ts": now_iso(),
                         "how": "withdrawn before signal"}
        _power_close(rec, "CANCELLED-CONFIRMED",
                     "scheduled action withdrawn before any "
                     "signal was sent")
        print("POWER CANCELLED host=%s action=%s record=%s — "
              "withdrawn before signal"
              % (host, rec["action"], rec["id"]))
        return 0
    if rec["state"] == "CANCELLING":
        print("POWER CANCEL host=%s record=%s — a cancel is "
              "already in flight; its verdict settles from "
              "observed state at the fire time"
              % (host, rec["id"]))
        return 0
    fire = parse_iso(rec.get("fire_at") or "")
    if fire is not None and now_dt() >= fire:
        rec.setdefault("cancel_attempts", []).append(
            {"by": args.requested_by, "ts": now_iso(),
             "result": "not-cancellable: already fired"})
        save_power_action(rec)
        print("POWER NOT-CANCELLABLE host=%s record=%s — the "
              "action already fired at %s; there is nothing "
              "to withdraw" % (host, rec["id"], rec["fire_at"]))
        return 1
    if not rec["delay_s"]:
        rec.setdefault("cancel_attempts", []).append(
            {"by": args.requested_by, "ts": now_iso(),
             "result": "not-cancellable: immediate signal, no "
                       "abort handle"})
        save_power_action(rec)
        print("POWER NOT-CANCELLABLE host=%s record=%s — the "
              "signal was immediate and carries no abort "
              "handle" % (host, rec["id"]))
        return 1
    ok, detail, job_key = _power_abort_signal(host, rec)
    rec["cancel"] = {"by": args.requested_by, "ts": now_iso(),
                     "abort_ok": ok, "abort_detail": detail,
                     "abort_job_key": job_key,
                     "abort_verdict": None}
    rec["state"] = "CANCELLING"
    save_power_action(rec)
    print("POWER CANCEL SENT host=%s record=%s abort=%s — "
          "the verdict settles from the host's observed "
          "state at the fire time (%s), never from the "
          "abort's exit code"
          % (host, rec["id"], detail, rec["fire_at"]))
    return 0


def power_pass(jobs=None):
    """Settle open power actions from observed host state
    (FR-002 / FR-005 / FR-006), and fire due scheduled
    ones. Runs inside the sweep, contained by the caller.
    Returns the number of actions that changed state."""
    if jobs is None:
        jobs = load_jobs()
    settled = 0
    now = now_dt()
    for rec in load_power_actions():
        host = rec["host"]
        if rec.get("verdict"):
            # A RETURN-MISSED reboot whose host later proves
            # itself back amends to VERIFIED-LATE, both
            # timestamps standing (FR-005).
            if rec["verdict"] == "RETURN-MISSED" \
                    and rec["action"] == "reboot":
                back, ev = _power_host_back(
                    host, rec.get("signaled_at"))
                if back:
                    rec["identity"] = (
                        "%s — interim identity (fresh heartbeat "
                        "+ runner state; the spec 011 T014 "
                        "handshake is unbuilt)" % ev)
                    rec["verdict"] = "VERIFIED-LATE"
                    rec["verdict_ts"] = now_iso()
                    save_power_action(rec)
                    ledger("host_power_verified", host=host,
                           action="reboot", record_id=rec["id"],
                           verdict="VERIFIED-LATE", late=True)
                    _set_host_power(
                        host, power_state="UP",
                        last_action=_power_last_action(
                            rec, "VERIFIED-LATE"),
                        expected_return_by=None)
                    settled += 1
            continue
        if rec["state"] == "SCHEDULED":
            due = parse_iso(rec.get("scheduled_for") or "")
            if due is not None and now >= due:
                _power_execute(rec, jobs)
                settled += 1
            continue
        if rec["state"] == "CANCELLING":
            if _power_abort_settle(rec, jobs):
                settled += 1
            fire = parse_iso(rec.get("fire_at") or "")
            if fire is not None and now >= fire:
                back, ev = _power_host_back(
                    host, rec.get("signaled_at"))
                if back:
                    _power_close(
                        rec, "CANCELLED-CONFIRMED",
                        "host observed up past the fire time "
                        "(%s)" % ev)
                else:
                    _power_close(
                        rec, "CANCEL-FAILED",
                        "host went down anyway — observed "
                        "down at the fire time (%s)" % ev)
                settled += 1
            continue
        if rec["state"] != "SIGNALED":
            continue
        if _power_signal_settle(rec, jobs):
            settled += 1
            if rec.get("verdict"):
                continue
        fire = parse_iso(rec.get("fire_at") or "")
        if rec["action"] == "reboot":
            if fire is None or now < fire:
                continue
            back, ev = _power_host_back(host,
                                        rec.get("signaled_at"))
            if not back and not rec.get("observed_down_at"):
                # First observed silence after firing. A
                # return is only a return when the host was
                # observed down first — a host that never
                # went down proves nothing by being up.
                rec["observed_down_at"] = now_iso()
                save_power_action(rec)
            expired = bool(rec.get("expected_return_by")
                           and now > parse_iso(
                               rec["expected_return_by"]))
            if back and rec.get("observed_down_at"):
                rec["identity"] = (
                    "%s — interim identity (fresh heartbeat + "
                    "runner state; the spec 011 T014 handshake "
                    "is unbuilt)" % ev)
                save_power_action(rec)
                _power_close(rec, "VERIFIED",
                             "host went down (observed %s) and "
                             "proved itself back: %s"
                             % (rec["observed_down_at"], ev))
                settled += 1
            elif expired and not back:
                _power_close(
                    rec, "RETURN-MISSED",
                    "expected-return window (%ss) expired "
                    "with the host observed down and no "
                    "return" % POWER_RETURN_WINDOW_S)
                open_downtime(
                    host, "power-action:%s" % rec["id"],
                    evidence={"open_action": rec}, jobs=jobs)
                settled += 1
            elif expired and back:
                _power_close(
                    rec, "UNVERIFIED",
                    "host never went down inside the return "
                    "window — the reboot did not take")
                _set_host_power(host, power_state="UP")
                settled += 1
        elif rec["action"] == "poweroff":
            if fire is None or now < fire:
                continue
            back, ev = _power_host_back(host,
                                        rec.get("signaled_at"))
            if back:
                if rec.get("down_since"):
                    _power_close(
                        rec, "UNVERIFIED",
                        "host returned during the confirm "
                        "window (%s) — the poweroff did not "
                        "hold it down" % ev)
                    _set_host_power(host, power_state="UP")
                    settled += 1
                elif (now - fire).total_seconds() \
                        > POWER_CONFIRM_DOWN_S:
                    _power_close(
                        rec, "UNVERIFIED",
                        "host still up %ss after the poweroff "
                        "fired — it never went down"
                        % POWER_CONFIRM_DOWN_S)
                    _set_host_power(host, power_state="UP")
                    settled += 1
            else:
                if not rec.get("down_since"):
                    rec["down_since"] = now_iso()
                    save_power_action(rec)
                elif (now - parse_iso(rec["down_since"])) \
                        .total_seconds() >= POWER_CONFIRM_DOWN_S:
                    _power_close(
                        rec, "CONFIRMED-DOWN",
                        "heartbeat and runners silent for "
                        "the full %ss confirmation window"
                        % POWER_CONFIRM_DOWN_S)
                    settled += 1
    return settled


# --- Wake-on-LAN (spec 042, FR-010) -----------------------------------------
#
# A host may carry a `wol` config block {mac, via,
# enabled}: the `via` host — a fleet host resident on the
# target's LAN — sends the magic packet. A wake is an
# ATTEMPT: its verdict is only ever the target's
# subsequent boot-back identity, never the send. The host
# record keeps the standing distinct: CONFIGURED (a block
# exists, never yet proven), PROVEN (a wake was followed
# by the host's observed return), FAILED (a first attempt
# was made and the host never returned inside the
# incident — recorded, never silently retried as if
# unconfigured). Owner ruling D2: fixed wired hosts only;
# roaming hosts are wake-free by design even if a block is
# written for one, and macOS has no wake step at all.

def _wol_block(host):
    if HOST_ROAMING.get(host) or HOST_TYPE.get(host) == "macos":
        return None
    block = HOST_WOL.get(host)
    if not block or not block.get("enabled"):
        return None
    return block


def _wol_stored(host):
    state = load_hosts_state()
    return (state.get(host) or {}).get("wol")


def _set_wol(host, **kw):
    state = load_hosts_state()
    rec = _host_record(state, host)
    w = rec.get("wol")
    if not isinstance(w, dict):
        w = {"state": "CONFIGURED", "attempts": [],
             "proven_at": None, "failed_at": None}
        rec["wol"] = w
    w.update(kw)
    save_hosts_state(state)
    return w


def wol_standing(host):
    """CONFIGURED / PROVEN / FAILED / NOT-CONFIGURED for
    one host, from its config block and its record."""
    if _wol_block(host) is None:
        return "NOT-CONFIGURED"
    stored = _wol_stored(host)
    if stored and stored.get("state"):
        return stored["state"]
    return "CONFIGURED"


def _wol_send(host, block):
    """Execute the send on the `via` host: a maintenance
    job on the sender's own lane running a small python
    sender (stdlib sockets — no wakeonlan dependency on
    the sender). (ok, detail). Slice 2 ships the module
    and its fixtures; live sends happen only when the
    ladder or an operator runs it against a real incident
    (the Phase 6 field legs)."""
    via = block["via"]
    if HOST_TYPE.get(via) != "linux":
        return False, ("via host %s is not a Linux host — "
                       "the sender build covers Linux senders"
                       % via)
    lanes = _host_lanes(via)
    if not lanes:
        return False, "via host %s has no lane" % via
    mac = block["mac"]
    script_name = "wol-send-%s.sh" % host
    script_path = os.path.join(BASE, script_name)
    script = (
        "#!/bin/sh\n"
        "python3 - @MAC@ <<'PYEOF'\n"
        "import socket, sys\n"
        "mac = sys.argv[1].replace(':', '')\n"
        "pkt = b'\\xff' * 6 + bytes.fromhex(mac) * 16\n"
        "s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n"
        "s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)\n"
        "for _ in range(3):\n"
        "    s.sendto(pkt, ('255.255.255.255', 9))\n"
        "print('WOL_SENT mac=%s bytes=%d' % (sys.argv[1], len(pkt)))\n"
        "PYEOF\n").replace("@MAC@", mac)
    try:
        _write_text_file(script_path, script)
    except (IOError, OSError) as exc:
        return False, "could not write the sender script (%s)" % exc
    sub_args = types.SimpleNamespace(
        key="gk-wol-%s-%s" % (host,
                              now_dt().strftime("%Y%m%dT%H%M%SZ")),
        program="syncyard", workflow="linux.yml", lane=lanes[0],
        script=script_path, grab_path=None, cwd=None, image=None,
        mounts=None, expected_min=1.0, maintenance=True,
        notify_chat=None)
    rc = cmd_submit(sub_args)
    if rc != 0:
        return False, "sender job not accepted (submit rc=%d)" % rc
    return True, "sender job queued on %s" % via


def wol_attempt(host):
    """One wake attempt for `host`. Returns (outcome,
    detail): WOL-SENT, WOL-SEND-FAILED, or
    WOL-NOT-CONFIGURED (no block, disabled, macOS, or a
    roaming host — the ladder records it and moves on).
    Every real attempt is logged with sender, target, and
    time, on the ledger and the host record."""
    block = _wol_block(host)
    if block is None:
        return "WOL-NOT-CONFIGURED", (
            "no enabled wol block for %s (or the host is "
            "excepted)" % host)
    ok, detail = _wol_send(host, block)
    w = _set_wol(host)
    w.setdefault("attempts", []).append(
        {"ts": now_iso(), "sender": block["via"], "ok": ok,
         "detail": detail})
    _set_wol(host, attempts=w["attempts"])
    ledger("wol_attempt", host=host, via=block["via"],
           mac=block["mac"], ok=ok)
    hlog("WOL ATTEMPT host=%s via=%s ok=%s"
         % (host, block["via"], ok))
    return ("WOL-SENT" if ok else "WOL-SEND-FAILED"), detail


def wol_note_return(host):
    """The host returned after a wake attempt: a
    CONFIGURED standing becomes PROVEN, with the time.
    Called from the downtime close paths — the return is
    the proof, per FR-010."""
    stored = _wol_stored(host)
    if stored and stored.get("state") == "CONFIGURED" \
            and stored.get("attempts"):
        _set_wol(host, state="PROVEN", proven_at=now_iso())
        ledger("wol_proven", host=host, proven_at=now_iso())


def wol_note_failed(host):
    """A wake was attempted in an incident the host never
    returned from: the standing becomes FAILED — recorded,
    so no later step treats the host as merely
    unconfigured."""
    stored = _wol_stored(host)
    if stored and stored.get("state") == "CONFIGURED" \
            and stored.get("attempts"):
        _set_wol(host, state="FAILED", failed_at=now_iso())
        ledger("wol_failed", host=host, failed_at=now_iso())


def cmd_wol(args):
    """`gk wol --host <host>`: one wake attempt now, and
    the host's wake standing printed either way."""
    host = args.host
    if host not in _CFG["hosts"]:
        print("ERROR: unknown host '%s' (config hosts: %s)"
              % (host, ", ".join(sorted(_CFG["hosts"]))))
        return 2
    outcome, detail = wol_attempt(host)
    print("WOL host=%s outcome=%s standing=%s — %s"
          % (host, outcome, wol_standing(host), detail))
    return 0 if outcome == "WOL-SENT" else 1


# --- Recovery ladder (spec 042, FR-014 / FR-015) -----------------------------
#
# On a downtime record's opening (never for BY-ACTION,
# never for the FR-016 exceptions beyond their limited
# form), the ladder works the incident in order, lesser
# steps first, every step logged to the record with its
# evidence and timestamp: (1) re-probe all channels,
# (2) wake where configured, (3) backoff re-probes at
# +2/+5/+10 min, (4) the lesser stack restart over a
# channel that proves the host alive, (5) ONE controlled
# reboot over a proven-live route — never a second. The
# total bound is downtime.ladder_budget_s; at expiry with
# the host still down the record flips to NEEDS-PHYSICAL
# (FR-015) and active steps stop; after the flip only the
# slow re-probe runs. Recovery is claimed only on the
# host's own identity (the FR-005 standard), never on
# another channel's liveness alone. The ladder runs on
# the sweep cadence (ladder_pass), one stage per pass, so
# no sweep ever blocks on a wait.

def _ladder_probe(host):
    """One probe of every channel the gatekeeper can read
    (the ladder's step-1 instrument, and the seam its
    fixtures script). Channels with no gatekeeper-side
    read today report None — unknown, never guessed:
    the Syncyard agent channel and a LAN-resident prober
    are host-side instruments whose readings arrive as
    fleet facts, not gatekeeper reads."""
    out = {"heartbeat_age_s": None, "runners_online": None,
           "agent": None, "lan_reachable": None}
    if host in heartbeat_hosts():
        hb, _err = fetch_backchannel_heartbeat()
        if hb is not None:
            ts = parse_iso(hb.get("ts"))
            if ts is not None:
                out["heartbeat_age_s"] = (
                    now_dt() - ts).total_seconds()
    data, err = gh_json(["api", "repos/%s/actions/runners" % REPO])
    if not err and isinstance(data, dict):
        out["runners_online"] = len([
            r for r in data.get("runners") or []
            if str(r.get("name") or "").startswith(host)
            and r.get("status") == "online"])
    return out


def _ladder_identity(host, rec, probe):
    """(back, evidence): the host's OWN identity answers —
    a heartbeat stamp newer than the incident's first
    detection, or the host's runners observed offline at
    the ladder's first probe and online now. Another
    channel's liveness alone never closes an incident."""
    state = load_hosts_state()
    hb_ts = (state.get(host) or {}).get("last_heartbeat_ts")
    if hb_ts and hb_ts > rec["first_detected"]:
        return True, "heartbeat %s (after first detection)" % hb_ts
    ls = rec.get("ladder_state") or {}
    first = ls.get("first_probe") or {}
    if first.get("runners_online") == 0 \
            and (probe.get("runners_online") or 0) > 0:
        return True, ("runners offline at first probe, %d "
                      "online now" % probe["runners_online"])
    return False, "no identity evidence"


def _ladder_stack_restart(host):
    """The ladder's step-4 instrument (FR-009's verb
    surface). The on-host restart internals are spec
    040's; until that surface lands, the step reports
    itself unavailable — logged in the record, never
    faked — and the ladder moves to its next step."""
    return False, ("host-restart surface unbuilt: spec 040 "
                   "owns the on-host restart internals")


def _ladder_log(rec, step, outcome, evidence):
    rec.setdefault("ladder", []).append(
        {"step": step, "ts": now_iso(), "outcome": outcome,
         "evidence": evidence})


def _save_downtime_rec(rec):
    data = load_downtime()
    if rec["host"] in data["open"]:
        data["open"][rec["host"]] = rec
        save_downtime(data)


def _ladder_flip(rec, why):
    """Budget expiry with the host still down: log the
    flip, mark a tried wake FAILED if it never proved,
    and escalate (the one push)."""
    _ladder_log(rec, "flip", "NEEDS-PHYSICAL", why)
    _save_downtime_rec(rec)
    if (rec.get("ladder_state") or {}).get("wake_attempted"):
        wol_note_failed(rec["host"])
    escalate_downtime(rec["host"], by="ladder")


def _ladder_close_for(rec, probe):
    """Judge a proven return: which closing, and does the
    ladder get the credit? An active step's recovery is
    RECOVERED-BY-LADDER with the step named; a return the
    ladder only witnessed is RECOVERED-UNASSISTED."""
    ls = rec.get("ladder_state") or {}
    step = ls.get("active_step")
    back, ev = _ladder_identity(rec["host"], rec, probe)
    if not back:
        return False
    wol_note_return(rec["host"])
    if step in ("wake", "lesser", "reboot"):
        close_downtime(
            rec["host"], "RECOVERED-BY-LADDER",
            account="recovered at ladder step %s — %s"
                    % ({"wake": "2 (wake)",
                        "lesser": "4 (stack restart)",
                        "reboot": "5 (controlled reboot)"}[step],
                       ev))
    else:
        close_downtime(
            rec["host"], "RECOVERED-UNASSISTED",
            account="host answered on its own identity — %s"
                    % ev)
    return True


def _ladder_host(rec, jobs):
    host = rec["host"]
    ls = rec.get("ladder_state")
    if ls is None:
        return
    off_fleet = bool(HOST_OFF_FLEET.get(host))
    probe = _ladder_probe(host)
    if ls.get("first_probe") is None:
        ls["first_probe"] = dict(probe)
        _save_downtime_rec(rec)
    if _ladder_close_for(rec, probe):
        return
    started = parse_iso(ls["started_at"])
    budget_end = started + timedelta(
        seconds=DOWNTIME_LADDER_BUDGET_S) if started else None
    if budget_end is not None and now_dt() > budget_end:
        _ladder_flip(rec, "ladder budget (%ss) expired with "
                          "the host still down"
                          % DOWNTIME_LADDER_BUDGET_S)
        return
    stage = ls["stage"]
    if stage == "start":
        if rec["state"] == "OPEN":
            rec["state"] = "LADDER"
        _ladder_log(rec, 1, "re-probed",
                    "heartbeat_age_s=%s runners_online=%s "
                    "agent=%s lan_reachable=%s"
                    % (probe["heartbeat_age_s"],
                       probe["runners_online"], probe["agent"],
                       probe["lan_reachable"]))
        if off_fleet:
            _ladder_log(rec, 2, "skipped",
                        "off-fleet: the ladder is re-probe only")
            ls["wake_attempted"] = False
        else:
            outcome, detail = wol_attempt(host)
            _ladder_log(rec, 2, outcome, detail)
            ls["wake_attempted"] = outcome == "WOL-SENT"
            if ls["wake_attempted"]:
                ls["active_step"] = "wake"
        ls["stage"] = "backoff"
        ls["backoff_idx"] = 0
        ls["next_due"] = (started + timedelta(
            seconds=DOWNTIME_LADDER_BACKOFF_S[0])).strftime(
                "%Y-%m-%dT%H:%M:%SZ") if started else None
        _save_downtime_rec(rec)
        return
    if stage == "backoff":
        due = parse_iso(ls.get("next_due") or "")
        if due is None or now_dt() < due:
            return
        idx = ls["backoff_idx"]
        _ladder_log(rec, 3, "re-probed",
                    "backoff +%ss: heartbeat_age_s=%s "
                    "runners_online=%s"
                    % (DOWNTIME_LADDER_BACKOFF_S[idx],
                       probe["heartbeat_age_s"],
                       probe["runners_online"]))
        idx += 1
        ls["backoff_idx"] = idx
        if idx >= len(DOWNTIME_LADDER_BACKOFF_S):
            ls["stage"] = "lesser"
        else:
            ls["next_due"] = (started + timedelta(
                seconds=DOWNTIME_LADDER_BACKOFF_S[idx])).strftime(
                    "%Y-%m-%dT%H:%M:%SZ")
        _save_downtime_rec(rec)
        return
    if stage == "lesser":
        if off_fleet:
            _ladder_log(rec, 4, "skipped",
                        "off-fleet: no stack restart, no "
                        "power verbs")
            ls["stage"] = "flip-wait"
            _save_downtime_rec(rec)
            return
        alive = bool(probe.get("lan_reachable")
                     or probe.get("agent"))
        if not alive:
            _ladder_log(rec, 4, "skipped",
                        "no channel proves the host alive — "
                        "a stack restart has no channel to "
                        "ride")
            ls["stage"] = "reboot"
            _save_downtime_rec(rec)
            return
        ok, detail = _ladder_stack_restart(host)
        _ladder_log(rec, 4, "restarted" if ok else "unavailable",
                    detail)
        if ok:
            ls["active_step"] = "lesser"
            _save_downtime_rec(rec)
            probe2 = _ladder_probe(host)
            if _ladder_close_for(rec, probe2):
                return
        ls["stage"] = "reboot"
        _save_downtime_rec(rec)
        return
    if stage == "reboot":
        if off_fleet:
            ls["stage"] = "flip-wait"
            _save_downtime_rec(rec)
            return
        prec = {"id": new_job_id("power-reboot-%s" % host),
                "host": host, "action": "reboot",
                "requested_by": "downtime-ladder",
                "confirmer": None, "override": None,
                "drain_requested": False, "state": "OPEN",
                "created_at": now_iso(), "scheduled_for": None,
                "delay_s": REBOOT_GRACE_S, "route": None,
                "drain": None, "going_down": None, "signal": None,
                "signaled_at": None, "fire_at": None,
                "expected_return_by": None, "down_since": None,
                "observed_down_at": None, "cancel": None,
                "cancel_attempts": [], "identity": None,
                "verdict": None, "verdict_ts": None}
        save_power_action(prec)
        outcome, _rc = _power_execute(prec, jobs)
        _ladder_log(rec, 5, outcome,
                    "controlled reboot action %s (drain "
                    "accounting in the action record)"
                    % prec["id"])
        if outcome == "signaled":
            ls["reboot_action"] = prec["id"]
            ls["active_step"] = "reboot"
            ls["stage"] = "await-return"
        else:
            ls["stage"] = "flip-wait"
        _save_downtime_rec(rec)
        return
    if stage == "await-return":
        aid = ls.get("reboot_action")
        arec = next((a for a in load_power_actions()
                     if a["id"] == aid), None)
        if arec is not None and arec.get("verdict") in (
                "RETURN-MISSED", "UNVERIFIED", "REFUSED",
                "UNREACHABLE"):
            _ladder_log(rec, 5, "reboot-closed-%s"
                        % arec["verdict"],
                        "the controlled reboot did not bring "
                        "the host back")
            ls["stage"] = "flip-wait"
            _save_downtime_rec(rec)
        return
    # "flip-wait": nothing left but the budget, judged at
    # the top of the next pass.


def ladder_pass(jobs=None):
    """Run the recovery ladder one stage per open record,
    and the slow re-probe for flipped ones. Sweep-driven,
    contained by the caller. Returns the number of records
    touched."""
    if jobs is None:
        jobs = load_jobs()
    touched = 0
    for host in list(load_downtime()["open"].keys()):
        rec = downtime_open_record(host)
        if rec is None:
            continue
        try:
            if rec["state"] == "NEEDS-PHYSICAL":
                ls = rec.get("ladder_state") or {}
                last = parse_iso(ls.get("last_slow_reprobe")
                                 or rec.get("physical", {})
                                 .get("flipped_at") or "")
                if last is not None and (
                        now_dt() - last).total_seconds() \
                        < DOWNTIME_SLOW_REPROBE_S:
                    continue
                ls["last_slow_reprobe"] = now_iso()
                rec["ladder_state"] = ls
                _save_downtime_rec(rec)
                probe = _ladder_probe(host)
                back, ev = _ladder_identity(host, rec, probe)
                _ladder_log(rec, "slow-reprobe",
                            "returned" if back else "still-down",
                            ev)
                _save_downtime_rec(rec)
                if back:
                    wol_note_return(host)
                    close_downtime(
                        host, "RECOVERED-UNASSISTED",
                        account="slow re-probe after "
                                "NEEDS-PHYSICAL: %s" % ev)
                touched += 1
                continue
            if rec.get("class") == "BY-ACTION" \
                    or rec.get("ladder_state") is None:
                continue
            _ladder_host(rec, jobs)
            touched += 1
        except Exception as exc:
            ledger_soft("ladder_error", host=host,
                        error=str(exc)[:200])
    return touched


def cmd_profile(args):
    """render the profile table. Read-only —
    switching the active profile is an operator config edit
    (lanes.active_profile) that takes effect at the next
    sweep; there is deliberately no runtime verb for it."""
    if getattr(args, "suggest", False) \
            or getattr(args, "name", None) == "suggest":
        return cmd_profile_suggest(args)
    profiles = _CFG.get("lane_profiles") or {}
    if getattr(args, "list", False):
        for name in sorted(profiles):
            prof = profiles[name] or {}
            enabled = sum(1 for l in prof.values()
                          if isinstance(l, dict) and l.get("enabled", True))
            print("%s%s — %d lanes (%d enabled)"
                  % (name, " (active)" if name == ACTIVE_PROFILE else "",
                     len(prof), enabled))
        return 0
    name = getattr(args, "name", None) or ACTIVE_PROFILE
    prof = profiles.get(name)
    if prof is None:
        print("ERROR: unknown profile '%s' (configured: %s)"
              % (name, ", ".join(sorted(profiles))))
        return 2
    print("profile %s%s — %d lanes"
          % (name, " (active)" if name == ACTIVE_PROFILE else "",
             len(prof)))
    print("  (switching profiles is a config edit: "
          "lanes.active_profile; it takes effect at the next sweep, "
          "running runs untouched)")
    for lname in sorted(prof):
        lane = prof[lname] or {}
        band = lane.get("duration_band") or [None, None]
        extra = lane.get("additional_workflow_allowlist") or {}
        print("  %-12s host=%-16s class=%-4s conc=%d band=[%s, %s] "
              "enabled=%s queued=%s%s%s"
              % (lname, lane.get("host"),
                 lane.get("resource_class", "any"),
                 lane.get("concurrency", 1), band[0], band[1],
                 lane.get("enabled", True), lane.get("queued"),
                 (" pin=" + str(lane["workflow"]))
                 if lane.get("workflow") else "",
                 (" +workflows=" + ",".join(
                     "%s:%s" % (w, extra[w]) for w in sorted(extra)))
                 if extra else ""))
    return 0


# --- Profile suggest ---------------------------
# `gk profile suggest` drafts a lane profile for one host from
# its recorded capability snapshot and prints the
# reasoning beside every choice. It is a drafting aid only:
# it never edits the config, never writes hosts.json, and
# never switches the active profile. The one file it may write
# is an explicit --out path, refused when the path already
# exists or is the live config file. The rule stands:
# a profile takes effect only when an operator merges it into
# the config and the next process loads it.

# The suggestion thresholds. Deterministic, stated policy:
# a normal lane is suggested only when the snapshot measures
# at least this many cores and at least this much RAM.
SUGGEST_NORMAL_MIN_CORES = 8
SUGGEST_NORMAL_MIN_RAM_MB = 16 * 1024

# Lane templates when the configured fleet-default profile
# does not carry a same-named lane: these mirror the
# fleet-default lanes in config.py's DEFAULTS verbatim
# (host and concurrency are set by the suggestion itself).
_SUGGEST_FALLBACK = {
    "quick": {"runner_label": "lane-quick", "resource_class": "cpu",
              "duration_band": [0, 10], "queued": [10, 30],
              "executing": {"mode": "fixed", "values": [5, 15]}},
    "normal": {"runner_label": "lane-normal", "resource_class": "cpu",
               "duration_band": [0, 45], "queued": [20, 45],
               "executing": {"mode": "fixed", "values": [45, 90]}},
    "long": {"runner_label": "lane-long", "resource_class": "cpu",
             "duration_band": [30, None], "queued": [45, 120],
             "executing": {"mode": "expectation", "floor": [90, 180]}},
    "gpu": {"runner_label": "lane-gpu", "resource_class": "gpu",
            "duration_band": [0, None], "queued": [30, 90],
            "executing": {"mode": "expectation", "floor": [120, 240]}},
}


def _suggest_template(lane_name):
    """The fleet-default profile's lane of this name, or the
    mirrored fallback when the profile does not carry it."""
    prof = (_CFG.get("lane_profiles") or {}).get("fleet-default") or {}
    lane = prof.get(lane_name)
    if isinstance(lane, dict):
        return lane
    return _SUGGEST_FALLBACK[lane_name]


def _suggested_lane(lane_name, host):
    """One suggested lane: the fleet-default template's class,
    band, and watermarks, bound to the suggested host, with
    concurrency always 1 (raising it is a human edit)."""
    t = _suggest_template(lane_name)
    ex = t.get("executing") or {}
    return {
        "host": host,
        "runner_label": t.get("runner_label") or ("lane-" + lane_name),
        "concurrency": 1,
        "resource_class": t.get("resource_class", "any"),
        "duration_band": list(t.get("duration_band") or [None, None]),
        "queued": list(t.get("queued") or [20, 45]),
        "executing": dict(ex) if ex else {"mode": "fixed",
                                          "values": [45, 90]},
    }


def _fmt_measured(value, suffix=""):
    """A measured value rendered for reasoning, or 'unknown'.
    Unknown is a stated fact in this system, never a zero."""
    return "unknown" if value is None else "%s%s" % (value, suffix)


def _suggest_yaml_value(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def _suggest_lane_yaml(lane_name, lane, indent):
    pad = " " * indent
    ex = lane["executing"]
    lines = [
        "%s%s:" % (pad, lane_name),
        "%s  host: %s" % (pad, lane["host"]),
        "%s  runner_label: %s" % (pad, lane["runner_label"]),
        "%s  concurrency: %d" % (pad, lane["concurrency"]),
        "%s  resource_class: %s" % (pad, lane["resource_class"]),
        "%s  duration_band: [%s, %s]"
        % (pad, _suggest_yaml_value(lane["duration_band"][0]),
           _suggest_yaml_value(lane["duration_band"][1])),
        "%s  queued: [%s, %s]"
        % (pad, lane["queued"][0], lane["queued"][1]),
        "%s  executing:" % pad,
        "%s    mode: %s" % (pad, ex.get("mode")),
    ]
    if ex.get("mode") == "expectation":
        lines.append("%s    floor: [%s, %s]"
                     % (pad, ex["floor"][0], ex["floor"][1]))
    else:
        lines.append("%s    values: [%s, %s]"
                     % (pad, ex["values"][0], ex["values"][1]))
    return lines


def build_profile_suggestion(host, snap):
    """(lanes, reasoning) for one host's fresh snapshot.

    lanes is an ordered dict of suggested lane name to lane
    mapping; reasoning is a list of plain sentences, one per
    decision, each naming the measured values it rests on.
    Pure function of the snapshot: the same snapshot always
    drafts the same profile. Unknown fields justify nothing:
    a lane whose bar cannot be proven from measured values is
    not suggested, and the reasoning says so."""
    cores = snap.get("cpu_cores")
    ram_mb = snap.get("ram_total_mb")
    gpus = snap.get("gpus")
    measured_gpus = [g for g in (gpus or []) if isinstance(g, dict)
                     and (g.get("name")
                          or g.get("vram_mb") is not None)]
    lanes = {}
    reasoning = []

    lanes["quick"] = _suggested_lane("quick", host)
    reasoning.append(
        "quick: suggested. Every host gets a quick lane for "
        "short work; this one does not depend on measured values.")

    if cores is not None and ram_mb is not None \
            and cores >= SUGGEST_NORMAL_MIN_CORES \
            and ram_mb >= SUGGEST_NORMAL_MIN_RAM_MB:
        lanes["normal"] = _suggested_lane("normal", host)
        reasoning.append(
            "normal: suggested. The snapshot measures cpu_cores=%d "
            "(>= %d) and ram_total_mb=%d (%d GiB, >= %d GiB), so "
            "the host can carry a mid-size lane beside quick."
            % (cores, SUGGEST_NORMAL_MIN_CORES, ram_mb,
               ram_mb // 1024, SUGGEST_NORMAL_MIN_RAM_MB // 1024))
    else:
        why = []
        if cores is None:
            why.append("cpu_cores is unknown, and unknown never "
                       "counts as meeting the bar")
        elif cores < SUGGEST_NORMAL_MIN_CORES:
            why.append("cpu_cores=%d is below %d"
                       % (cores, SUGGEST_NORMAL_MIN_CORES))
        if ram_mb is None:
            why.append("ram_total_mb is unknown, and unknown never "
                       "counts as meeting the bar")
        elif ram_mb < SUGGEST_NORMAL_MIN_RAM_MB:
            why.append("ram_total_mb=%d (%d GiB) is below %d GiB"
                       % (ram_mb, ram_mb // 1024,
                          SUGGEST_NORMAL_MIN_RAM_MB // 1024))
        reasoning.append("normal: not suggested. " + "; ".join(why)
                         + ".")

    lanes["long"] = _suggested_lane("long", host)
    reasoning.append(
        "long: suggested. Every host gets a long lane with "
        "expectation-mode watermarks for work that outgrows the "
        "other bands.")

    if measured_gpus:
        lanes["gpu"] = _suggested_lane("gpu", host)
        big = max(measured_gpus,
                  key=lambda g: g.get("vram_mb") or 0)
        vram = ("vram_mb=%d" % big["vram_mb"]
                if big.get("vram_mb") is not None
                else "VRAM unknown")
        shared = (" The GPU is unified memory, so that VRAM is "
                  "the shared memory pool, not a discrete budget."
                  if big.get("class") == "unified" else "")
        reasoning.append(
            "gpu: suggested. The snapshot measures %d GPU(s); the "
            "largest is %s with %s (class=%s).%s"
            % (len(measured_gpus), big.get("name") or "an unnamed "
               "GPU", vram, big.get("class") or "unknown", shared))
    elif gpus is None:
        reasoning.append(
            "gpu: not suggested. The snapshot records no GPU "
            "information at all, so GPU presence is unknown; "
            "unknown is never treated as a GPU (and never as "
            "zero either). Probe again with a GPU-aware tool if "
            "this host has one.")
    elif len(gpus) == 0:
        reasoning.append(
            "gpu: not suggested. The probe measured no GPU on "
            "this host.")
    else:
        reasoning.append(
            "gpu: not suggested. The snapshot's GPU entries carry "
            "no measured name or VRAM, so GPU presence is "
            "unknown; unknown is never treated as a GPU.")

    reasoning.append(
        "concurrency: 1 on every suggested lane. A suggestion is "
        "a starting draft; raising concurrency is a human edit.")
    return lanes, reasoning


def render_profile_suggestion(host, name, snap, age_min):
    """The draft as one text: the reasoning as YAML comments
    over a lanes.profiles fragment an operator can merge into
    syncyard.yaml by hand. Also returns nothing else; the
    caller decides where the text goes."""
    lanes, reasoning = build_profile_suggestion(host, snap)
    gpus = snap.get("gpus") or []
    gpu_desc = "; ".join(
        "%s vram_mb=%s class=%s"
        % (g.get("name") or "unnamed",
           _fmt_measured(g.get("vram_mb")),
           g.get("class") or "unknown")
        for g in gpus if isinstance(g, dict)) or "none measured"
    header = [
        "# gk profile suggest: a DRAFT lane profile for host "
        "'%s'." % host,
        "# Nothing was applied. This command never edits the "
        "config, never",
        "# writes hosts.json, and never switches the active "
        "profile. To use",
        "# the draft, merge the fragment below into syncyard.yaml "
        "under",
        "# lanes.profiles and set lanes.active_profile to '%s'."
        % name,
        "#",
        "# Source: the capability snapshot for host '%s' recorded "
        "in" % host,
        "# hosts.json, probed at %s (age %s min; the freshness "
        "bound is"
        % (snap.get("probed_at"),
           ("%d" % age_min) if age_min is not None else "unknown"),
        "# lanes.capability_max_age_min = %d min, and this snapshot "
        "is" % CAPABILITY_MAX_AGE_MIN,
        "# inside it).",
        "# Measured: platform=%s hostname=%s"
        % (snap.get("platform"), snap.get("hostname")),
        "#   cpu_cores=%s cpu_model=%s cpu_load_1m=%s"
        % (_fmt_measured(snap.get("cpu_cores")),
           snap.get("cpu_model") or "unknown",
           _fmt_measured(snap.get("cpu_load_1m"))),
        "#   ram_total_mb=%s ram_free_mb=%s"
        % (_fmt_measured(snap.get("ram_total_mb")),
           _fmt_measured(snap.get("ram_free_mb"))),
        "#   storage_free_gb=%s storage_root=%s"
        % (_fmt_measured(snap.get("storage_free_gb")),
           snap.get("storage_root") or "unknown"),
        "#   gpus: %s" % gpu_desc,
        "#   venues: %s"
        % (", ".join(snap.get("venues") or []) or "unknown"),
        "#",
        "# Reasoning (deterministic rules; the same snapshot "
        "always drafts",
        "# the same profile):",
    ]
    for line in reasoning:
        header.append("#   " + line)
    if name in (_CFG.get("lane_profiles") or {}):
        header.append("#")
        header.append("# Note: a profile named '%s' already exists "
                      "in the" % name)
        header.append("# config; rename this draft before merging "
                      "if both are kept.")
    header.append("# Watermarks and duration bands are copied from "
                  "the")
    header.append("# fleet-default profile's same-named lanes.")
    body = ["lanes:", "  profiles:", "    %s:" % name]
    for lane_name in ("quick", "normal", "long", "gpu"):
        if lane_name in lanes:
            body.extend(_suggest_lane_yaml(lane_name,
                                           lanes[lane_name], 6))
    return "\n".join(header + body) + "\n"


def _live_config_path():
    """The config file this process loaded (or would load):
    $SYNCYARD_CONFIG, else $SYNCARD_CONFIG, else the file
    beside this script. --out must never overwrite it."""
    for var in ("SYNCYARD_CONFIG", "SYNCARD_CONFIG"):
        path = os.environ.get(var)
        if path:
            return os.path.abspath(path)
    return os.path.join(BASE, _cfg_mod.CONFIG_FILENAME)


def cmd_profile_suggest(args):
    """Draft a lane profile for one host
    from its capability snapshot, with the reasoning printed
    beside every choice. Read-only against the config and
    hosts.json; the only write anywhere is an explicit --out
    file, refused when it already exists or is the live
    config. Refusals are exit 2, fail closed like the config
    loader: a suggestion is never drafted from a snapshot the
    routing rules would already call unusable."""
    host = getattr(args, "host", None)
    if host is None:
        hosts = sorted({lane["host"] for lane in _CFG["lanes"].values()})
        if len(hosts) == 1:
            host = hosts[0]
        else:
            print("ERROR: the active profile '%s' spans hosts %s; "
                  "name one with --host"
                  % (ACTIVE_PROFILE, ", ".join(hosts)))
            return 2
    if host not in HOST_TYPE:
        print("ERROR: unknown host '%s' (configured: %s)"
              % (host, ", ".join(sorted(HOST_TYPE))))
        return 2
    name = getattr(args, "profile_name", None)
    if name is None:
        candidate = "%s-suggested" % host
        name = candidate if re.fullmatch(r"[a-z][a-z0-9-]*",
                                         candidate) else "suggested"
    if not re.fullmatch(r"[a-z][a-z0-9-]*", name or ""):
        print("ERROR: profile name '%s' must match [a-z][a-z0-9-]* "
              "(the config loader's rule)" % name)
        return 2
    state = load_hosts_state()
    snap, stale = capability_view(host, state)
    if snap is None:
        print("ERROR: no capability snapshot recorded for host "
              "'%s'; run `gk probe-host --host %s` first. A "
              "suggestion is never drafted from no evidence."
              % (host, host))
        return 2
    if stale:
        age = minutes_between(parse_iso(snap.get("probed_at")),
                              now_dt())
        print("ERROR: the capability snapshot for host '%s' is "
              "stale (probed at %s, age %s min, bound %d min); "
              "refresh it with `gk probe-host --host %s` and "
              "suggest again. A suggestion is never drafted from "
              "a snapshot routing would call degraded."
              % (host, snap.get("probed_at"),
                 ("%d" % age) if age is not None else "unknown",
                 CAPABILITY_MAX_AGE_MIN, host))
        return 2
    age = minutes_between(parse_iso(snap.get("probed_at")), now_dt())
    text = render_profile_suggestion(host, name, snap, age)
    out = getattr(args, "out", None)
    if out:
        target = os.path.abspath(out)
        if target == _live_config_path():
            print("ERROR: --out %s is the live config file; a "
                  "suggestion never overwrites the config. Pick "
                  "another path." % out)
            return 2
        if os.path.exists(target):
            print("ERROR: --out %s already exists; a suggestion "
                  "never overwrites a file. Pick another path or "
                  "remove it first." % out)
            return 2
        try:
            with open(target, "x", encoding="utf-8") as f:
                f.write(text)
        except OSError as e:
            print("ERROR: cannot write --out %s: %s" % (out, e))
            return 2
        print("WROTE suggested profile '%s' for host '%s' to %s "
              "(a draft; nothing was applied)" % (name, host, out))
        return 0
    sys.stdout.write(text)
    return 0


def capability_status_lines(hosts_state=None):
    """one line per configured host — the
    recorded capability snapshot and its freshness, or the
    honest unknown."""
    if hosts_state is None:
        hosts_state = load_hosts_state()
    lines = []
    for host in sorted(HOST_TYPE):
        snap, stale = capability_view(host, hosts_state)
        if snap is None:
            lines.append("  %s: unknown (no probe recorded — "
                         "`gk probe-host --host %s`)" % (host, host))
        else:
            lines.append(
                "  %s: platform=%s cpus=%s ram_total_mb=%s gpus=%d "
                "venues=%s probed_at=%s (%s)"
                % (host, snap.get("platform"), snap.get("cpu_cores"),
                   snap.get("ram_total_mb"),
                   len(snap.get("gpus") or []),
                   ",".join(snap.get("venues") or []),
                   snap.get("probed_at"), "STALE" if stale else "fresh"))
    return lines


def cmd_status(args):
    jobs = load_jobs()
    by_state = {}
    for j in jobs:
        by_state[j["state"]] = by_state.get(j["state"], 0) + 1
    print("GATEKEEPER STATUS %s" % now_iso())
    st = stop_state()
    if st is not None:
        print("!! STOPPED since %s — %s (sweeps no-op until `gk start`)"
              % (st.get("ts"), st.get("reason") or "no reason recorded"))
    prec = pause_record()
    if prec is not None:
        if prec["mode"] == "focused":
            print("!! FOCUSED since %s — %s (only jobs matching "
                  "[%s] dispatch; maintenance jobs still flow)"
                  % (prec.get("ts"),
                     prec.get("reason") or "no reason recorded",
                     selectors_text(prec)))
        else:
            print("!! PAUSED since %s — %s (program dispatch held; "
                  "maintenance jobs still flow)"
                  % (prec.get("ts"),
                     prec.get("reason") or "no reason recorded"))
        if prec.get("drain"):
            print("!! DRAINING since %s — executing jobs finish, "
                  "nothing new dispatches, then the pause settles"
                  % (prec.get("drain_since") or prec.get("ts")))
    print(backchannel_status_line())
    for line in host_status_lines():
        print(line)
    # Lane locks: rendered in all modes,
    # from the same file the dispatch pass enforces.
    locks_map = load_locks()
    for line in locks_section_lines(locks_map):
        print(line)
    # Adaptive lanes: the active profile and
    # every host's capability standing.
    print("profile: %s (%d lanes resolved%s)"
          % (ACTIVE_PROFILE, len(LANES),
             "; lane-less submits mean auto"
             if LANES_AUTO_DEFAULT else "; --lane auto opts in"))
    print("capability:")
    for line in capability_status_lines():
        print(line)
    print("jobs by state: %s" % (", ".join(
        "%s=%d" % (k, by_state[k]) for k in sorted(by_state)) or "none"))
    queued = [j for j in jobs if j.get("run_status") == "queued"
              or j["state"] in ("submitted", "dispatched")]
    running = [j for j in jobs if j.get("run_status") == "in_progress"]
    print("queued: %d   running: %d" % (len(queued), len(running)))
    print("")
    print("%-46s %-16s %-7s %-11s %-12s %s" % ("KEY", "PROGRAM", "LANE",
                                               "STATE", "RUN_STATUS",
                                               "RUN_ID / FLAGS"))
    for j in sorted(jobs, key=lambda x: x["created_at"]):
        if j["state"] in ("completed", "cancelled") and not j.get("run_id"):
            continue
        print("%-46s %-16s %-7s %-11s %-12s %s%s"
              % (j["key"][:46], j["program"][:16],
                 j.get("lane") or "auto", j["state"],
                 str(j.get("run_status")), str(j.get("run_id") or "-"),
                 ("  flags=" + ",".join(j["flags"])) if j["flags"] else ""))
    done = [j for j in jobs if j["state"] == "completed"]
    if done:
        print("\ncompleted:")
        for j in done:
            print("  %s run=%s conclusion=%s verdict_source=%s markers=%d"
                  % (j["key"], j.get("run_id"), j.get("run_conclusion"),
                     j.get("verdict_source"),
                     len(j.get("markers", []))))
    # the waiting set in
    # effective dispatch order (the same key the sweep uses,
    # evaluated now), with priorities, sources, and each job's
    # standing under the current pause/focus record.
    now = now_dt()
    waiting = sorted([j for j in jobs if j["state"] == "submitted"],
                     key=lambda j: dispatch_sort_key(j, now))
    if waiting:
        print("\nwaiting (dispatch order):")
        for j in waiting:
            value, source = effective_priority(j, now)
            mark = ""
            if j.get("maintenance"):
                mark = " [maintenance: admitted]"
            elif prec is not None:
                sel = focus_match(j, prec)
                mark = (" [admitted via %s]" % sel) if sel \
                    else " [held]"
            lock_rec = locks_map.get(j["lane"])
            if lock_rec and lock_rec.get("state") == "active" \
                    and not j.get("maintenance") \
                    and j.get("program") != lock_rec.get("program"):
                mark += " [lock-held by %s]" % lock_rec.get("program")
            # an auto job's standing — still
            # unplaced (with its last unmet reasons) or resolved
            # (with the recorded score and any degradation).
            if j.get("lane") is None:
                unmet = (j.get("auto_wait") or {}).get("unmet") or []
                mark += " [auto: no fit yet%s]" % (
                    (" — " + "; ".join(unmet[:2])) if unmet else "")
            elif j.get("auto_route"):
                snap = j["auto_route"]
                mark += " [auto→%s score=%s%s]" % (
                    j["lane"], snap.get("score"),
                    " degraded" if snap.get("degraded") else "")
            print("  pri=%-4s (%s) lane=%-7s key=%s%s"
                  % (value, source, j.get("lane") or "auto",
                     j["key"], mark))
    held_cp = [j for j in jobs if j["state"] == "held_at_checkpoint"]
    if held_cp:
        print("\nheld at checkpoint:")
        for j in held_cp:
            print("  %s run=%s conclusion=%s held_at=%s — resubmit "
                  "to continue" % (j["key"], j.get("run_id"),
                                    j.get("run_conclusion"),
                                    j.get("held_at_checkpoint_at")))
    issues = [(j, job_issues(j)) for j in jobs]
    issues = [(j, i) for (j, i) in issues if i]
    # Spec 042 (FR-007): a power action
    # record with no closing verdict is an ISSUES entry
    # until it closes — an action that never got its
    # verdict is never a silent success.
    power_open = [a for a in load_power_actions()
                  if not a.get("verdict")]
    print("\nISSUES: %d" % (len(issues) + len(power_open)))
    for j, iss in issues:
        for s in iss:
            print("  [%s] %s — %s" % (j["program"], j["key"], s))
    for a in power_open:
        print("  [power] %s — open power action %s on %s "
              "(state %s, requested by %s) has no closing "
              "verdict yet"
              % (a["id"], a.get("action"), a.get("host"),
                 a.get("state"), a.get("requested_by")))
    if os.path.isfile(LEDGER):
        with open(LEDGER, encoding="utf-8") as f:
            lines = [ln for ln in f.read().splitlines() if ln.strip()]
        print("\nlast ledger events:")
        for ln in lines[-10:]:
            try:
                e = json.loads(ln)
                print("  %s %-24s %s" % (e.get("ts"), e.get("event"),
                                         e.get("key") or e.get("run_id")
                                         or ""))
            except ValueError:
                print("  " + ln)
    if getattr(args, "repo", False):
        repo_health()
    return 0


# --- fleet snapshot -------------------

def snapshot_held(job, prec, stopped, held_hosts):
    """Whether a waiting job is held, by the sweep's own
    admission rules. Under a stop the sweep itself no-ops, so
    nothing dispatches and every waiting job is held,
    maintenance included. Under a pause/focus
    a job is held when no selector admits it, except
    maintenance jobs, which a pause never holds. A job whose
    lane's host carries a dispatch hold
    waits too, except the gatekeeper's own signal jobs
    (_signal_hold_exempt). Lane locks, the active
    cap, lane serialization and duplicate-script skips are
    pass state, not record state, and are not marks here —
    `gk status` likewise renders lock-held as a separate
    mark from held."""
    if stopped or "dispatch_hold" in job:
        return True  # spec 051: malformed included, fail closed
    held = False
    if prec is not None and not job.get("maintenance"):
        held = focus_match(job, prec) is None
    if LANE_HOST.get(job.get("lane")) in held_hosts \
            and not _signal_hold_exempt(job):
        held = True
    return held


def snapshot_lane_state(cap, running, waiting):
    """The tray's four-state queue model for one lane:
    idle (nothing running, nothing waiting), waiting
    (jobs queued, nothing running - the dangerous
    state), full (running at cap with jobs still
    waiting), running (everything else with a runner
    out). Mirrors fleet_status._lane_state so the
    primary and fallback derivations emit the same
    states for the same queue."""
    if running == 0 and waiting == 0:
        return "idle"
    if running == 0:
        return "waiting"
    if waiting > 0 and running >= cap:
        return "full"
    return "running"


def build_snapshot():
    """The fleet snapshot, derived from this
    gatekeeper's own state by its own code paths: the
    normalized pause record (pause_record), the stop
    record (stop_state), the host-state file
    (load_hosts_state), the dispatch order
    (dispatch_sort_key, evaluated once against a single
    instant, exactly as the dispatch pass orders), and the
    sweep's admission rule (snapshot_held). One derivation,
    two surfaces: `gk status` for the operator at the
    terminal, this JSON for the tray feed, transported by
    fleet_status.py (publisher v2). Pure reads; writes
    nothing.

    The queue-depth fields (active, lanes, queue_state,
    running_total, waiting_total) carry the tray's
    four-state queue model: the same fields,
    shapes and state rules fleet_status.py's fallback
    derivation emits, so a gatekeeper-sourced snapshot
    and a fallback snapshot are interchangeable to the
    tray."""
    stop = stop_state()
    prec = pause_record()
    held_hosts = {h for h, r in load_hosts_state().items()
                  if r.get("hold") or r.get("drain_hold")}
    if stop is not None:
        mode = "stopped"
        reason = stop.get("reason") or ""
    elif prec is not None:
        mode = prec["mode"]
        reason = prec.get("reason") or ""
    else:
        mode = "running"
        reason = ""
    focus = {"keys": [], "programs": [], "chats": []}
    draining = bool(held_hosts)
    if prec is not None:
        focus = {"keys": list(prec["except_keys"]),
                 "programs": list(prec["except_programs"]),
                 "chats": list(prec["except_chats"])}
        draining = draining or bool(prec.get("drain"))
    now = now_dt()
    jobs = load_jobs()
    waiting_jobs = sorted(
        [j for j in jobs if j["state"] == "submitted"],
        key=lambda j: dispatch_sort_key(j, now))
    waiting = []
    for job in waiting_jobs:
        entry = {
            "key": job.get("key") or "",
            "program": job.get("program") or "",
            "lane": job.get("lane") or "",
            "held": snapshot_held(job, prec, stop is not None,
                                  held_hosts),
        }
        for opt in ("priority", "priority_source"):
            if job.get(opt) is not None:
                entry[opt] = job[opt]
        waiting.append(entry)
    # Active jobs (a run is out on a runner) in submission
    # order, with the run id when the record carries one.
    active_jobs = sorted(
        [j for j in jobs if j["state"] in ("dispatching",
                                           "dispatched",
                                           "watching")],
        key=lambda j: (j.get("created_at") or "",
                       j.get("key") or ""))
    active = []
    for job in active_jobs:
        entry = {
            "key": job.get("key") or "",
            "program": job.get("program") or "",
            "lane": job.get("lane") or "",
        }
        if job.get("run_id") is not None:
            entry["run_id"] = job["run_id"]
        active.append(entry)
    # Per-lane depth: every configured lane (from
    # LANE_CONCURRENCY), plus any lane a queued or active
    # record names (an unconfigured lane defaults to
    # cap 1).
    lane_names = set(LANE_CONCURRENCY)
    for entry in waiting:
        lane_names.add(entry["lane"])
    for entry in active:
        lane_names.add(entry["lane"])
    lanes = {}
    for name in sorted(lane_names):
        run_n = sum(1 for e in active if e["lane"] == name)
        wait_n = sum(1 for e in waiting if e["lane"] == name)
        cap = LANE_CONCURRENCY.get(name, 1)
        lanes[name] = {"cap": cap, "running": run_n,
                       "waiting": wait_n,
                       "state": snapshot_lane_state(cap, run_n,
                                                    wait_n)}
    running_total = len(active)
    waiting_total = len(waiting)
    if running_total == 0 and waiting_total == 0:
        queue_state = "idle"
    elif running_total == 0:
        queue_state = "waiting"
    elif waiting_total > 0 and all(
            lanes[n]["state"] == "full"
            for n in lanes if lanes[n]["waiting"] > 0):
        # Saturated: every lane with a queue is at its cap.
        queue_state = "full"
    else:
        queue_state = "running"
    # Spec 042 power section (FR-008):
    # per-host power state for every host whose liveness
    # record carries one. Hosts with no power history are
    # absent, so a power-free fleet's snapshot is unchanged.
    hosts_power = {}
    for hname, hrec in load_hosts_state().items():
        pw = hrec.get("power")
        if not pw:
            continue
        entry = {"power_state": pw.get("power_state") or "UNKNOWN",
                 "last_seen_alive": hrec.get("last_heartbeat_ts")}
        if pw.get("last_action"):
            entry["last_action"] = pw["last_action"]
        if pw.get("expected_return_by"):
            entry["expected_return_by"] = pw["expected_return_by"]
        hosts_power[hname] = entry
    snap = {
        "generated_at": now_iso(),
        "mode": mode,
        "draining": draining,
        "reason": reason,
        "focus": focus,
        "waiting": waiting,
        "active": active,
        "lanes": lanes,
        "queue_state": queue_state,
        "running_total": running_total,
        "waiting_total": waiting_total,
    }
    if hosts_power:
        snap["hosts_power"] = hosts_power
    return snap


def cmd_snapshot(_args):
    """Print the fleet snapshot as a single JSON
    object on stdout — the fleet-status publisher's primary
    source (publisher v2). Nothing else prints to stdout;
    unreadable job records warn on stderr as everywhere."""
    print(json.dumps(build_snapshot(), indent=2, sort_keys=True))
    return 0


# --- CLI ----------------------------------------------------------------------

def main(argv=None):
    ap = argparse.ArgumentParser(prog="gk", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("submit")
    p.add_argument("--program", required=True)
    p.add_argument("--workflow", required=True, choices=WORKFLOWS)
    p.add_argument("--lane", choices=tuple(LANES) + ("auto",),
                   default=None,
                   help="lane to run on, or 'auto': "
                        "the sweep picks the lane from the job's "
                        "resource hints, program history, queue load "
                        "and host capability. Omit only when "
                        "lanes.auto_default is true (then it means "
                        "auto)")
    p.add_argument("--script")
    p.add_argument("--grab-path")
    p.add_argument("--cwd")
    p.add_argument("--image",
                   help="container image for a docker-transport job "
                        "(defaults to the lane host's configured image)")
    p.add_argument("--mounts",
                   help="comma-separated host:container mount pairs "
                        "for a docker-transport job")
    p.add_argument("--needs-cpu", type=int, default=None,
                   help="resource hint: minimum "
                        "CPU cores the job needs")
    p.add_argument("--needs-ram-mb", type=int, default=None,
                   help="resource hint: minimum "
                        "RAM in MB the job needs")
    p.add_argument("--needs-storage-mb", type=int, default=None,
                   help="resource hint: minimum "
                        "free storage in MB the job needs")
    p.add_argument("--needs-gpu", nargs="?", const=True, default=None,
                   type=int, metavar="VRAM_MB",
                   help="resource hint: the job "
                        "needs a GPU; optionally with a minimum "
                        "VRAM in MB")
    p.add_argument("--venue", choices=("auto", "native", "wsl", "docker"),
                   default="auto",
                   help="venue preference: "
                        "eligibility for auto routing; docker "
                        "requires --image, wsl requires a Windows "
                        "host serving wsl.yml")
    p.add_argument("--expected-min", type=float)
    p.add_argument("--key", required=True)
    p.add_argument("--maintenance", action="store_true",
                   help="operator maintenance job: dispatches even while "
                        "paused, bypassing the active cap and lane "
                        "serialization (never the duplicate check)")
    p.add_argument("--notify-chat", default=None,
                   help="chat id to push started/completed/escalated "
                        "updates for this job to (see `gk outbox`)")
    p.add_argument("--priority", type=int, default=None,
                   help="human-set dispatch priority: "
                        "higher dispatches first; setting "
                        "it pins the job against the optimizer")
    p.add_argument("--sole-lifter", default=None,
                   help="sole-lifter dispatch hold (spec 051): the "
                        "ordinary sweep never dispatches this job; "
                        "only the named lifter may, via 'gk "
                        "dispatch'. Lane-pinned, non-maintenance "
                        "jobs only")
    p.add_argument("--hold-reason", default=None,
                   help="short reason recorded on the dispatch hold")
    p.set_defaults(fn=cmd_submit)

    p = sub.add_parser("pause")
    p.add_argument("--reason", default="")
    p.add_argument("--drain", action="store_true",
                   help="drain first: executing "
                        "jobs finish, nothing new dispatches, then "
                        "the pause settles")
    p.set_defaults(fn=cmd_pause)

    p = sub.add_parser("focus",
                       help="pause all but the selected jobs "
                            ": only jobs matching "
                            "a selector dispatch")
    p.add_argument("--except-key", action="append", default=None,
                   help="job key or key prefix to keep flowing "
                        "(repeatable)")
    p.add_argument("--except-program", action="append", default=None,
                   help="program to keep flowing (repeatable)")
    p.add_argument("--except-chat", action="append", default=None,
                   help="notify-chat id whose jobs keep flowing "
                        "(repeatable)")
    p.add_argument("--reason", default="")
    p.add_argument("--drain", action="store_true",
                   help="drain toward the focus set")
    p.set_defaults(fn=cmd_focus)

    p = sub.add_parser("resume")
    p.add_argument("--job", default=None,
                   help="release one job's checkpoint hold "
                        " instead of clearing "
                        "the pipeline pause")
    p.set_defaults(fn=cmd_resume)

    p = sub.add_parser("priority",
                       help="change a waiting job's priority "
                            "")
    p.add_argument("job", help="job id or key (submitted jobs only)")
    p.add_argument("value", type=int,
                   help="new priority (higher dispatches first)")
    p.set_defaults(fn=cmd_priority)

    p = sub.add_parser("hold",
                       help="request a cooperative checkpoint hold "
                            "on a job")
    p.add_argument("job", help="job id or key")
    p.set_defaults(fn=cmd_hold)

    p = sub.add_parser("lock",
                       help="acquire, renew, suspend or resume a "
                            "lane priority lock, or "
                            "list the locks with --list")
    p.add_argument("--lane", choices=LANES, default=None,
                   help="lane to lock (required unless --list)")
    p.add_argument("--program", default=None,
                   help="the acting program: the holder when "
                        "acquiring; the actor when suspending, "
                        "resuming or (on unlock) releasing")
    p.add_argument("--ttl-min", type=float, default=None,
                   dest="ttl_min",
                   help="lock lifetime in minutes (default: "
                        "lock.default_ttl_min, 240; must be "
                        "within [1, lock.max_ttl_min])")
    p.add_argument("--reason", default="",
                   help="reason recorded on the lock")
    p.add_argument("--suspend", action="store_true",
                   help="suspend enforcement: "
                        "the lane flows, the claim stands, new "
                        "acquires by others stay refused")
    p.add_argument("--resume", action="store_true",
                   help="resume enforcement of a suspended lock "
                        "without re-competing for the lane")
    p.add_argument("--force", action="store_true",
                   help="operator override: suspend or resume "
                        "another program's lock (ledgered, and "
                        "the holder is notified)")
    p.add_argument("--list", action="store_true",
                   help="print the locks section and exit")
    p.set_defaults(fn=cmd_lock)

    p = sub.add_parser("unlock",
                       help="release a lane priority lock "
                            ": the holder "
                            "releases, or the operator overrides "
                            "with --force")
    p.add_argument("--lane", required=True, choices=LANES,
                   help="lane to release")
    p.add_argument("--program", default=None,
                   help="the acting program (must name the "
                        "holder, unless --force)")
    p.add_argument("--force", action="store_true",
                   help="operator override: release another "
                        "program's lock (ledgered distinctly; "
                        "the holder is notified)")
    p.set_defaults(fn=cmd_unlock)

    p = sub.add_parser("start")
    p.set_defaults(fn=cmd_start)

    p = sub.add_parser("stop")
    p.add_argument("--reason", default="")
    p.set_defaults(fn=cmd_stop)

    p = sub.add_parser("purge")
    p.add_argument("--older-than-days", type=float, default=None,
                   help="only purge terminal records created more than "
                        "N days ago (default: all terminal records)")
    p.add_argument("--ledger", action="store_true",
                   help="also archive ledger.jsonl and start a fresh one")
    p.add_argument("--yes", action="store_true",
                   help="actually delete (default is a dry run)")
    p.set_defaults(fn=cmd_purge)

    p = sub.add_parser("outbox")
    p.add_argument("--ack", action="store_true",
                   help="advance the outbox cursor to the line "
                        "the last plain read observed (after the "
                        "pushes are delivered)")
    p.add_argument("--force-ack", action="store_true",
                   help="with --ack: advance the cursor to the "
                        "current ledger end even when no valid "
                        "read marker exists (explicit operator "
                        "override; a plain --ack refuses then)")
    p.set_defaults(fn=cmd_outbox)

    p = sub.add_parser("artifact-delete")
    p.add_argument("--job", required=True,
                   help="grab job id whose artifact should be deleted")
    p.add_argument("--landed-sha256", required=True,
                   help="sha256 of the landed file as verified by the "
                        "harvesting chat (comma-separated for a "
                        "multi-file grab); the artifact is deleted only "
                        "when its contents hash to exactly this set")
    p.set_defaults(fn=cmd_artifact_delete)

    p = sub.add_parser("staging-run")
    p.add_argument("--job", default=None,
                   help="only this job id (default: the oldest "
                        "completed job with pending staging)")
    p.add_argument("--all", action="store_true",
                   help="process every completed job with pending "
                        "staging, not just one (the sweep's own "
                        "cadence stays one job per pass)")
    p.set_defaults(fn=cmd_staging_run)

    p = sub.add_parser("adopt")
    p.add_argument("--run-id", required=True)
    p.add_argument("--program", required=True)
    p.add_argument("--workflow", required=True, choices=WORKFLOWS)
    p.add_argument("--lane", required=True, choices=LANES)
    p.add_argument("--expected-min", type=float)
    p.add_argument("--key", required=True)
    p.add_argument("--notify-chat", default=None,
                   help="chat id to push started/completed/escalated "
                        "updates for this job to (see `gk outbox`)")
    p.set_defaults(fn=cmd_adopt)

    p = sub.add_parser("cancel")
    p.add_argument("job", help="job id or key (local only, pre-dispatch)")
    p.set_defaults(fn=cmd_cancel)

    p = sub.add_parser("dispatch-hold",
                       help="set or clear a sole-lifter dispatch "
                            "hold (spec 051), under the sweep lock")
    p.add_argument("job", help="job id or key")
    p.add_argument("--sole-lifter", default=None,
                   help="the only lifter who may dispatch the job "
                        "(required to set, and to clear a "
                        "well-formed hold)")
    p.add_argument("--hold-reason", default=None)
    p.add_argument("--clear", action="store_true")
    p.add_argument("--malformed", action="store_true",
                   help="with --clear: deliberately clear a "
                        "malformed hold")
    p.set_defaults(fn=cmd_dispatch_hold)

    p = sub.add_parser("dispatch",
                       help="the sole lifter's explicit dispatch "
                            "path (spec 051): held jobs only, "
                            "every ordinary gate still binds")
    p.add_argument("job", help="job id or key")
    p.add_argument("--sole-lifter", required=True)
    p.set_defaults(fn=cmd_dispatch)

    p = sub.add_parser("sweep")
    p.set_defaults(fn=cmd_sweep)

    p = sub.add_parser("host-resume",
                       help="clear a host's dispatch holds — the "
                            "going-down hold and "
                            "the drain hold; Phase-1 "
                            "stand-in for the recovery "
                            "handshake)")
    p.add_argument("host", help="config host name, e.g. desktop")
    p.set_defaults(fn=cmd_host_resume)

    p = sub.add_parser("reboot",
                       help="request a controlled reboot of a host "
                            ": refuses while jobs "
                            "are active unless --force; writes the "
                            "going-down record before signaling; "
                            "exit 3 = refused, 4 = host unreachable")
    p.add_argument("--host", required=True,
                   help="config host name, e.g. desktop")
    p.add_argument("--force", action="store_true",
                   help="reboot even with active jobs on the host "
                        "(they are annotated interrupted; nothing "
                        "is cancelled or re-dispatched)")
    p.add_argument("--delay", type=int, default=None,
                   help="grace delay in seconds before the host "
                        "goes down (default: reboot.grace_s, 60)")
    p.add_argument("--requested-by", default=None,
                   help="chat id requesting the reboot (recorded "
                        "in the ledger)")
    p.set_defaults(fn=cmd_reboot)

    p = sub.add_parser("drain",
                       help="drain one host: "
                            "hold its dispatch, signal its running "
                            "jobs to checkpoint, wait out the "
                            "window (drain.window_s / per-lane "
                            "overrides), and print the CLEAN / "
                            "INTERRUPTING verdict; exit 0 = CLEAN, "
                            "1 = INTERRUPTING, 2 = usage error. "
                            "Host-scoped: distinct from the "
                            "pipeline drain of `gk pause --drain` "
                            ", which it composes with")
    p.add_argument("--host", required=True,
                   help="config host name, e.g. desktop")
    p.add_argument("--window", type=float, default=None,
                   help="checkpoint window in seconds for every "
                        "lane (default: config drain section)")
    p.add_argument("--requested-by", default=None,
                   help="chat id requesting the drain (recorded "
                        "in the ledger)")
    p.set_defaults(fn=cmd_drain)

    p = sub.add_parser("power",
                       help="controlled power for one host "
                            "(spec 042): --action reboot | "
                            "poweroff | cancel, Linux route "
                            "first, drain-before-signal, an "
                            "audit record per action, and a "
                            "closing verdict from the host's "
                            "observed state — never from the "
                            "signal. Exit 0 = signaled / "
                            "scheduled / cancel reported, "
                            "1 = signal failed or NOT-"
                            "CANCELLABLE, 2 = usage error, "
                            "3 = refused, 4 = unreachable")
    p.add_argument("--host", required=True,
                   help="config host name, e.g. tower-compute")
    p.add_argument("--action", required=True,
                   choices=("reboot", "poweroff", "cancel"),
                   help="the power action; cancel targets the "
                        "host's open action (or --id)")
    p.add_argument("--id", default=None,
                   help="for --action cancel: the power "
                        "action record id to cancel")
    p.add_argument("--delay", type=int, default=None,
                   help="OS grace delay in seconds before the "
                        "action fires (default: reboot.grace_s, "
                        "60); 0 fires immediately and carries "
                        "no abort handle")
    p.add_argument("--at", default=None,
                   help="schedule instead of signaling now: "
                        "an ISO timestamp at which the action "
                        "fires (route and drain accounting "
                        "re-proven then); a scheduled action "
                        "can be withdrawn outright")
    p.add_argument("--confirm", default=None,
                   help="poweroff only: repeat the host name "
                        "to confirm — the gate that keeps a "
                        "poweroff from being a typo")
    p.add_argument("--drain", action="store_true",
                   help="run the spec 011 host drain first "
                        "and let its verdict gate the signal "
                        "(an UNCHECKPOINTED job refuses the "
                        "action unless --force overrides)")
    p.add_argument("--force", action="store_true",
                   help="proceed despite active jobs; "
                        "requires --override-reason")
    p.add_argument("--override-reason", default=None,
                   help="why the override is right; recorded "
                        "in the action record and the ledger")
    p.add_argument("--requested-by", default=None,
                   help="chat id requesting the action "
                        "(required; part of the audit record)")
    p.set_defaults(fn=cmd_power)

    p = sub.add_parser("downtime",
                       help="the fleet downtime record "
                            "(spec 042): hand-file a record "
                            "for a host, or --escalate it to "
                            "NEEDS-PHYSICAL, or --close it")
    p.add_argument("--host", required=True,
                   help="config host name")
    p.add_argument("--note", default=None,
                   help="a note carried on the record (the "
                        "hand-filing's account, or the close "
                        "account with --close)")
    p.add_argument("--escalate", action="store_true",
                   help="flip the open record to "
                        "NEEDS-PHYSICAL (named owner + on-site "
                        "checklist attach; the one downtime "
                        "push, main chat only)")
    p.add_argument("--close", action="store_true",
                   help="close the open record as "
                        "RECOVERED-UNASSISTED with --note as "
                        "the closing account")
    p.add_argument("--requested-by", default=None,
                   help="chat id acting (recorded)")
    p.set_defaults(fn=cmd_downtime)

    p = sub.add_parser("wol",
                       help="wake-on-LAN (spec 042 FR-010): "
                            "one wake attempt for a host via "
                            "its configured LAN-resident "
                            "sender, and the host's wake "
                            "standing (CONFIGURED / PROVEN / "
                            "FAILED / NOT-CONFIGURED). A wake "
                            "is an attempt — it is proven only "
                            "by the host's observed return")
    p.add_argument("--host", required=True,
                   help="config host name")
    p.set_defaults(fn=cmd_wol)

    p = sub.add_parser("status")
    p.add_argument("--repo", action="store_true",
                   help="also show project-repo CI + Dependabot health")
    p.set_defaults(fn=cmd_status)

    p = sub.add_parser("snapshot",
                       help="print the fleet "
                            "snapshot as one JSON object on "
                            "stdout, derived by the gatekeeper's "
                            "own ordering and admission code "
                            "(the fleet-status publisher's "
                            "primary source)")
    p.set_defaults(fn=cmd_snapshot)

    p = sub.add_parser("profile",
                       help="render the lane profiles; "
                            "switching the active profile "
                            "is a config edit, not a runtime verb. "
                            "'gk profile suggest' drafts a new "
                            "profile from a host capability "
                            "snapshot and "
                            "applies nothing")
    p.add_argument("--list", action="store_true",
                   help="list every profile with its lane count")
    p.add_argument("--show", action="store_true",
                   help="show one profile's lanes in detail")
    p.add_argument("--suggest", action="store_true",
                   help="draft a lane profile for one host from "
                        "its capability snapshot, with the "
                        "reasoning printed as comments; same as "
                        "'gk profile suggest'. Never applied")
    p.add_argument("--host", default=None,
                   help="suggest: the host whose capability "
                        "snapshot to draft from (default: the "
                        "active profile's host, when it has "
                        "exactly one)")
    p.add_argument("--name", "--profile-name", dest="profile_name",
                   default=None,
                   help="suggest: name for the drafted profile "
                        "(default: <host>-suggested)")
    p.add_argument("--out", default=None,
                   help="suggest: write the draft to this path "
                        "instead of stdout; refused when the "
                        "path exists or is the live config file")
    p.add_argument("name", nargs="?", default=None,
                   help="profile to show (default: the active "
                        "one); the word 'suggest' drafts a new "
                        "profile instead (see --suggest)")
    p.set_defaults(fn=cmd_profile)

    p = sub.add_parser("probe-host",
                       help="record a host capability snapshot "
                            " for auto routing: "
                            "dispatch the probe through the door "
                            "where a transport exists, or --ingest "
                            "a probe report produced on the host")
    p.add_argument("--host", required=True)
    p.add_argument("--ingest", default=None,
                   help="path to a SYNCYARD_PROBE report file to "
                        "parse and store")
    p.set_defaults(fn=cmd_probe_host)

    args = ap.parse_args(argv)
    os.makedirs(QUEUE_DIR, exist_ok=True)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
