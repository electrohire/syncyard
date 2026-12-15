# Feature Specification: Exact-Once Dispatch Guard

**Status**: **Canonical fix implemented 2026-12-15.** This change
lands the guard bytes already hash-pinned for deployment
(`gatekeeper/gk.py`
`f089e55331288658564c94f0e9ca600b6f58b818bb0fa08d7e77dfc7c0769500`,
from base
`f5936f0130aad635de9ff5eb732ce9f740a69d6452d7acf2dd889d4885b4b9a4`)
so a repository deploy cannot revert them. Nothing in this change
deploys to, or dispatches work on, any live machine.

## The gap

`dispatch_one` set `state=dispatching` before its `gh` call, but it
trusted the in-memory record its caller held. The sweep loads jobs
under the sweep lock; an unlocked caller importing the gatekeeper
(an operator lift, a status mirror) could dispatch a stale record
in any state. Once another dispatcher could claim a queued record
by writing it on disk, that stale copy was a double-run path: the
claim existed on disk and `dispatch_one` never looked.

Dispatch is therefore a claim on the disk record, whoever calls it.

## Requirements

- **FR-001 — Dispatch holds the sweep lock.** A `dispatch_one`
  caller whose process does not hold `.sweep.lock` acquires it
  first and releases it afterwards, exception included; a fresh
  foreign lock defers the dispatch (`False`, foreign lock intact).
  A caller already holding the lock in-process passes straight
  through. A held flag whose lock directory has vanished is
  dropped and the lock reacquired, never trusted.
- **FR-002 — Dispatch re-reads and refuses claimed records.**
  Under the lock, `dispatch_one` re-reads the queue record from
  disk and dispatches only `submitted` with a lane set, no
  `run_id`, and no `backend`. Anything else — claimed by another
  backend, dispatched, cancelled, lane-less, or carrying a run —
  is refused with no `gh` call and a `dispatch_refused_claimed`
  ledger event; a missing or unparseable record is refused.
  Unsaved in-memory mutations are discarded: the disk record
  replaces the caller's copy before `dispatching` is saved, still
  under the lock, before `gh`. Exact-once, not priority: whoever
  claims first under the lock owns the job.
- **FR-003 — One release path.** Every sweep-lock release goes
  through `release_lock()` (the dispatch guard, `cmd_sweep`,
  `cmd_staging_run`), which resets the in-process held flag and
  removes only a lock this process holds. It is a no-op otherwise:
  it never removes another process's lock. The only remaining
  direct lock-directory removal is stale-lock steal in
  `acquire_lock`, which is not a release.
- **FR-004 — Preservation.** Lane and capacity gates, script-hash
  refusal (spec 049), workflows, ceilings, marker verdicts, API
  discipline, and exit semantics are unchanged. No workflow,
  trigger, or runner registration changes. The golden battery's
  dispatch fixture now persists its throwaway queue record before
  dispatch, exactly as submit would; its assertions are unchanged.

## Test cases

- TC-1 (FR-001, FR-003): battery `gatekeeper/test_dispatch_guard.py`
  — unlocked dispatch acquires and frees lock and flag; a fresh
  foreign lock defers and stays intact; `release_lock` on a
  foreign lock is a no-op; acquire, release, then dispatch
  reacquires; a vanished lock directory reacquires; `cmd_sweep`
  and `cmd_staging_run` finally release lock and flag; an
  exception inside the `gh` call frees both.
- TC-2 (FR-002): the same battery, with a stale clean in-memory
  copy and a fake `gh` — backend-claimed, run-id, lane-less,
  dispatched, cancelled, and missing records are all refused with
  zero `gh` calls.
- TC-3 (FR-004): the full gatekeeper battery on real disk (never
  a small tmpfs: the staging battery's free-space gate needs real
  headroom), including the golden battery with its persisted
  fixture and unchanged assertions, plus CI.

## Accepted limits

The pre-existing stale-lock steal is unchanged: a lock older than
`lock_stale_min` may be stolen, and the former holder's in-process
flag cannot tell a recreated lock directory from its own. Once a
claim is on disk the FR-002 predicate refuses it regardless of lock
ownership, so that window is pre-claim only. The guard also proves
nothing about another machine's copy of the gatekeeper, a process
still running older code, or a caller that saves a stale record
over the queue file before calling `dispatch_one`; deployers hash-
verify every copy that can dispatch a queue, and callers must not
save stale records. External scripts that `acquire_lock()` should
release through `release_lock()`, not remove the directory directly.
