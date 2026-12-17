# Feature Specification: Indexed Submit

**Status**: **Implemented locally 2026-12-17, not deployed.** Nothing
in this change deploys to, or dispatches work on, any live machine.

## The gap

`gk submit` parsed the whole queue twice (the duplicate-key check,
then the read-back) and `gk adopt` once, although only an active
record can hold a duplicate key or run id. On a queue with thousands
of completed records every submission read the whole history, and
under storage contention that took 35 to 145 seconds before the job
existed. The duplicate check was also unlocked, so two concurrent
submits of one key could both pass it, and the bulk loader skipped
unreadable records, so a husk could hide the active duplicate.

## Requirements

- **FR-001 — The active set is indexed by exact file identity.**
  Records proved inactive are cached beside the queue by device,
  inode, size, mtime_ns and ctime_ns, and revalidated by stat on
  every scan. Any rewrite, including one preserving size and mtime,
  changes ctime or inode and is parsed again; a record rewritten
  mid-read is re-read, and one that keeps changing refuses the scan.
  The cache path is derived from `QUEUE_DIR` and the cache names its
  queue, so no fixture or second queue can share it. A missing,
  unreadable, malformed or foreign index is rebuilt by one full
  parse, loudly, never trusted; a failed index save is loud and
  costs only speed.
- **FR-002 — Unprovable refuses.** An unreadable, non-object or
  id/state-less queue record refuses submit and adopt whole with
  exit 5, naming the record, and queues nothing: it could be the
  active duplicate. Reporting paths keep the bulk loader's
  skip-loudly rule; only the doors that create active work fail
  closed.
- **FR-003 — One submit at a time, locked re-read, own read-back.**
  Submit and adopt hold a submit lock (never the sweep lock: a
  submission must not queue behind a sweep) for the check and the
  save, the indexed duplicate check runs again immediately before
  the save, and the read-back opens only the record just written,
  verifying id, key, active state and script hash. The dispatch
  duplicate script-hash gate is unchanged.
- **FR-004 — Preservation.** Sweep, dispatch admission, lanes,
  workflows, ceilings, verdicts and API discipline are untouched.
  Old code ignores the index and the lock file, so rollback is the
  old file alone.

## Test cases

- TC-1 (FR-001, FR-002): battery `gatekeeper/test_indexed_submit.py`
  — warm history opened zero times, active duplicate refused and
  inactive key free, same-size mtime-preserved rewrite re-parsed,
  corrupt and foreign index rebuilt loudly with the duplicate still
  seen, unreadable husk exit 5 with nothing queued.
- TC-2 (FR-003): the same battery — a duplicate written by the lock
  holder while a submit waits is seen by the locked check, adopt
  refuses an active run id, and a tampered read-back exits 4.
- TC-3 (FR-004): the full gatekeeper battery plus CI; diff audit
  shows no admission or sweep change.

## Accepted limits

The first submit after deployment, or after the index is lost,
parses the queue once to warm it; operators may warm it deliberately
while quiesced. Mutators outside the submit lock (sweep state
changes, cancel, internal signal jobs) can still change a record
between the pre-save recheck and the save, a window of milliseconds
that the old unlocked code held open for the whole parse; a job
finished mid-submit can cause a safe duplicate refusal, retried by
the caller. A sweep still loads the records its own passes need.
