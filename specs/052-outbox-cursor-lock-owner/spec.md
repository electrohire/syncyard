# Feature Specification: Outbox Byte Cursor and Sweep-Lock Owner

**Status**: **Implemented locally 2026-12-16, not deployed.** Nothing
in this change deploys to, or dispatches work on, any live machine,
and it enables no admission switch.

## The gap

Every outbox read rescanned the whole append-only ledger from the
first line and parsed the whole queue, however few events were
unread, so a bounded notification step got slower as history grew.
A torn final ledger append could also be counted and acked past
before its terminating newline arrived. Separately, a sweep that
found the sweep lock held could not say who held it, so contention
and a crashed holder looked the same.

## Requirements

- **FR-001 — The outbox cursor seeks, and the line stays the
  authority.** Cursor and read markers become `{"line": N,
  "byte": B}`. The byte offset is only an accelerator: it is used
  only when it still lands on a line boundary within the snapshot
  size taken once for the read, and a bad, truncated, or oversize
  byte falls back to the line number and a full scan. Legacy
  line-only markers keep working. Only newline-terminated lines
  are consumed, so a torn final append is re-read whole next pass
  instead of being acked past. An ack still covers only what the
  last plain read observed, a missing or invalid read marker still
  refuses, and `--force-ack` remains the explicit override. Old
  code reads only `line`, so rollback ignores the new field.
- **FR-002 — The outbox loads only the records its unread events
  name.** `save_job` writes every record at `job_path(id)`, so a
  named record is one open, not a parse of the whole queue. Ids
  that are not plain record names, unreadable records, and records
  whose own id disagrees with the filename are skipped. Events
  that carry their notice address on the event itself still flow.
  The audit battery's outbox fixture now writes real queue records
  through `save_job` instead of stubbing the bulk loader, with
  every assertion unchanged.
- **FR-003 — Sweep-lock contention names its holder, best effort.**
  Owner attribution (pid, verb, start time, and the lock
  directory's mtime) lives in a sibling file, never inside the
  lock directory: stale steal and release, including an external
  dispatcher's release, are bare `os.rmdir` calls a file inside
  would break permanently. The mtime stamp keeps a crashed
  holder's record from being attributed to a later foreign holder.
  A skipped sweep names the owner, or says the owner is unknown.
  Attribution never gates the lock itself, and no signal handler
  releases a lock mid-call.
- **FR-004 — Preservation.** Dispatch admission is unchanged: the
  dispatch pass and `dispatch_one` semantics are not edited by
  this change. The new battery pins the existing behavior on
  fixtures only — the global cap can starve an idle lane,
  `LANES_LIVE` frees an idle lane while a saturated lane still
  waits, a dispatched record carrying an external backend label
  counts against its lane exactly as any other holding record
  does (holding is decided by state and run status, not by the
  backend label), lane concurrency caps bind, and maintenance
  keeps its existing bypass. No workflow, trigger, runner,
  ceiling, verdict, or API discipline change, and no admission
  switch is created.

## Test cases

- TC-1 (FR-001, FR-002): battery `gatekeeper/test_pause_fix.py`
  — init at end with no replay, legacy line marker gaining a
  byte, ack covering only the observed read, refusal without a
  read marker and the explicit force path, torn final append,
  bad and oversize byte fallback, named-job loads with path
  safety and id-mismatch skip, non-job events, unicode and
  garbage lines; plus `gatekeeper/test_audit_fixes.py` unchanged
  in its assertions on the real-record fixture.
- TC-2 (FR-003): the same battery — owner record as a sibling
  with the lock directory left empty and removable, release
  removing both, a stale owner record not attributed to a foreign
  holder, and a held lock still refused.
- TC-3 (FR-004): the same battery's admission fixtures, the full
  gatekeeper battery on real disk, plus CI.

## Accepted limits

The byte offset accelerates the ledger read; it does not index the
queue, and a sweep still loads the records its own passes need.
A queue record whose filename and internal id disagree is skipped
by the outbox where the bulk loader would have surfaced it under
its internal id; such a record is corrupt or foreign under the
`save_job` invariant. Lock attribution is best effort: a foreign
holder that writes no owner file, or a failed owner write, reads
as unknown, and the stale-lock steal remains the recovery path.
Whether and how to use `LANES_LIVE` on a given fleet stays an
operator decision this change does not make.
