# Feature Specification: Sole-Lifter Dispatch Hold and Harvest Gap

**Status**: **Implemented locally 2026-12-16, not deployed.** Nothing
in this change deploys to, or dispatches work on, any live machine.

## The gap

A job that only one named operator may dispatch, after gates the
gatekeeper does not itself verify, had no machine-readable way to
say so. The restriction lived in prose outside the queue, so the
ordinary sweep saw an ordinary submitted record and dispatched it
the moment capacity freed. Exact-once (spec 050) made that claim
clean; nothing made it the right claimant.

Separately, a queue completion long after its run finished was
indistinguishable from a long run: the watch pass read the run's
`updatedAt` in its batched list and discarded it, so scheduler
absence and payload runtime shared one timestamp pair.

## Requirements

- **FR-001 — The hold is a queue field and fails closed.** The mere
  presence of `dispatch_hold` on a record means held. A well-formed
  hold is an object with a valid `sole_lifter` name, a parseable
  `set_at`, `set_by` of `submit` or `operator`, an optional short
  `reason`, and no unknown keys. Anything else present — null, a
  string, a missing lifter, a bad stamp — is malformed and
  dispatches for nobody. The ordinary dispatch pass skips held jobs
  (and never auto-routes them), and `dispatch_one` re-checks the
  hold on the disk record under the sweep lock before any `gh`
  call, whoever called it (`dispatch_refused_hold`). Snapshot and
  status issues mark held and malformed records.
- **FR-002 — Safe ways to set it.** `gk submit --sole-lifter NAME
  [--hold-reason TEXT]` writes the hold in the first saved record,
  so no sweep can ever see the job unheld. `gk dispatch-hold JOB
  --sole-lifter NAME` sets it on a still-submitted job under the
  sweep lock against a fresh disk read, never overwriting an
  existing hold. Lane-pinned, non-maintenance jobs only: auto
  routing and maintenance bypasses do not compose with a named
  lifter. Clearing a well-formed hold requires naming its exact
  lifter; clearing a malformed one requires an explicit
  `--malformed`. Every act ledgers.
- **FR-003 — One explicit lift path, ordinary gates intact.**
  `gk dispatch JOB --sole-lifter NAME` refuses unheld jobs (it is
  no bypass door for ordinary work), malformed holds, and any
  lifter but the named one. Under the sweep lock it applies the
  shared API budget stand-down, then runs the ordinary dispatch
  pass restricted to that one job: pause/stop, host holds, lane
  locks, the active cap, lane serialization, the duplicate check,
  and the script-hash refusal all still bind, other jobs are
  untouched, and no run list is read. A deferred lift leaves the
  hold standing; a lift ledgers lifter and run.
- **FR-004 — Harvest gap is recorded, at no API cost.** The watch
  pass stores `run_updated_at` from the read it already made and,
  at queue completion, `harvest_gap_s` (run update to queue
  completion) on the record and in a `harvest_gap` ledger event.
  This measures a late harvest; it cannot prevent one. The
  Future dispatches also carry a top-level `timings` dict
  (`job-timings/1`, backend `syncyard`), created at the dispatch
  claim: `claim_at`, `dispatch_call_started_at` and
  `dispatch_call_returned_at` around the one workflow-dispatch
  call, log-fetch start/return when the closure fetches, and
  `queue_closed_at` inside the closure mutation immediately
  before the save, all millisecond ISO on the gatekeeper clock.
  Closure merges into an existing dict only; nothing is
  backfilled. `payload_started_at_ms` and
  `payload_finished_at_ms` stay null: no runner wrapper returns
  payload exec/exit today, and GitHub run times are not
  substitutes. The
  gatekeeper harvests only when its scheduler invokes the sweep,
  so operators must bound anything scheduled ahead of the sweep
  (hard timeouts on auxiliary steps, a run budget near the sweep
  cadence) rather than let one stalled occurrence coalesce the
  next several.
- **FR-005 — Preservation.** Unheld records dispatch, watch, and
  complete exactly as before apart from the two added completion
  fields. No workflow, trigger, runner, ceiling, verdict, or API
  discipline change; hold refusals make no `gh` call, and the
  explicit path reads the free rate-limit endpoint and no run list.

## Test cases

- TC-1 (FR-001, FR-002): battery `gatekeeper/test_dispatch_hold.py`
  — hold in the submit record, auto/maintenance/invalid refused,
  ordinary pass skips held and flows unheld, `dispatch_one` refuses
  no lifter, wrong lifter, and five malformed shapes with zero fake
  `gh` calls, operator set/overwrite/clear rules, foreign lock,
  snapshot and issue marks.
- TC-2 (FR-003): the same battery — unheld, wrong-lifter and
  malformed explicit dispatches refused, budget stand-down and lane
  serialization defer with the hold standing, the named lifter then
  dispatches exactly that job and the lift ledgers.
- TC-3 (FR-004): the same battery — a completed run records the
  exact `run_updated_at` and `harvest_gap_s`, ledgered, with no
  extra call; timings are created at the claim with the dispatch
  call bracketed and payload stamps null, a legacy completion is
  never backfilled, and closure stamps log fetch and queue close.
- TC-4 (FR-005): the full gatekeeper battery on real disk, plus CI.

## Accepted limits

The lifter name is an operator discipline token, not a credential:
anyone who can run the gatekeeper against the queue can read the
name off the record and pass it. The hold stops the ordinary sweep
and accidental or uncoordinated lifts; it is not access control,
and the gates a lifter must verify first remain the lifter's. A
process still running older gatekeeper code does not honor the
field, so deployers hash-verify every copy that can dispatch a
queue before relying on a hold. `run_updated_at` is GitHub's last
run update, a close bound on run completion, not a payload end
timestamp.
