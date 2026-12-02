# Feature Specification: The Staging Store — Fleet-Owned Large-File Harvest

**Status**: **Implemented** (gatekeeper harvester in
gatekeeper/gk.py; battery gatekeeper/test_staging.py, 24 checks,
ALL PASS — the battery's config-fixture defect was fixed by the
2026-12-02 enforcement change). Landed in this repo by that
change from the design record STAGING-STORE-SPEC-2026-11-09.md
and the build record (Desktop Access program folder); the design
spec's open questions were settled as drafted (2 MB threshold,
24 h TTL, 20 GB cap, no plaintext credentials ever).

## The gap

Fleet jobs produce files on execution hosts that the gatekeeper
must harvest. Riding GitHub Actions artifacts failed in
production on 2026-11-08/09: a 190-artifact, 952,436,932-byte
backlog under the 90-day default retention exhausted the account
artifact quota, uploads were refused fleet-wide, and GitHub's
usage recalculation kept uploads blocked for hours after the
pool had been purged. The staging store is the fleet-owned
replacement for the large-file half of that route: a dedicated
staging area on mini-server where hosts push files and the
gatekeeper pulls them over the tailnet, with harvest-then-delete
and a short TTL.

## Requirements

- **FR-001 — The 2 MB threshold.** Files of 2 MB (2,000,000
  bytes, as the file sits on the host) or smaller do not use the
  store; they ride run logs or the backchannel. Files over 2 MB
  must use the store and must not be uploaded as Actions
  artifacts.
- **FR-002 — No plaintext credentials, ever.** Secrets, keys,
  tokens, session files and credential stores never stage in
  plaintext, at any size. The default rule is stronger:
  credential material moves only by the owner's existing
  approved routes, not by this store.
- **FR-003 — Architecture.** A dedicated directory
  (/srv/syncyard-staging/) on mini-server owned by a dedicated
  unprivileged `staging` user; hosts push and the gatekeeper
  pulls over SSH/SFTP, reached only over the tailnet by MagicDNS
  name (never by fixed IP). It installs no new daemon and starts
  no new persistent process anywhere. One SSH keypair per
  producing host; the staging account is locked to the staging
  directory; the gatekeeper holds its own key for pull and
  delete.
- **FR-004 — Naming and the meta record.** Each staged file
  lives under a staging key built from the gatekeeper job id:
  `<job-id>/<filename>` plus `<filename>.meta.json` (job id,
  source host, filename, byte count, sha256, push timestamp).
  The meta file is written last and is the push's completion
  record; a file without its meta is an incomplete push and is
  invisible to the harvester.
- **FR-005 — Push lifecycle.** The producing job computes bytes
  and sha256 on the host, transfers the file as `<filename>.part`
  then renames it in place (a partial push never looks complete),
  writes the meta, and prints the marker line
  `STAGED_FILE job=<job-id> name=<filename> bytes=<n> sha256=<hex>`
  to its run log. The marker is the notification; no new channel
  is needed.
- **FR-006 — Pull, verify, conditional delete.** The gatekeeper
  claims the staged pair before pulling (claim-before-pull
  ordering), recomputes sha256 after pull, and a transfer is
  done only when the pulled hash matches the recorded hash —
  the hash is the payload verdict for the transfer. On match it
  records `staging_harvested`, then deletes the staged pair
  remotely only after the verdict state is durably on record,
  and only when a re-pulled meta is byte-identical to the meta
  the harvest verified against.
- **FR-007 — TTL and the sweeper.** TTL is 24 hours from the
  push timestamp. A systemd timer on mini-server
  (syncyard-staging-sweep.timer, hourly) deletes expired job
  directories and logs each deletion, whether or not the
  gatekeeper is alive, leaving tombstones the harvester reads.
- **FR-008 — Caps, fail closed.** Per-file cap 4 GB (refused at
  marker validation and at push planning); store cap 20 GB
  total. At the cap, pushes fail closed (`STAGE_REFUSED_CAP`),
  staged content is never evicted early to make room, and the
  daily-health check reports the cap state.
- **FR-009 — Failure modes are verdicts, never silence.** Host
  down at push: the job prints `STAGE_FAIL_HOST_DOWN` and the
  file stays on the host (the grab artifact route remains the
  named fallback within quota, recorded `STAGE_FALLBACK_ARTIFACT`).
  Host down at pull: the harvest defers (FR-011). Hash mismatch:
  pulled bytes are not delivered; the staged copy moves to
  quarantine under a 7-day operator hold and the ledger records
  `staging_hash_mismatch` with both hashes. Partial push: never
  staged, invisible. Expired before pull: `staging_expired`.
  Absence with no tombstone or quarantine trace: `staging_missing`.
  A duplicate push whose newer meta matches the pulled bytes
  requeues the entry (duplicate-push race), never quarantines.
- **FR-010 — Marker validation at init.** STAGED_FILE markers
  are grammar-checked (job id match, filename grammar, sha256
  grammar, byte range) when a job's staging entries are
  initialized; refused markers are ledgered (`staging_refused`)
  with the reason. Identical duplicates collapse to one pending
  entry; conflicting duplicates become a hash_mismatch entry,
  never last-wins.
- **FR-011 — Defer discipline.** Transport-class failures
  (store down, truncated pull) leave the entry pending with an
  incremented attempt count and a `staging_deferred` ledger
  line; a truncated pull is a size mismatch defer, never a
  quarantine. At the escalation bound the entry leaves the
  pending set as deferred_escalated for a human, not an infinite
  retry drip.
- **FR-012 — Attempt re-derivation, pass shape, pushes.** When a
  job's run attempt changes, its staging entries are re-derived
  from the new attempt's markers (`staging_attempt_changed`).
  A harvest pass processes one job by default (the sweep's
  cadence); `gk staging-run` runs a pass by hand. Terminal
  staging verdicts (hash mismatch, expired, missing) render as
  pushes in the gatekeeper outbox to the job's notify chat.

## Test cases

The battery is gatekeeper/test_staging.py (24 checks, run in
CI), driving the real harvester against an in-memory fake of
the store; its sections are the acceptance tests:

- TC-1 (FR-010): marker validation — identical duplicates
  collapse to one pending entry; five refused markers ledgered
  with reasons; conflicting duplicates are a mismatch entry.
- TC-2 (FR-004, FR-006): happy harvest — claim put precedes the
  data get; landed bytes exact; staged pair and claim deleted
  remotely; `staging_harvested` + `staging_deleted` ledgered.
- TC-3 (FR-011): transport failure defers — entry stays pending,
  attempts=1, `staging_deferred` ledgered, no mismatch.
- TC-4 (FR-011): truncated pull defers as pull_size_mismatch;
  the staged copy is untouched, nothing quarantined.
- TC-5 (FR-009): clean full-length pull with the wrong hash —
  entry hash_mismatch with both hashes ledgered; bytes
  quarantined; nothing delivered.
- TC-6 (FR-009): meta/marker disagreement is the mismatch path
  with NO data pull.
- TC-7 (FR-006): a symlinked staged file is refused at harvest,
  never pulled.
- TC-8 (FR-007, FR-009): absence resolution — a tombstone earns
  staging_expired; bare absence is staging_missing; a pair found
  in quarantine resolves as hash_mismatch (found_in_quarantine).
- TC-9 (FR-012): attempt change is ledgered and entries are
  re-derived from the new attempt's markers.
- TC-10 (FR-009): duplicate-push race — pulled bytes matching
  the newer meta requeue the entry; no quarantine.
- TC-11 (FR-012): pass limit — limit=1 processes exactly one
  job.
- TC-12 (FR-012): outbox — mismatch/expired/missing pushes
  render for the job's notify chat.
