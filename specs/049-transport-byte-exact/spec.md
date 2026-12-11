# Feature Specification: Byte-Exact Script Transport

**Status**: **Canonical fix implemented 2026-12-11; live door
deploy and actual-lane probe still owed.** FR-005 is
`partially_supported` until the door carries these bytes and a
non-act probe on the actual lane prints a `$0` hash equal to its
pre-registered local hash. Nothing in this change deploys the
door or dispatches a job.

## The gap

Every live execute transport altered script bytes. Measured
2026-12-11 after a hash-pinned job refused in its own preflight:
an 11,908-byte script with exactly one trailing LF arrived as
11,907 bytes, because linux.yml and linux-long.yml assigned the
decoded script through bash command substitution (which strips
all trailing newlines and drops NUL bytes) and then wrote it with
`printf '%s'`. run.yml round-tripped the bytes through a UTF-8
string (lossy for invalid UTF-8) and `Set-Content` appended a
newline. wsl.yml round-tripped through a UTF-8 string and rewrote
every CRLF to LF, including inside literals and heredocs. The
queue's `script_sha256` proved the submitted local file, not the
runner bytes, and dispatch re-read `script_path` without comparing
it to that hash, so a file changed between submit and dispatch
was silently sent under the old recorded hash.

docker.yml and macos.yml (canonical only, not on the live door)
already decoded directly to file. grab.yml carries no script.
The backchannel already wrote the signed body as bytes and
hash-checked it; this spec brings the workflow transport to the
same discipline, and only that.

Scope is minimal and stated as a hard boundary: **only decode
bytes and dispatch identity change.** No new workflow input (no
`cmd_sha256`), no append-a-newline hack, no exit or registry
cleanup change, and no change to ceilings, lanes, timeout,
concurrency, cwd, env, registry, or exit semantics. In
particular linux-long.yml stays at `timeout-minutes: 7200` on its
existing lane contract, linux.yml at 1440, and the pre-existing
wrinkle that GitHub's `shell: bash` (`-eo pipefail`) exits before
registry removal on a non-zero job is preserved, not quietly
fixed in a byte change.

## Requirements

- **FR-001 — Linux decodes directly to file.** linux.yml and
  linux-long.yml decode `CMD_B64` with `base64 -d > "$f"` at the
  point the command substitution stood, before the running-job
  registry, so invalid base64 still fails pre-registry. The later
  variable write is deleted. No-LF, one LF, many trailing LFs,
  CRLF, UTF-8, invalid UTF-8, NUL, and large scripts are the
  submitted bytes on the runner.
- **FR-002 — PowerShell keeps bytes.** run.yml keeps
  `[Convert]::FromBase64String` bytes (decoded before the
  registry) and `[IO.File]::WriteAllBytes` them; wsl.yml writes
  the decoded bytes directly at its existing pre-registry point.
  No UTF-8 string, no `Set-Content` job script, no invented
  newline. **Explicit consequence:** wsl.yml no longer rewrites
  CRLF to LF. Transport is byte-exact, so CRLF scripts are the
  submitter's bytes and a CRLF-authored bash script will fail in
  bash exactly as it would locally; authors submit LF for bash.
  A UTF-16-BOM PowerShell script likewise arrives intact for
  pwsh to detect, and non-UTF-8 bytes are delivered unmangled.
- **FR-003 — Dispatch proves identity.** The gatekeeper reads a
  non-grab script once at dispatch, re-hashes that buffer, and
  on any mismatch with the recorded `script_sha256` — a missing
  recorded hash included — refuses that job loudly: no `gh`
  call, the record returns to submitted with
  `last_dispatch_error` naming recorded and actual hashes, a
  `dispatch_refused_script_hash_mismatch` ledger event, and a
  REFUSED line on stderr. It never dispatches changed bytes
  under the old hash and never silently re-hashes. The verified
  same buffer is what is base64-encoded. Restoring the submitted
  bytes revives the job on a later sweep, as with an unreadable
  script; the rest of the pass continues.
- **FR-004 — Preservation.** Timeouts (linux-long 7200, linux
  1440, run/wsl/docker/macos 360, grab 10), lane-addressed
  `runs-on`, input contracts, cwd defaults and working
  directories, env, hold file, running-job registry, checkout,
  job invocation, and exit lines are unchanged, and no workflow
  gains a concurrency block. docker.yml, macos.yml, and grab.yml
  are byte-unchanged in this change. The vendored door-linux
  fixture body is the new canonical linux.yml byte-for-byte, its
  header stating plainly that the door deploy and its commit pin
  are still owed.
- **FR-005 — The live act (owed).** After this change merges,
  the door repo receives the shared workflows byte-identical
  (its CI count and parity gate fixed in that act), the deployed
  gatekeeper copy is synced and hash-verified, the live
  linux-long.yml is re-read first-hand (hash, ceiling 7200, lane,
  timeout/concurrency/cwd semantics), and a non-act actual-lane
  probe of at least 11,908 bytes, exactly one trailing LF, a
  line of at least 764 bytes, and the special-character
  repertoire prints its `$0` SHA-256, byte count, tail bytes,
  hostname, and exit against a hash pre-registered before
  dispatch. Until then no hash-pinned work may rely on the live
  transport being byte-exact.

## Test cases

- TC-1 (FR-001, FR-002): battery runner/test_spec049.py extracts
  the actual decode lines from every execute workflow (never
  retyped) and byte-compares the decoded file for no-LF, one LF,
  multiple trailing LF, CRLF, lone CR, UTF-8, BOM, invalid
  UTF-8, NUL, quotes/`$`/backslashes with a heredoc, a script of
  at least 11,908 bytes with a line of at least 764 bytes, and
  empty; invalid base64 fails on the GNU and PowerShell routes.
  NUL and invalid UTF-8 are decode-to-file comparisons, not
  executions.
- TC-2 (FR-001, FR-002): the same battery runs the whole
  extracted linux/linux-long/macos Execute bodies for the
  executable cases and matches the printed `$0` SHA-256 to the
  submitted bytes; under pwsh it parse-gates the run/wsl Execute
  bodies and matches `$PSCommandPath` self-hashes for no-LF,
  one-LF, multi-LF, and CRLF PowerShell jobs.
- TC-3 (FR-003): the same battery through a temp gatekeeper
  queue with gh stubbed — a script changed after submit refuses
  without a gh call, stays submitted with its recorded hash
  kept, and ledgers the mismatch; restoring the bytes dispatches
  with byte-exact `cmd_b64`; a record with no hash refuses.
- TC-4 (FR-004): the same battery's static contract — no command
  substitution of a decoded script, no UTF-8 string or
  `Set-Content` job script, no CRLF rewrite, no `cmd_sha256`, no
  concurrency, exact timeouts including linux-long 7200, exact
  input lists, lane/cwd/env/registry/exit pins, decode before
  registry, docker/macos direct, grab scriptless, fixture body
  byte-identical.
- TC-5 (FR-005): live, after the merge — door deploy, gatekeeper
  sync, live door reread, and the actual-lane probe named in
  FR-005, recorded with the run's head SHA and queue record.
  **Not run in this change.**

## Accepted limits

docker.yml and macos.yml keep `openssl base64 -d -A`, which is
byte-exact for the gatekeeper's single-line base64 but returns
success with empty output for some malformed manual input. That
silent-empty mode is accepted here, deliberately: neither
workflow is on the live door or in live config, the gatekeeper
now encodes only a hash-verified buffer, a valid empty script is
indistinguishable from that failure by size alone, and the
honest fixes (a runner-side hash input, or a decoder swap with
its own userland proof) are contract changes this minimal byte
fix expressly does not make. If either workflow goes live, its
invalid-input behavior must be settled first. Byte-exactness
also does not make a script runnable: CRLF bash, NUL, and
non-UTF-8 bytes arrive exactly and fail or run as the receiving
shell decides. And dispatch identity proves the bytes the
gatekeeper encoded; without a runner-side hash input, the
per-run proof remains the job's own `$0` hash where a program
needs one.
