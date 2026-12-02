# Feature Specification: The Long-Window Transport — linux-long.yml

**Status**: **Implemented** (canonical workflow
runner/workflows/linux-long.yml; door copy
electrohire/desktop-runner .github/workflows/linux-long.yml,
byte-identical, door commit 05e3aea; fleet config declares it
for tower-offsite only; end-to-end smoke run 46986389652,
workflowName linux-long, payload marker LINUXLONG_SMOKE printed
on tower-offsite, conclusion success, 2026-12-02). Built on the
owner's completion-route ruling of 2026-12-02 (given in the RCPH
chat, executed by the Syncyard operators).

## The gap

Every Linux gatekeeper job rides one workflow,
.github/workflows/linux.yml in the door repo, whose job timeout
is 1440 minutes. That value was chosen deliberately (the
workflow header records it) and it is the fleet's stuck-job
backstop. But timeout-minutes is a property of the workflow
file, not of a dispatch, so no submission can carry a longer
window of its own. On 2026-12-02 the cap cut seven RCPH Spec 095
whole blocks at exactly 24h05m (runs 46719737457, 46719754304,
46719771894, 46719789402, 46719809134, 46738876431,
46740759302), each with 11 to 19 percent of its registered reps
done and, under whole-block accounting, zero credited. The
oversized-block class needs a window measured in days; ordinary
work must keep the 24-hour backstop. One file cannot hold both
values, so the venue gains a second file.

## Requirements

- **FR-001 — The long-window twin.** A second Linux transport
  workflow, linux-long.yml, exists as the twin of linux.yml:
  identical inputs (lane, cmd_b64, cwd, hold_file), identical
  steps and host contract, differing only in the job timeout
  (7200 minutes, the five-day ceiling GitHub publishes for
  self-hosted runners) and in the names that carry the
  difference (the workflow name, the job key, and the
  running-job registry's workflow field).
- **FR-002 — linux.yml is unchanged.** Its timeout stays 1440
  and remains the backstop for every ordinary Linux job. Only a
  submission that names linux-long.yml gets the long window;
  nothing about existing lanes, records, or queued work
  changes.
- **FR-003 — Canonical-copy discipline.** The workflow is
  authored in this repo at runner/workflows/linux-long.yml.
  The door repo copy (electrohire/desktop-runner,
  .github/workflows/linux-long.yml) is byte-identical to the
  canonical copy, as with every other transport workflow.
- **FR-004 — Routing is configuration.** A host serves
  linux-long.yml only when the fleet config declares it
  (hosts.<name>.workflows, with the file in the top-level
  workflows list and a cwd and holds entry alongside
  linux.yml's). At landing, tower-offsite declares it and no
  other host does; widening is a config act, not a code change.
- **FR-005 — The registry names the true workflow.** The
  Execute step's running-job registry entry records
  workflow=linux-long.yml, so host-side guard coverage sees
  long-window jobs under their true name.

## Test cases

- **TC-1** (battery gatekeeper/test_spec047.py): linux-long.yml
  parses, its job timeout is exactly 7200, linux.yml's is
  exactly 1440, and the two files' bodies are identical once
  comments, names, and the timeout value are normalized.
- **TC-2** (battery runner/test_workflow_contract.py):
  linux-long.yml is inside the EXECUTE set and keeps the
  shared transport contract (dispatch-only, lane-addressed,
  cmd_b64 input).
- **TC-3** (live, 2026-12-02): a gatekeeper submission naming
  linux-long.yml on lane tower-long routes to tower-offsite,
  dispatches (run 46986389652), and its payload marker
  LINUXLONG_SMOKE prints on the host with run conclusion
  success; the same route check against tower-compute-long
  refuses, because that host does not declare the workflow.

## Accepted limits (owner ruling, 2026-12-02)

A job on this workflow holds its runner instance and lane slot
for the whole run; its Actions log finalizes only at job end;
a host reboot or runner restart mid-job kills it. The window
removes the timeout failure mode, not all failure modes. The
detached form (payload outliving the Actions job) does not
exist in this venue and is not part of this spec.
