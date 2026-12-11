# Feature Specification: The Additive Per-Lane Workflow Allowlist

**Status**: **Implemented, deployed live, and smoke-proven
2026-12-11.** Code landed in PR #115 (merge
d8541a1393dc47f3aed891e9d8dcc3db1b1d1813), was installed
before the config, and FR-006 is `supported` by the census and
end-to-end smoke recorded under TC-5. Owner ruling, 2026-12-10 22:55 EST: "Spec 055
per-cell timeouts + linux-long on tower-compute-long only
(recommended)". The per-cell timeouts are the requesting
program's own work; this spec is the Syncyard half, the
lane-only route.

## The gap

Spec 047 gave the fleet linux-long.yml, the five-day twin of
linux.yml, and made routing configuration: a host serves it
only when the fleet config declares it, and at that landing
tower-offsite declared it and no other host did. Widening was
recorded as a config act, not a code change. The 2026-12-10
ruling is narrower than that act can express. linux-long.yml
is to run on tower-compute-long **only** — one lane of
tower-compute, not the host. Declaring the workflow under
`hosts.tower-compute.workflows` would hand the five-day
window to every lane on that host, including the lanes whose
whole purpose is short work under the 24-hour backstop. The
config had a per-lane narrowing device (the workflow pin,
which restricts a lane to one workflow) but no per-lane
widening device. This spec adds the widening device, and
only it.

The ceiling is measured, never remembered.
`ceiling_minutes` is the `timeout-minutes` value read
first-hand from the live door copy,
electrohire/desktop-runner `.github/workflows/linux-long.yml`,
in the 2026-12-10 reread for this spec: **7200**, at sha256
`d8324c4f244871f9e0f9bc1f8d176ea58fdf3bfcc5eca1f8a50e65cc511b3a20`,
byte-identical to this repo's canonical
runner/workflows/linux-long.yml. No plan may rely on 7200
from memory or from this paragraph alone: the deploy record
re-reads the live door file, records its hash, and takes
`ceiling_minutes` from the file it actually read. If the
hash has moved, the new file's value governs and the change
is named before anything is submitted against it.

The measured baseline (live gatekeeper and this repo's main
byte-identical at census time, 2026-12-10): 22 of the 50
active-lane × declared-workflow pairs route. After the fleet
act in FR-006, 23 of 50 route, and the sole delta is
tower-compute-long × linux-long.yml as execute.

## Requirements

- **FR-001 — The additive allowlist.** A lane may carry an
  optional `additional_workflow_allowlist`: a mapping of
  workflow file name to kind (`execute` or `grab`), in
  `lanes.profiles.<profile>.<lane>`. The lane's effective
  allowlist is its host's `workflows` union its own
  additions, the host checked first. Absent, the lane serves
  exactly its host's workflows — the pre-048 route table,
  pair for pair. Additions are per lane and per profile:
  no sibling lane, no other host, and no other profile gains
  anything from one lane's declaration.
- **FR-002 — One choke point, never a reroute.**
  `route_check(lane, workflow)` in gatekeeper/gk.py is the
  single routing decision, and every caller keeps asking it:
  submit and adopt (through `route_refusal`), auto routing,
  the checkpoint hold-signal writer (when the workflow has a
  hold venue configured), and the capability probe's lane
  selection. No caller reads the host table alone. Two
  consequences are stated, not left to be discovered.
  First, **auto eligibility expands**: an auto job naming an
  added workflow sees the added lane as eligible, scored
  like any other lane; the addition is a route, not a
  submit-only side door. Second, **dispatch does not
  revalidate**: admission is decided at submit, adopt, or
  auto-resolution time, and the dispatch pass dispatches a
  queued job on its recorded lane and workflow without
  asking `route_check` again. That is the standing behavior
  for host routes and this spec does not change it, so a
  later config edit neither strands nor reroutes work
  already queued. A pair that does not route is refused by
  name; nothing is ever silently rerouted to another lane
  or venue.
- **FR-003 — Fail-closed validation, every profile.** Config
  validation rejects, with the profile, lane, and key named,
  an `additional_workflow_allowlist` that is not a non-empty
  mapping, names a workflow outside the top-level
  `workflows` list, or carries a kind other than `execute`
  or `grab` — in every profile, active or not, exactly as
  the rest of the lane table is validated. An addition must
  not overlap its host's `workflows` at all: a same-kind
  restatement is rejected along with a conflicting kind, so
  every effective route has exactly one declaration to
  audit and the host-first check order can never change a
  kind. (This is the deliberate choice between the two
  overlap rules; auditability won.) On a `wsl2` host an
  addition rides the via host's runner, so the via host
  must serve that workflow with the same kind, exactly as
  for the wsl2 host's own workflows. A lane addition may be
  a declared workflow's only route: the
  served-by-someone check counts hosts and lane additions
  together, and a workflow served by neither still fails.
- **FR-004 — Preservation, pins, and cwd.** Every existing
  route is preserved: host workflows keep their kinds on
  every lane, and one addition moves the route census by
  exactly the pairs it declares. A lane's workflow pin
  narrows both halves alike — pinned to an added workflow,
  the lane serves that workflow alone; pinned to a host
  workflow, the addition is narrowed away. A host `cwd`
  entry grants no route: it only supplies the default
  working directory once a route exists, resolved per
  machine as before. Scope is preservation, stated plainly:
  this spec adds one lane's route and removes none. In
  particular, any "never any quick lane" reading of the
  ruling does **not** authorize changing tower-offsite's
  pre-existing tower-quick linux-long.yml route, which is
  actively used (the C3 work) and stays exactly as it is.
- **FR-005 — The profile render shows it.** `gk profile`
  renders a lane's additions beside its pin
  (`+workflows=<workflow>:<kind>`, sorted), and renders
  nothing extra for a lane without them, so the effective
  table can be read off the board without opening the
  config.
- **FR-006 — The fleet act (smoke-proven 2026-12-11).** After this
  code is merged and deployed — code before config, because
  a gatekeeper that does not know the key would silently
  ignore it — the live fleet config gains exactly two
  entries: `additional_workflow_allowlist:
  {linux-long.yml: execute}` on tower-compute-long, and a
  `linux-long.yml: /var/lib/runner` cwd entry on
  tower-compute (a directory, not a route). tower-offsite
  is untouched and keeps its host-level declaration,
  tower-quick's linux-long.yml route included. Two gates
  bind the act. Before it, `linux.yml` must be confirmed
  still routing on tower-compute-long — the supplemental
  work needs the ordinary window on the same lane — and if
  it does not, the act **stops and reports a blocker**
  rather than proceeding. The deploy record also carries
  the live door reread above: workflow hash and
  `ceiling_minutes` read from that file. The act is then
  proven by the route census moving 22/50 to 23/50 with
  tower-compute-long × linux-long.yml the sole delta
  (linux.yml on tower-compute-long and linux-long.yml on
  tower-quick both present before and after), and by an
  end-to-end smoke whose **queue record itself** shows
  `workflow` = `linux-long.yml` and `lane` =
  `tower-compute-long` exactly, and whose payload marker
  prints on the host, as in spec 047 TC-3. A marker without
  those record fields proves some job ran, not this route.
  TC-5 ran that smoke on 2026-12-11; the live route is open
  on tower-compute-long alone.

## Test cases

- TC-1 (FR-001, FR-004): battery gatekeeper/test_spec048.py,
  fictional fleets only — with no allowlist the full
  lane × workflow census equals the host-only table pair
  for pair (a linux-long cwd entry granting nothing), and
  one addition moves the census by exactly one pair, the
  sibling lane still refused, the other host untouched
  including its pre-existing quick-lane linux-long.yml
  route, linux.yml routing on the added lane before and
  after, grab.yml preserved, unknown lanes and workflows
  routing nowhere.
- TC-2 (FR-002): the same battery through the real verbs in
  a temp queue — submit and adopt succeed on the added
  route and refuse the sibling lane with exit 3, the queued
  record keeps its lane, workflow, and host cwd, auto
  eligibility expands to the added lane only (and does not
  without the addition), the hold-signal writer rides the
  added route and refuses the sibling, and the capability
  probe finds a lane whose run.yml exists only as an
  addition.
- TC-3 (FR-003): the same battery at the config layer —
  non-dict, list, and empty allowlists, an undeclared
  workflow, a bad kind, same-kind and conflicting-kind host
  overlap, a wsl2 addition the via host does not serve or
  serves at another kind, and a bad addition in an inactive
  profile all fail closed with the lane named; a wsl2
  addition at the via host's kind loads, a lane addition as
  a workflow's only route loads, and a workflow served by
  no host and no lane still fails.
- TC-4 (FR-004, FR-005): the same battery — a pin to the
  addition serves the addition alone, a pin to a host
  workflow narrows the addition away, and `gk profile`
  renders `+workflows=` on the added lane only.
- TC-5 (FR-006): live, after the merge — first the gates:
  linux.yml confirmed routing on tower-compute-long (else
  stop, blocker reported, no config act), and the live door
  linux-long.yml re-read with its hash and `ceiling_minutes`
  recorded. Then the config act, the census reading 23/50
  with the one named delta and both preserved routes named
  in FR-006 present before and after, and a smoke whose
  queue record shows `workflow` = `linux-long.yml` and
  `lane` = `tower-compute-long` exactly, dispatching and
  printing its payload marker on the host. **Run and passed
  2026-12-11.** Before the act, linux.yml routed on
  tower-compute-long as (tower-compute, execute) with no
  refusal; no pause, stop, lane lock, sweep lock, pending
  auto job, or tower-compute-long queue entry stood in the
  way. The live door linux-long.yml was re-read at
  2026-12-11T04:27:57Z: sha256
  d8324c4f244871f9e0f9bc1f8d176ea58fdf3bfcc5eca1f8a50e65cc511b3a20,
  `timeout-minutes: 7200` (so ceiling_minutes = 7200 from
  that file), `runs-on: [self-hosted, "${{ inputs.lane }}"]`.
  Merged code with the old config censused 22/50, pair for
  pair the baseline, in a temp copy and again live; the
  config act then censused 23/50 in temp copy and live, sole
  delta tower-compute-long x linux-long.yml execute, nothing
  removed or changed. tower-compute-quick x linux-long.yml
  stays unrouted and refused, linux.yml routes on both
  tower-compute lanes, grab.yml is preserved, tower-offsite
  is unchanged including tower-quick's pre-existing
  linux-long.yml execute route, the default cwd is
  /var/lib/runner, and `gk profile` shows
  `+workflows=linux-long.yml:execute` on tower-compute-long
  only. Smoke queue record
  20261211T042809Z-linux-long-tower-compute-smoke-2026-12-11-5f936a
  shows workflow=linux-long.yml and lane=tower-compute-long
  exactly, cwd /var/lib/runner, run 48713474584,
  completed/success, harvested by the 2026-12-11T04:30:14Z
  sweep, with markers LINUXLONG_SMOKE_HOST tower-compute,
  LINUXLONG_SMOKE_USER runner, LINUXLONG_SMOKE_PWD
  /var/lib/runner, LINUXLONG_SMOKE_OK, and
  LINUXLONG_SMOKE_PAYLOAD_EXIT 0. Caveat, stated: 15
  run-holding jobs exceeded the global cap of 4, so the
  smoke was an authorized operator lift via dispatch_one
  under the sweep lock, ledgered operator_priority_dispatch;
  it proves the route and payload, not ordinary admission.
  Auto eligibility expands as FR-002 states. Rollback is
  restoring the backed-up pre-act config (and, if ever
  needed, code) under the sweep lock and re-censusing.

## Accepted limits

The allowlist only widens; it cannot subtract a host workflow
from a lane. Narrowing stays the pin's job, and a lane that
must lose one host workflow while keeping the rest is not
expressible — deliberately, until a ruling asks for it. An
addition also declares nothing about the runner behind the
lane: the workflow file must exist in the door repo and the
lane's runner must be able to run it, which for
linux-long.yml spec 047 already established. Auto routing
treats an added lane as ordinary, so a program that wants
the long window only by explicit name must name its lane;
auto jobs naming linux-long.yml may land on any lane that
serves it. And the spec 047 limits ride along unchanged: a
long-window job holds its runner instance and lane slot for
the whole run, its log finalizes only at job end, and a host
reboot mid-job kills it.
