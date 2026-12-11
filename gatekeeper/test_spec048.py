#!/usr/bin/env python3
"""Battery for spec 048: the additive per-lane workflow allowlist.

Fictional fleets only (hosts alpha / beta / gamma, plus the
built-in fictional desktop), stdlib only, temp queues
throughout — no live gatekeeper, no network.

  - FR-001: an absent additional_workflow_allowlist is exactly
    the pre-048 route table; one addition moves the census by
    exactly one (lane, workflow) pair, host checked first.
  - FR-002: route_check is the one choke point — submit, adopt,
    auto routing (whose eligibility the addition expands), the
    checkpoint hold-signal writer, and the capability probe
    all agree; a refused pair is refused, never rerouted.
  - FR-003: fail-closed validation in every profile (non-dict,
    empty, undeclared workflow, bad kind, same-kind and
    conflicting host overlap, wsl2 via-host kind, an inactive
    profile's bad addition), and a lane addition may be a
    declared workflow's only route.
  - FR-004: existing routes preserved (the sibling lane, the
    other host including its pre-existing quick-lane
    linux-long.yml route, and linux.yml on the added lane
    itself, before and after), a cwd entry grants no
    route, and a workflow pin narrows host and addition alike.
  - FR-005: `gk profile` renders the additions.
  - FR-006 is the fleet act, deliberately not proven here: it
    stays partially_supported until the post-merge live smoke.

Run: python3 gatekeeper/test_spec048.py
"""
import glob
import json
import os
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config as cfgmod  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
fails = []
tmpdirs = []


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name
          + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        fails.append(name)


def lane(name, host, extra=""):
    return (f"      {name}:\n"
            f"        host: {host}\n"
            f"        runner_label: lane-{name}\n"
            "        queued: [10, 30]\n"
            "        executing:\n"
            "          mode: fixed\n"
            "          values: [5, 15]\n" + extra)


ADD_LONG = ("        additional_workflow_allowlist:\n"
            "          linux-long.yml: execute\n")


def make_yaml(alpha_extra=True, beta_serves_long=True,
              extra_lanes="", extra_profiles="", gamma=False):
    """alpha serves linux+grab (and carries a linux-long cwd,
    which grants no route); beta also serves linux-long at
    host level unless told otherwise."""
    beta_long = "      linux-long.yml: execute\n" \
        if beta_serves_long else ""
    gamma_host = gamma_lane = ""
    if gamma:
        gamma_host = (
            "  gamma:\n"
            "    type: windows\n"
            "    workflows:\n"
            "      grab.yml: grab\n"
            "    identity: [LID_HOST, LID_WINUSER, LID_OS]\n"
            "    cwd:\n"
            "      grab.yml: null\n")
        gamma_lane = lane(
            "gamma-quick", "gamma",
            "        additional_workflow_allowlist:\n"
            "          run.yml: execute\n")
    return (
        "hosts:\n"
        "  alpha:\n"
        "    type: linux\n"
        "    workflows:\n"
        "      linux.yml: execute\n"
        "      grab.yml: grab\n"
        "    identity: [LID_HOST, LID_USER, LID_OS]\n"
        "    cwd:\n"
        "      linux.yml: /srv/alpha\n"
        "      linux-long.yml: /srv/alpha\n"
        "  beta:\n"
        "    type: linux\n"
        "    workflows:\n"
        "      linux.yml: execute\n"
        + beta_long +
        "      grab.yml: grab\n"
        "    identity: [LID_HOST, LID_USER, LID_OS]\n"
        "    cwd:\n"
        "      linux.yml: /srv/beta\n"
        "      linux-long.yml: /srv/beta\n"
        + gamma_host +
        "workflows:\n"
        "  - run.yml\n  - wsl.yml\n  - grab.yml\n"
        "  - linux.yml\n  - linux-long.yml\n"
        "checkpoint:\n"
        "  holds_dir:\n"
        "    linux-long.yml: /srv/holds\n"
        "lanes:\n"
        "  active_profile: fixture\n"
        "  profiles:\n"
        "    fixture:\n"
        + lane("alpha-quick", "alpha")
        + lane("alpha-long", "alpha",
               ADD_LONG if alpha_extra else "")
        + lane("beta-long", "beta")
        + lane("beta-quick", "beta")
        + gamma_lane + extra_lanes + extra_profiles)


def load_text(text):
    with tempfile.NamedTemporaryFile("w", suffix=".yaml",
                                     delete=False) as f:
        f.write(text)
        path = f.name
    try:
        return cfgmod.load_config(path)
    finally:
        os.unlink(path)


def expect_error(name, text, needle):
    try:
        load_text(text)
        check(name, False, "loaded without error")
    except cfgmod.ConfigError as e:
        check(name, needle in str(e), f"error was: {e}")


def make_env(text):
    d = tempfile.mkdtemp(prefix="spec048-")
    tmpdirs.append(d)
    for f in ("gk.py", "config.py"):
        shutil.copy(os.path.join(HERE, f), os.path.join(d, f))
    cfg = os.path.join(d, "syncyard.yaml")
    with open(cfg, "w") as f:
        f.write(text)
    env = dict(os.environ)
    env["SYNCARD_CONFIG"] = cfg
    env.pop("SYNCYARD_CONFIG", None)
    return d, env


def run(d, env, *args):
    return subprocess.run([sys.executable] + list(args), cwd=d,
                          env=env, capture_output=True, text=True)


def driver(d, env, code):
    r = run(d, env, "-c", code)
    if r.returncode != 0:
        return None, (r.stdout + r.stderr)[-500:]
    return json.loads(r.stdout.strip().splitlines()[-1]), ""


CENSUS = (
    "import gk, json\n"
    "print(json.dumps({f'{l}|{w}': gk.route_check(l, w)\n"
    "                  for l in sorted(gk.LANES)\n"
    "                  for w in gk.WORKFLOWS}))\n")

# === FR-001 / FR-004: absent identity, one-pair delta ================
d0, e0 = make_env(make_yaml(alpha_extra=False))
before, err = driver(d0, e0, CENSUS)
check("absent-addition driver runs", before is not None, err)
expected = {f"{l}|{w}": None
            for l in ("alpha-long", "alpha-quick", "beta-long",
                      "beta-quick")
            for w in ("run.yml", "wsl.yml", "grab.yml",
                      "linux.yml", "linux-long.yml")}
for l in ("alpha-long", "alpha-quick"):
    expected[f"{l}|linux.yml"] = ["alpha", "execute"]
    expected[f"{l}|grab.yml"] = ["alpha", "grab"]
expected["beta-long|linux.yml"] = ["beta", "execute"]
expected["beta-long|linux-long.yml"] = ["beta", "execute"]
expected["beta-long|grab.yml"] = ["beta", "grab"]
expected["beta-quick|linux.yml"] = ["beta", "execute"]
expected["beta-quick|linux-long.yml"] = ["beta", "execute"]
expected["beta-quick|grab.yml"] = ["beta", "grab"]
check("FR-001 absent allowlist is exactly the host-only table "
      "(a linux-long cwd on alpha grants no route, FR-004)",
      before == expected, repr(before))

d, env = make_env(make_yaml())
after, err = driver(d, env, CENSUS)
check("addition driver runs", after is not None, err)
delta = {k: (before[k], after[k]) for k in before
         if before[k] != after.get(k)} if before and after else {}
check("FR-001 census delta is exactly one pair: "
      "alpha-long x linux-long.yml execute",
      delta == {"alpha-long|linux-long.yml":
                (None, ["alpha", "execute"])}, repr(delta))
check("FR-004 sibling lane still refused linux-long.yml",
      after and after["alpha-quick|linux-long.yml"] is None)
check("FR-004 other host untouched, host-level route intact",
      after and after["beta-long|linux-long.yml"]
      == ["beta", "execute"])
check("FR-004 linux.yml routes on the added lane before and "
      "after (the supplemental route the fleet act needs)",
      before and before["alpha-long|linux.yml"] == ["alpha", "execute"]
      and after and after["alpha-long|linux.yml"]
      == ["alpha", "execute"])
check("FR-004 the other host's pre-existing quick-lane "
      "linux-long.yml route is preserved, not in scope",
      before and before["beta-quick|linux-long.yml"]
      == ["beta", "execute"]
      and after and after["beta-quick|linux-long.yml"]
      == ["beta", "execute"])
check("FR-004 existing linux.yml and grab.yml routes preserved",
      after and after["alpha-long|linux.yml"] == ["alpha", "execute"]
      and after["alpha-long|grab.yml"] == ["alpha", "grab"]
      and after["alpha-quick|linux.yml"] == ["alpha", "execute"])

got, err = driver(d, env,
                  "import gk, json\n"
                  "print(json.dumps([\n"
                  " gk.route_check('nope', 'linux-long.yml'),\n"
                  " gk.route_check('alpha-long', 'teleport.yml'),\n"
                  " gk.route_check(None, 'linux.yml'),\n"
                  " gk.LANE_WORKFLOW_ADDITIONS,\n"
                  " gk.default_cwd('alpha-long', 'linux-long.yml')]))\n")
check("unknown lane / unknown workflow route nowhere",
      got is not None and got[:3] == [None, None, None], err or repr(got))
check("LANE_WORKFLOW_ADDITIONS carries only the declared addition",
      got is not None and got[3] == {
          "alpha-quick": {},
          "alpha-long": {"linux-long.yml": "execute"},
          "beta-long": {}, "beta-quick": {}},
      repr(got and got[3]))
check("FR-004 the host cwd entry resolves for the added route",
      got is not None and got[4] == "/srv/alpha")

# === FR-002: submit / adopt / auto / hold / probe ====================
script = os.path.join(d, "job.sh")
with open(script, "w") as f:
    f.write("echo SPEC048\n")
r = run(d, env, "gk.py", "submit", "--program", "spec048",
        "--workflow", "linux-long.yml", "--lane", "alpha-long",
        "--script", script, "--key", "s048-ok")
check("FR-002 submit on the added route succeeds",
      r.returncode == 0, r.stdout + r.stderr)
recs = [json.load(open(p))
        for p in glob.glob(os.path.join(d, "queue", "*.json"))]
rec = next((x for x in recs if x.get("key") == "s048-ok"), None)
check("FR-002 queued record keeps lane, workflow and host cwd "
      "(never rerouted)",
      rec is not None and rec["lane"] == "alpha-long"
      and rec["workflow"] == "linux-long.yml"
      and rec["cwd"] == "/srv/alpha", repr(rec))
r = run(d, env, "gk.py", "submit", "--program", "spec048",
        "--workflow", "linux-long.yml", "--lane", "alpha-quick",
        "--script", script, "--key", "s048-refused")
check("FR-002 submit on the sibling lane refuses with rc 3",
      r.returncode == 3 and "REFUSED routing" in r.stdout,
      f"rc={r.returncode} {r.stdout}{r.stderr}")
r = run(d, env, "gk.py", "adopt", "--run-id", "4242",
        "--program", "spec048", "--workflow", "linux-long.yml",
        "--lane", "alpha-long", "--key", "s048-adopt")
check("FR-002 adopt on the added route succeeds",
      r.returncode == 0, r.stdout + r.stderr)
r = run(d, env, "gk.py", "adopt", "--run-id", "4243",
        "--program", "spec048", "--workflow", "linux-long.yml",
        "--lane", "alpha-quick", "--key", "s048-adopt-refused")
check("FR-002 adopt on the sibling lane refuses with rc 3",
      r.returncode == 3, f"rc={r.returncode} {r.stdout}{r.stderr}")

AUTO = (
    "import gk, json\n"
    "ctx = {'lanes': {n: {'host': gk.LANE_HOST[n],\n"
    "                     'resource_class': gk.LANE_CLASS.get(n, 'any'),\n"
    "                     'duration_band': gk.LANE_BAND.get(n, (None, None))}\n"
    "                 for n in gk.LANES},\n"
    "       'load': {}, 'locks': {}, 'held_hosts': set(),\n"
    "       'capabilities': {},\n"
    "       'history': {'median_min': None, 'dominant_class': None,\n"
    "                   'last_lane': None},\n"
    "       'now_iso': '2026-12-10T00:00:00Z'}\n"
    "job = {'workflow': 'linux-long.yml', 'program': 'spec048',\n"
    "       'expected_min': 600, 'venue': 'auto', 'needs': {}}\n"
    "chosen, snap = gk.resolve_auto_lane(job, ctx)\n"
    "print(json.dumps({'chosen': chosen,\n"
    "                  'eligible': {n: e['eligible'] for n, e in\n"
    "                               snap['lanes'].items()}}))\n")
got, err = driver(d, env, AUTO)
check("FR-002 auto eligibility expands to the added lane only",
      got is not None and got["eligible"] == {
          "alpha-long": True, "alpha-quick": False,
          "beta-long": True, "beta-quick": True},
      err or repr(got))
got0, err = driver(d0, e0, AUTO)
check("FR-002 without the addition auto sees alpha-long ineligible",
      got0 is not None and got0["eligible"]["alpha-long"] is False
      and got0["eligible"]["beta-long"] is True, err or repr(got0))

got, err = driver(
    d, env,
    "import gk, json\n"
    "ok = gk._submit_signal_job(\n"
    "    {'id': 'job-ok', 'workflow': 'linux-long.yml',\n"
    "     'lane': 'alpha-long'}, hold=True)\n"
    "bad = gk._submit_signal_job(\n"
    "    {'id': 'job-bad', 'workflow': 'linux-long.yml',\n"
    "     'lane': 'alpha-quick'}, hold=True)\n"
    "print(json.dumps([bool(ok[0]), ok[1], bad[0],\n"
    "                  'REFUSED routing' in (bad[1] or '')]))\n")
check("FR-002 hold-signal writer rides the added route and "
      "refuses the sibling",
      got == [True, None, None, True], err or repr(got))

dg, eg = make_env(make_yaml(gamma=True))
r = run(dg, eg, "gk.py", "probe-host", "--host", "gamma")
check("FR-002 capability probe finds a lane whose run.yml is "
      "an addition only",
      r.returncode == 0 and "lane=gamma-quick" in r.stdout,
      f"rc={r.returncode} {r.stdout}{r.stderr}")

# === FR-005: profile display =========================================
r = run(d, env, "gk.py", "profile")
lines = {ln.split()[0]: ln for ln in r.stdout.splitlines()
         if ln.startswith("  ") and "host=" in ln}
check("FR-005 profile renders +workflows on the added lane only",
      r.returncode == 0
      and "+workflows=linux-long.yml:execute"
      in lines.get("alpha-long", "")
      and "+workflows=" not in lines.get("alpha-quick", "")
      and "+workflows=" not in lines.get("beta-long", ""),
      r.stdout + r.stderr)

# === FR-004: the pin narrows host and addition alike =================
dp, ep = make_env(make_yaml(extra_lanes=(
    lane("pinned-added", "alpha",
         "        workflow: linux-long.yml\n" + ADD_LONG)
    + lane("pinned-host", "alpha",
           "        workflow: linux.yml\n" + ADD_LONG))))
got, err = driver(
    dp, ep,
    "import gk, json\n"
    "print(json.dumps({f'{l}|{w}': gk.route_check(l, w)\n"
    "  for l in ('pinned-added', 'pinned-host')\n"
    "  for w in ('linux.yml', 'linux-long.yml', 'grab.yml')}))\n")
check("FR-004 pin to the addition serves the addition alone",
      got is not None
      and got["pinned-added|linux-long.yml"] == ["alpha", "execute"]
      and got["pinned-added|linux.yml"] is None
      and got["pinned-added|grab.yml"] is None, err or repr(got))
check("FR-004 pin to a host workflow narrows the addition away",
      got is not None
      and got["pinned-host|linux.yml"] == ["alpha", "execute"]
      and got["pinned-host|linux-long.yml"] is None
      and got["pinned-host|grab.yml"] is None, repr(got))

# === FR-003: fail-closed validation, every profile ===================
def bad_lane(extra, host="alpha"):
    return make_yaml(extra_lanes=lane("bad-lane", host, extra))


expect_error(
    "FR-003 reject non-dict allowlist",
    bad_lane("        additional_workflow_allowlist: linux-long.yml\n"),
    "non-empty mapping")
expect_error(
    "FR-003 reject list allowlist",
    bad_lane("        additional_workflow_allowlist: [linux-long.yml]\n"),
    "non-empty mapping")
expect_error(
    "FR-003 reject empty allowlist",
    bad_lane("        additional_workflow_allowlist: {}\n"),
    "non-empty mapping")
expect_error(
    "FR-003 reject undeclared workflow",
    bad_lane("        additional_workflow_allowlist:\n"
             "          teleport.yml: execute\n"),
    "not in the top-level workflows list")
expect_error(
    "FR-003 reject bad kind",
    bad_lane("        additional_workflow_allowlist:\n"
             "          linux-long.yml: sideways\n"),
    "kind must be execute|grab")
expect_error(
    "FR-003 reject same-kind host overlap (one declaration to audit)",
    bad_lane("        additional_workflow_allowlist:\n"
             "          linux.yml: execute\n"),
    "must not overlap")
expect_error(
    "FR-003 reject conflicting-kind host overlap",
    bad_lane("        additional_workflow_allowlist:\n"
             "          linux.yml: grab\n"),
    "must not overlap")
expect_error(
    "FR-003 reject wsl2 addition the via host does not serve",
    bad_lane("        additional_workflow_allowlist:\n"
             "          linux.yml: execute\n", host="desktop-wsl"),
    "rides via host")
expect_error(
    "FR-003 reject wsl2 addition at a different kind than the via host",
    bad_lane("        additional_workflow_allowlist:\n"
             "          run.yml: grab\n", host="desktop-wsl"),
    "rides via host")
cfg = load_text(bad_lane(
    "        additional_workflow_allowlist:\n"
    "          run.yml: execute\n", host="desktop-wsl"))
check("FR-003 wsl2 addition the via host serves at the same kind loads",
      cfg["lanes"]["bad-lane"]["additional_workflow_allowlist"]
      == {"run.yml": "execute"})
expect_error(
    "FR-003 reject a bad addition in an inactive profile",
    make_yaml(extra_profiles=(
        "    dormant:\n"
        + lane("dormant-lane", "alpha",
               "        additional_workflow_allowlist:\n"
               "          teleport.yml: execute\n"))),
    "lanes.profiles.dormant.dormant-lane")
cfg = load_text(make_yaml(beta_serves_long=False))
check("FR-003 a lane addition may be a declared workflow's only route",
      cfg["lanes"]["alpha-long"]["additional_workflow_allowlist"]
      == {"linux-long.yml": "execute"})
expect_error(
    "FR-003 a workflow served by no host and no lane still fails",
    make_yaml(alpha_extra=False, beta_serves_long=False),
    "served by no host and no lane addition")

for d_ in tmpdirs:
    shutil.rmtree(d_, ignore_errors=True)
if fails:
    print(f"TEST_SPEC048: FAIL ({len(fails)} failing)")
    sys.exit(1)
print("TEST_SPEC048: ALL PASS")
