#!/usr/bin/env python3
"""Battery for spec 049: byte-exact script transport.

The decode lines under test are extracted from the shipped workflow
files, never retyped here, and the Linux/macOS executable cases run
the extracted Execute body whole. Stdlib only, temp dirs throughout,
no network and no live gatekeeper (the gatekeeper driver copies
gk.py + config.py into a temp queue and stubs gh at run_cmd).

  - FR-001: linux.yml / linux-long.yml decode base64 directly to the
    job file, before the running-job registry.
  - FR-002: run.yml / wsl.yml keep decoded bytes and WriteAllBytes
    them; no UTF-8 string, no appended newline, no CRLF rewrite.
  - FR-003: gatekeeper dispatch re-reads the script once, refuses a
    hash mismatch loudly without calling gh, and encodes the same
    verified buffer.
  - FR-004: preservation -- timeouts (linux-long 7200), lanes,
    inputs, cwd, env, registry, and exit semantics are unchanged;
    docker/macos stay direct-to-file and grab carries no script.
  - FR-005 is the live door deploy and actual-lane probe,
    deliberately not proven here.

PowerShell legs use $SYNCYARD_PWSH or pwsh on PATH (CI's hosted
runner has it); without either they print SKIP, never PASS.

Run: python3 runner/test_spec049.py
"""
import base64
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
WF = os.path.join(HERE, "workflows")
fails = []


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name
          + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        fails.append(name)


def text(fname):
    with open(os.path.join(WF, fname), encoding="utf-8") as f:
        return f.read()


def run_blocks(fname):
    """Every `run: |` body, dedented, in file order."""
    lines = text(fname).splitlines()
    blocks = []
    for i, ln in enumerate(lines):
        if ln.strip() != "run: |":
            continue
        indent = len(ln) - len(ln.lstrip())
        body = []
        for b in lines[i + 1:]:
            if b.strip() and (len(b) - len(b.lstrip())) <= indent:
                break
            body.append(b)
        pad = min((len(b) - len(b.lstrip())) for b in body if b.strip())
        blocks.append("\n".join(b[pad:] if b.strip() else ""
                                for b in body) + "\n")
    return blocks


def execute_body(fname):
    body = next(b for b in run_blocks(fname) if "CMD_B64" in b)
    return (body.replace("${{ github.run_id }}", "12345")
                .replace("${{ inputs.lane }}", "lane-long"))


def bash_decode_snippet(fname):
    """The shipped assignment(s) plus decode line, verbatim."""
    lines = execute_body(fname).splitlines()
    i = next(i for i, ln in enumerate(lines)
             if "base64 -d >" in ln or "openssl base64 -d -A >" in ln)
    start = i
    while start > 0 and (lines[start - 1].startswith(("f=", "d="))
                         or lines[start - 1].startswith("mkdir -p")):
        start -= 1
    return "\n".join(lines[start:i + 1]) + "\n"


def pwsh_decode_snippet(fname):
    """The shipped decode / path / WriteAllBytes lines, verbatim."""
    keep = [ln for ln in execute_body(fname).splitlines()
            if ln.startswith(("$scriptBytes =", "$f = Join-Path",
                              "[IO.File]::WriteAllBytes"))]
    # The runner's pwsh shell runs with ErrorActionPreference stop.
    return "$ErrorActionPreference = 'Stop'\n" + "\n".join(keep) + "\n"


# --- Cases -------------------------------------------------------------
# Executable bash prints its own $0 hash; decode-only cases carry
# bytes no shell is asked to run (NUL, invalid UTF-8, CRLF bash).
SELF = (b"python3 -c 'import hashlib,sys;"
        b"print(\"SELF_SHA256=\"+hashlib.sha256("
        b"open(sys.argv[1],\"rb\").read()).hexdigest())' \"$0\"")
SPECIALS = (b"# quotes 'single' \"double\" $HOME ${X:-y} $(nope) "
            b"`tick` back\\slash \\\\ \\n \\$ \\' |&;<>*?~#%\n"
            b"cat <<'EOF049'\n$not_expanded \\ ' \"\nEOF049\n")
_long = b"# " + b"x" * 800 + b"\n"          # a line well over 764
_large = SPECIALS + _long
while len(_large) < 11908:
    _large += b"# pad ' \" $ \\ " + b"y" * 100 + b"\n"
_large += SELF + b"\n"
CASES = {
    "no-lf": SELF,
    "one-lf": SELF + b"\n",
    "multi-trailing-lf": SELF + b"\n\n\n\n",
    "crlf": b"# crlf\r\n" + SELF + b"\r\n",
    "lone-cr": b"# lone\rcr\n" + SELF + b"\n",
    "utf8": "# café — λ 🚀\n".encode("utf-8") + SELF + b"\n",
    "bom": b"\xef\xbb\xbf# bom\n" + SELF + b"\n",
    "invalid-utf8": b"# \xff\xfe\x80\x81\n" + SELF + b"\n",
    "nul": b"# a\x00b\x00\n" + SELF + b"\n",
    "specials": SPECIALS + SELF + b"\n",
    "large": _large,
    "empty": b"",
}
EXECUTABLE = ("no-lf", "one-lf", "multi-trailing-lf", "utf8",
              "specials", "large")
check("large case is at least 11908 bytes", len(CASES["large"]) >= 11908,
      str(len(CASES["large"])))
check("large case has a line of at least 764 bytes",
      max(len(ln) for ln in CASES["large"].split(b"\n")) >= 764)


def run_snippet(snippet, suffix, argv0, env_extra, cwd):
    path = os.path.join(cwd, "snippet" + suffix)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(snippet)
    env = dict(os.environ)
    env.update(env_extra)
    return subprocess.run(argv0 + [path], capture_output=True,
                          text=True, env=env, cwd=cwd, timeout=120)


def bash_legs():
    jobs = {"linux.yml": "job.sh", "linux-long.yml": "job.sh",
            "macos.yml": "job.sh",
            "docker.yml": os.path.join("syncyard-job", "job.sh")}
    for fname, rel in jobs.items():
        snippet = bash_decode_snippet(fname)
        check(f"{fname}: extracted decode is direct to file",
              "$(" not in snippet and ">" in snippet, snippet)
        for name, data in CASES.items():
            with tempfile.TemporaryDirectory() as tmp:
                r = run_snippet(
                    snippet, ".sh",
                    ["bash", "--noprofile", "--norc", "-eo", "pipefail"],
                    {"CMD_B64": base64.b64encode(data).decode(),
                     "RUNNER_TEMP": tmp}, tmp)
                got = None
                p = os.path.join(tmp, rel)
                if os.path.isfile(p):
                    got = open(p, "rb").read()
                check(f"{fname}: decode byte-exact [{name}]",
                      r.returncode == 0 and got == data,
                      f"rc={r.returncode} got={None if got is None else len(got)}"
                      f" want={len(data)} err={r.stderr[-160:]}")
    # Invalid base64 still fails loudly on the GNU routes.
    for fname in ("linux.yml", "linux-long.yml"):
        with tempfile.TemporaryDirectory() as tmp:
            r = run_snippet(
                bash_decode_snippet(fname), ".sh",
                ["bash", "--noprofile", "--norc", "-eo", "pipefail"],
                {"CMD_B64": "!!!not-base64!!!", "RUNNER_TEMP": tmp}, tmp)
            check(f"{fname}: invalid base64 fails", r.returncode != 0)
    # Whole extracted Execute bodies: $0 is the submitted file.
    for fname in ("linux.yml", "linux-long.yml", "macos.yml"):
        body = execute_body(fname)
        for name in EXECUTABLE:
            data = CASES[name]
            with tempfile.TemporaryDirectory() as tmp:
                tmp = os.path.realpath(tmp)
                r = run_snippet(
                    body, ".sh",
                    ["bash", "--noprofile", "--norc", "-eo", "pipefail"],
                    {"CMD_B64": base64.b64encode(data).decode(),
                     "RUNNER_TEMP": tmp, "JOB_CWD": tmp,
                     "SYNCYARD_HOLD_FILE": ""}, tmp)
                want = "SELF_SHA256=" + hashlib.sha256(data).hexdigest()
                check(f"{fname}: $0 self-hash exact [{name}]",
                      r.returncode == 0 and want in r.stdout,
                      f"rc={r.returncode} out={r.stdout[-200:]}"
                      f" err={r.stderr[-200:]}")


def pwsh_legs():
    pwsh = os.environ.get("SYNCYARD_PWSH") or shutil.which("pwsh")
    if not pwsh:
        print("SKIP pwsh legs: no $SYNCYARD_PWSH and no pwsh on PATH")
        return
    for fname, rel in (("run.yml", "job.ps1"), ("wsl.yml", "job.sh")):
        # Parse-gate the whole extracted Execute body (GitHub
        # expressions substituted as the runner would).
        with tempfile.TemporaryDirectory() as tmp:
            body_path = os.path.join(tmp, "body.ps1")
            with open(body_path, "w", encoding="utf-8", newline="\n") as f:
                f.write(execute_body(fname))
            parse = ("$errs=$null; [void][System.Management.Automation."
                     "Language.Parser]::ParseFile($env:BODY_PS1,"
                     "[ref]$null,[ref]$errs); "
                     "if ($errs -and $errs.Count) { $errs | ForEach-Object"
                     " { Write-Host $_.Message }; exit 1 }")
            env = dict(os.environ, BODY_PS1=body_path)
            r = subprocess.run([pwsh, "-NoProfile", "-Command", parse],
                               capture_output=True, text=True, env=env,
                               timeout=120)
            check(f"{fname}: Execute body parses under pwsh",
                  r.returncode == 0, (r.stdout + r.stderr)[-300:])
        snippet = pwsh_decode_snippet(fname)
        check(f"{fname}: extracted decode keeps bytes",
              "WriteAllBytes" in snippet and "GetString" not in snippet
              and "Set-Content" not in snippet, snippet)
        for name, data in CASES.items():
            with tempfile.TemporaryDirectory() as tmp:
                r = run_snippet(
                    snippet, ".ps1", [pwsh, "-NoProfile", "-File"],
                    {"CMD_B64": base64.b64encode(data).decode(),
                     "RUNNER_TEMP": tmp}, tmp)
                p = os.path.join(tmp, rel)
                got = open(p, "rb").read() if os.path.isfile(p) else None
                check(f"{fname}: decode byte-exact [{name}]",
                      r.returncode == 0 and got == data,
                      f"rc={r.returncode} got={None if got is None else len(got)}"
                      f" want={len(data)} err={r.stderr[-160:]}")
        with tempfile.TemporaryDirectory() as tmp:
            r = run_snippet(snippet, ".ps1",
                            [pwsh, "-NoProfile", "-File"],
                            {"CMD_B64": "!!!not-base64!!!",
                             "RUNNER_TEMP": tmp}, tmp)
            check(f"{fname}: invalid base64 fails", r.returncode != 0)
    # A decoded PowerShell job hashes itself exactly, CRLF included.
    ps_self = (b'Write-Output ("SELF_SHA256=" + '
               b'(Get-FileHash -Algorithm SHA256 $PSCommandPath)'
               b'.Hash.ToLower())')
    for name, data in (("no-lf", ps_self), ("one-lf", ps_self + b"\n"),
                       ("multi-lf", ps_self + b"\n\n\n"),
                       ("crlf", b"# c\r\n" + ps_self + b"\r\n")):
        with tempfile.TemporaryDirectory() as tmp:
            r = run_snippet(pwsh_decode_snippet("run.yml"), ".ps1",
                            [pwsh, "-NoProfile", "-File"],
                            {"CMD_B64": base64.b64encode(data).decode(),
                             "RUNNER_TEMP": tmp}, tmp)
            r2 = subprocess.run(
                [pwsh, "-NoProfile", "-File", os.path.join(tmp, "job.ps1")],
                capture_output=True, text=True, timeout=120)
            want = "SELF_SHA256=" + hashlib.sha256(data).hexdigest()
            check(f"run.yml: $PSCommandPath self-hash exact [{name}]",
                  r.returncode == 0 and r2.returncode == 0
                  and want in r2.stdout,
                  f"rc={r.returncode}/{r2.returncode} out={r2.stdout[-200:]}")


def static_contract():
    names = ("linux.yml", "linux-long.yml", "run.yml", "wsl.yml",
             "docker.yml", "macos.yml", "grab.yml")
    texts = {n: text(n) for n in names}
    for n, t in texts.items():
        check(f"{n}: no command substitution of the decoded script",
              not re.search(r"\$\([^)]*(base64 -d|CMD_B64)", t))
        check(f"{n}: no UTF-8 string script round-trip",
              "UTF8.GetString" not in t and "WriteAllText" not in t)
        check(f"{n}: no Set-Content job script",
              "Set-Content -Path $f" not in t)
        check(f"{n}: no CRLF rewrite", '-replace "`r`n"' not in t)
        check(f"{n}: no new cmd_sha256 input", "cmd_sha256" not in t)
        check(f"{n}: no concurrency block (unchanged)",
              "concurrency:" not in t)
        check(f"{n}: lane-addressed runs-on unchanged",
              'runs-on: [self-hosted, "${{ inputs.lane }}"]' in t)
    timeouts = {"linux.yml": 1440, "linux-long.yml": 7200,
                "run.yml": 360, "wsl.yml": 360, "docker.yml": 360,
                "macos.yml": 360, "grab.yml": 10}
    for n, want in timeouts.items():
        m = re.search(r"^\s*timeout-minutes:\s*(\d+)\s*$", texts[n], re.M)
        check(f"{n}: timeout-minutes is {want}",
              bool(m) and int(m.group(1)) == want)
    inputs = {
        "linux.yml": ["lane", "cmd_b64", "cwd", "hold_file"],
        "linux-long.yml": ["lane", "cmd_b64", "cwd", "hold_file"],
        "run.yml": ["lane", "cmd_b64", "cwd", "hold_file"],
        "wsl.yml": ["lane", "cmd_b64", "cwd", "hold_file"],
        "docker.yml": ["lane", "image", "cmd_b64", "mounts", "cwd"],
        "macos.yml": ["lane", "cmd_b64", "cwd"],
        "grab.yml": ["lane", "path"],
    }
    for n, want in inputs.items():
        block = texts[n].split("    inputs:\n", 1)[1].split("\njobs:", 1)[0]
        got = re.findall(r"^      (\w+):$", block, re.M)
        check(f"{n}: input contract unchanged", got == want, str(got))
    for n in ("linux.yml", "linux-long.yml"):
        t = texts[n]
        check(f"{n}: cwd/env/registry/exit pins unchanged",
              "working-directory: ${{ inputs.cwd }}" in t
              and "default: '/var/lib/runner'" in t
              and "CMD_B64: ${{ inputs.cmd_b64 }}" in t
              and "SYNCYARD_HOLD_FILE: ${{ inputs.hold_file }}" in t
              and 'bash "$f"\n          rc=$?' in t
              and 'if [ -n "$reg_file" ]; then rm -f "$reg_file"; fi' in t
              and "exit $rc" in t)
        check(f"{n}: decode is before the registry",
              t.index("base64 -d >") < t.index('reg_file=""'))
    check("linux-long.yml: default lane unchanged",
          "default: 'lane-tower-long'" in texts["linux-long.yml"])
    t = texts["run.yml"]
    check("run.yml: cwd/env/registry/exit pins unchanged",
          "working-directory: ${{ inputs.cwd }}" in t
          and "& $pwsh7 -NoProfile -ExecutionPolicy Bypass -File $f" in t
          and "$rc = $LASTEXITCODE" in t and "exit $rc" in t
          and "Remove-Item -Force -ErrorAction SilentlyContinue $regFile" in t)
    check("run.yml: decode is before the registry",
          t.index("FromBase64String") < t.index("$regFile = $null"))
    t = texts["wsl.yml"]
    check("wsl.yml: cwd/env/registry/exit pins unchanged",
          "WSL_CWD: ${{ inputs.cwd }}" in t
          and "& wsl.exe -- bash -lc $inner" in t
          and "$rc = $LASTEXITCODE" in t and "exit $rc" in t
          and "Remove-Item -Force -ErrorAction SilentlyContinue $regFileWsl" in t)
    check("wsl.yml: decode is before the registry",
          t.index("FromBase64String") < t.index("$regFileWsl = $null"))
    check("docker/macos: still direct openssl decode to file",
          'openssl base64 -d -A > "$d/job.sh"' in texts["docker.yml"]
          and 'openssl base64 -d -A > "$f"' in texts["macos.yml"])
    check("grab.yml: carries no script", "cmd_b64" not in texts["grab.yml"])
    fixture = open(os.path.join(HERE, "fixtures", "door-linux.yml"),
                   "rb").read()
    check("fixture body is canonical linux.yml byte-for-byte",
          fixture.endswith(open(os.path.join(WF, "linux.yml"), "rb").read()))


GK_DRIVER = r'''
import base64, hashlib, importlib.util, io, json, os, sys
from contextlib import redirect_stderr
spec = importlib.util.spec_from_file_location(
    "gk_under_test", os.path.join(BASE_DIR, "gk.py"))
gk = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gk)
os.makedirs(gk.QUEUE_DIR, exist_ok=True)
events, calls = [], []
gk.ledger = lambda event, **kw: events.append((event, kw))
def fake_run(cmd, timeout=60):
    calls.append(cmd)
    return 0, "https://github.com/x/y/actions/runs/424242", ""
gk.run_cmd = fake_run
R = {}
DATA = b"# caf\xc3\xa9 \xff\r\n" + b"x" * 800 + b"\necho ok\n\n\n"

def job(jid, path, sha, workflow="wsl.yml"):
    j = {"id": jid, "key": jid, "program": "p", "workflow": workflow,
         "lane": "quick", "state": "submitted",
         "created_at": "2026-12-11T00:00:00Z", "script_path": path,
         "script_sha256": sha, "maintenance": False, "run_id": None,
         "run_status": None, "flags": [], "watermarks": {},
         "expected_min": 5, "cwd": "/home/you"}
    with open(os.path.join(gk.QUEUE_DIR, jid + ".json"), "w") as f:
        json.dump(j, f)
    return j

def disk(jid):
    with open(os.path.join(gk.QUEUE_DIR, jid + ".json")) as f:
        return json.load(f)

# Changed after submit: refuse, never call gh, keep the old hash.
p = os.path.join(BASE_DIR, "changed.sh")
open(p, "wb").write(DATA)
recorded = hashlib.sha256(DATA).hexdigest()
j = job("job-changed", p, recorded)
open(p, "wb").write(DATA + b"# edited\n")
err = io.StringIO()
with redirect_stderr(err):
    R["changed_returns_false"] = gk.dispatch_one(j, [j]) is False
R["changed_no_gh"] = calls == []
d = disk("job-changed")
R["changed_submitted"] = d["state"] == "submitted"
R["changed_hash_kept"] = d["script_sha256"] == recorded
R["changed_error"] = "script hash mismatch" in d.get("last_dispatch_error", "")
R["changed_loud"] = "REFUSED dispatch" in err.getvalue()
R["changed_ledgered"] = any(
    e == "dispatch_refused_script_hash_mismatch"
    and kw.get("recorded_script_sha256") == recorded
    and kw.get("actual_script_sha256")
    == hashlib.sha256(DATA + b"# edited\n").hexdigest()
    for e, kw in events)
# Restoring the submitted bytes revives it; argv is byte-exact.
open(p, "wb").write(DATA)
R["restored_dispatches"] = gk.dispatch_one(disk("job-changed"), []) is True
b64 = next(a.split("=", 1)[1] for a in calls[-1] if a.startswith("cmd_b64="))
R["argv_byte_exact"] = base64.b64decode(b64) == DATA
# No recorded hash is a mismatch, not an exemption.
j2 = job("job-nohash", p, None)
n = len(calls)
with redirect_stderr(io.StringIO()):
    R["nohash_refused"] = gk.dispatch_one(j2, [j2]) is False
R["nohash_no_gh"] = len(calls) == n
print("RESULTS_JSON:" + json.dumps(R))
'''


def gatekeeper_legs():
    with tempfile.TemporaryDirectory() as d:
        for fn in ("gk.py", "config.py"):
            shutil.copy(os.path.join(ROOT, "gatekeeper", fn), d)
        env = {k: v for k, v in os.environ.items()
               if k not in ("SYNCYARD_CONFIG", "SYNCARD_CONFIG")}
        p = subprocess.run(
            [sys.executable, "-c", "BASE_DIR = %r\n%s" % (d, GK_DRIVER)],
            capture_output=True, text=True, env=env, timeout=120)
        results = {}
        for ln in p.stdout.splitlines():
            if ln.startswith("RESULTS_JSON:"):
                results = json.loads(ln[len("RESULTS_JSON:"):])
        if not results:
            check("gatekeeper driver produced results", False,
                  (p.stdout + p.stderr)[-500:])
            return
        for key in sorted(results):
            check(f"gatekeeper dispatch: {key}", results[key] is True)


def main():
    bash_legs()
    pwsh_legs()
    static_contract()
    gatekeeper_legs()
    print()
    if fails:
        print(f"TEST_SPEC049: FAIL ({len(fails)} failing)")
        return 1
    print("TEST_SPEC049: ALL PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
