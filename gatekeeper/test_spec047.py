#!/usr/bin/env python3
"""Battery for spec 047: the long-window transport (linux-long.yml).

Text-level checks (stdlib only) pinning the twin relationship
between runner/workflows/linux.yml and linux-long.yml:

  - linux-long.yml exists and carries timeout-minutes exactly
    7200 (the five-day self-hosted ceiling, FR-001);
  - linux.yml still carries exactly 1440 (FR-002);
  - the two files are identical once the header comment block,
    the workflow/job names, the registry workflow field and the
    timeout value are normalized away (FR-001, FR-005);
  - the registry line in linux-long.yml names linux-long.yml
    and linux.yml's names linux.yml (FR-005).

Run: python3 gatekeeper/test_spec047.py
"""
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
WF_DIR = os.path.join(HERE, "..", "runner", "workflows")

fails = []


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name
          + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        fails.append(name)


def timeout_minutes(text):
    m = re.search(r"^\s*timeout-minutes:\s*(\d+)\s*$", text, re.M)
    return int(m.group(1)) if m else None


def body(text):
    """The file minus its leading comment block."""
    lines = text.splitlines()
    i = 0
    while i < len(lines) and (lines[i].startswith("#")
                              or lines[i].strip() == ""):
        i += 1
    return "\n".join(lines[i:])


long_path = os.path.join(WF_DIR, "linux-long.yml")
check("linux-long.yml exists", os.path.isfile(long_path))
linux = open(os.path.join(WF_DIR, "linux.yml")).read()
long_ = open(long_path).read() if os.path.isfile(long_path) else ""

check("linux-long.yml: timeout is exactly 7200",
      timeout_minutes(long_) == 7200,
      f"got {timeout_minutes(long_)}")
check("linux.yml: timeout is exactly 1440 (unchanged)",
      timeout_minutes(linux) == 1440,
      f"got {timeout_minutes(linux)}")

norm = body(long_)
norm = norm.replace("linux-long.yml", "linux.yml")
norm = norm.replace("linux-long", "linux")
norm = norm.replace("timeout-minutes: 7200", "timeout-minutes: 1440")
check("twin bodies identical after normalization",
      norm == body(linux))

check("linux-long.yml: registry names linux-long.yml",
      "printf 'workflow=linux-long.yml\\n'" in long_)
check("linux.yml: registry names linux.yml",
      "printf 'workflow=linux.yml\\n'" in linux)
check("linux-long.yml: workflow name is linux-long",
      re.search(r"^name:\s*linux-long\s*$", long_, re.M) is not None)

if fails:
    print(f"TEST_SPEC047: FAIL ({len(fails)} failing)")
    sys.exit(1)
print("TEST_SPEC047: ALL PASS")
