#!/usr/bin/env python3
"""Spec 036 FR -> test traceability matrix generator and gate.

Implements spec 036 FR-036-01 in ratchet form (2026-12-02
enforcement change): the matrix is GENERATED from the spec files
(never hand-maintained), and the gate fails CI when an FR becomes
an orphan that is not already recorded in the baseline
(tools/traceability-baseline.json). An FR is covered when any of:

  - the spec text itself names acceptance tests for it
    (the specs 034-039 table form: T###-## names + a mode), or
  - a test battery references the FR id directly, or
  - a spec battery file exists for its spec (weaker, spec-level
    coverage; the matrix says which kind each FR has).

Usage:
  python3 tools/traceability.py            # check vs baseline (CI)
  python3 tools/traceability.py --write    # regenerate docs/traceability.md
  python3 tools/traceability.py --update-baseline
      # record the current orphan set as the baseline (a deliberate,
      # reviewed act; the diff is the review surface)

Exit codes: 0 = no new orphans; 1 = new orphans found (listed);
2 = structural error (a spec or claims bundle could not be read).
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SPECS_DIR = os.path.join(ROOT, "specs")
BASELINE = os.path.join(ROOT, "tools", "traceability-baseline.json")
MATRIX = os.path.join(ROOT, "docs", "traceability.md")

TEST_GLOBS = [
    "gatekeeper", "runner", "backchannel", "skills", "packaging",
]
FR_TOKEN = re.compile(r"FR-(?:\d{3}(?:-\d{2}|-[A-Z])?|MAC-\d{2})\b")


def clean(t):
    t = t.replace("**", "").replace("__", "")
    t = re.sub(r"`([^`]*)`", r"\1", t)
    t = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", t)
    t = re.sub(r"\s+", " ", t).strip(" -*|")
    return t


def extract_frs(lines):
    """(fr_id, named_tests) in first-definition order, from table
    rows, headings, and bold/plain bullet definitions. Test-case
    lines of the form "TC-n (FR-x):" anywhere in the spec also
    count as spec-named acceptance tests for that FR."""
    tc_named = {}
    for ln in lines:
        m = re.search(r"(TC-\d+)\s*\(([^)]*)\)", ln)
        if m:
            for fid in re.findall(r"FR-[A-Z0-9][A-Z0-9-]*", m.group(2)):
                tc_named.setdefault(fid, []).append(m.group(1))
    out, seen = [], set()
    i = 0
    while i < len(lines):
        ln = lines[i]
        m = re.match(r"^\s*\| (FR-[A-Z0-9][A-Z0-9-]*) \| (.*)", ln)
        if m:
            fid = m.group(1)
            cells = [c.strip() for c in ("| " + m.group(2)).split("|")]
            tests = []
            if len(cells) > 3:
                tests = re.findall(r"(T\d{3}-\d{2}[\w-]*)", cells[2])
            if fid not in seen:
                seen.add(fid)
                out.append((fid, tests))
            i += 1
            continue
        m = re.match(r"^#{2,4}\s+(FR-[A-Z0-9][A-Z0-9-]*)\b", ln)
        if m:
            fid = m.group(1)
            if fid not in seen:
                seen.add(fid)
                out.append((fid, []))
            i += 1
            continue
        m = re.match(r"^\s*[-*]\s+\*\*(FR-[A-Z0-9][A-Z0-9-]*)\b", ln)
        if m:
            fid = m.group(1)
            if fid not in seen:
                seen.add(fid)
                out.append((fid, []))
            i += 1
            continue
        m = re.match(r"^\s*[-*]\s+(FR-[A-Z0-9][A-Z0-9-]*)\s*[—–:]", ln)
        if m:
            fid = m.group(1)
            if fid not in seen:
                seen.add(fid)
                out.append((fid, []))
            i += 1
            continue
        i += 1
    return [(fid, tests + [x for x in tc_named.get(fid, [])
                           if x not in tests]) for fid, tests in out]


def scan_batteries():
    """fr_id -> set(battery relpaths); spec_num -> set(battery relpaths)."""
    fr_refs, spec_refs = {}, {}
    for top in TEST_GLOBS:
        base = os.path.join(ROOT, top)
        for dirpath, _dirs, files in os.walk(base):
            for fn in files:
                if not (fn.startswith("test_") and fn.endswith(".py")):
                    continue
                path = os.path.join(dirpath, fn)
                rel = os.path.relpath(path, ROOT)
                try:
                    text = open(path, encoding="utf-8",
                                errors="replace").read()
                except OSError:
                    continue
                for tok in FR_TOKEN.findall(text):
                    fr_refs.setdefault("FR-" + tok, set()).add(rel)
                m = re.match(r"test_(?:spec|fr)(\d{3})", fn)
                if m:
                    spec_refs.setdefault(m.group(1), set()).add(rel)
                else:
                    spec_refs.setdefault("*", set()).add(rel)
    return fr_refs, spec_refs


def collect():
    fr_refs, spec_refs = scan_batteries()
    specs = {}
    for d in sorted(os.listdir(SPECS_DIR)):
        spec_md = os.path.join(SPECS_DIR, d, "spec.md")
        if not os.path.isfile(spec_md):
            continue
        lines = open(spec_md, encoding="utf-8").read().splitlines()
        frs = extract_frs(lines)
        claims_ids = None
        claims_path = os.path.join(SPECS_DIR, d, "aee-claims.json")
        if os.path.isfile(claims_path):
            try:
                bundle = json.load(open(claims_path))
                claims_ids = [c["id"] for c in bundle["claims"]]
            except (ValueError, KeyError) as exc:
                print(f"ERROR: unreadable claims bundle {claims_path}: {exc}")
                sys.exit(2)
        num = d[:3]
        rows = []
        for fid, named in frs:
            kinds = []
            if named:
                kinds.append("spec-named: " + ", ".join(named))
            if fid in fr_refs:
                kinds.append("battery FR-named: "
                             + ", ".join(sorted(fr_refs[fid])))
            elif num in spec_refs:
                kinds.append("battery spec-level: "
                             + ", ".join(sorted(spec_refs[num])))
            rows.append({"fr": fid, "coverage": kinds})
        specs[d] = {"rows": rows, "claims_ids": claims_ids}
    return specs


def orphans_of(specs):
    out = []
    for d, data in specs.items():
        for row in data["rows"]:
            if not row["coverage"]:
                out.append(f"{d}#{row['fr']}")
    return sorted(out)


def render(specs, orphans, baseline):
    total = sum(len(v["rows"]) for v in specs.values())
    lines = [
        "# FR -> test traceability matrix",
        "",
        "GENERATED by tools/traceability.py from the spec files — "
        "never hand-edit. Regenerate with:",
        "",
        "    python3 tools/traceability.py --write",
        "",
        f"Specs: {len(specs)} · FRs: {total} · covered: "
        f"{total - len(orphans)} · orphans (baselined): {len(orphans)}",
        "",
        "Coverage kinds: `spec-named` = the spec text names acceptance "
        "tests for the FR; `battery FR-named` = a test battery references "
        "the FR id; `battery spec-level` = a spec battery file exists "
        "but does not name FRs. An FR with no kind is an orphan; the CI "
        "gate (spec 036 FR-036-01, ratchet form) fails on orphans that "
        "are not in tools/traceability-baseline.json.",
        "",
    ]
    for d, data in specs.items():
        lines.append(f"## {d}")
        lines.append("")
        lines.append("| FR | Coverage |")
        lines.append("|---|---|")
        for row in data["rows"]:
            cov = "; ".join(row["coverage"]) if row["coverage"] else "**ORPHAN**"
            lines.append(f"| {row['fr']} | {cov} |")
        if data["claims_ids"] is not None:
            spec_ids = {r["fr"] for r in data["rows"]}
            claim_ids = set(data["claims_ids"])
            if spec_ids != claim_ids:
                lines.append("")
                lines.append(
                    "Claims cross-check: "
                    f"FRs in spec but not in aee-claims.json: "
                    f"{sorted(spec_ids - claim_ids) or 'none'}; "
                    f"claims without an FR definition in spec.md: "
                    f"{sorted(claim_ids - spec_ids) or 'none'}.")
        lines.append("")
    return "\n".join(lines) + "\n"


def main():
    write = "--write" in sys.argv
    update = "--update-baseline" in sys.argv
    specs = collect()
    orphans = orphans_of(specs)
    baseline = []
    if os.path.isfile(BASELINE):
        baseline = json.load(open(BASELINE)).get("orphans", [])
    if write or update:
        with open(MATRIX, "w") as f:
            f.write(render(specs, orphans, baseline))
        print(f"matrix written: {MATRIX} "
              f"({sum(len(v['rows']) for v in specs.values())} FRs, "
              f"{len(orphans)} orphans)")
    if update:
        with open(BASELINE, "w") as f:
            json.dump({
                "note": "Orphan FRs recorded by tools/traceability.py "
                        "--update-baseline. The CI gate fails on any "
                        "orphan NOT in this list. Shrink it by giving "
                        "the FR a named test or a battery reference; "
                        "never grow it without recording why in the "
                        "change that does it.",
                "orphans": orphans,
            }, f, indent=1)
            f.write("\n")
        print(f"baseline updated: {len(orphans)} orphans recorded")
        return 0
    new = [o for o in orphans if o not in set(baseline)]
    gone = [o for o in baseline if o not in set(orphans)]
    print(f"traceability: {sum(len(v['rows']) for v in specs.values())} FRs, "
          f"{len(orphans)} orphans ({len(baseline)} baselined), "
          f"{len(new)} new, {len(gone)} resolved")
    for o in gone:
        print(f"  resolved (consider --update-baseline): {o}")
    if new:
        print("NEW ORPHAN FRs (no named test, no battery reference):")
        for o in new:
            print(f"  - {o}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
