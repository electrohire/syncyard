# Feature Specification: GPU Arbiter — On-Demand Analyzer and Scheduled paird Windows

**Status**: **Implemented on tower-compute** (2026-11-29; TC-1 to
TC-5 passed live, TC-6 evidence-based). Landed in this repo by the
2026-12-02 spec-kit + AEE enforcement change from the program
record GPU-ARBITER-SPEC-2026-11-29.md (Desktop Access program
folder), which remains the build record.

## The gap

paird at its registered fingerprint (about 22.6 GB across both
cards) and the EdgeLab analyzer (2,650 MiB on GPU0) cannot coexist
on tower-compute in any tensor split (proven 2026-11-29 by trial
loads at splits 7,16 and 6,17, both OOM), so the cards are
arbitrated, not shared. The analyzer starts on demand when the app
calls it and stops when idle; paird takes scheduled windows with
priority.

## Components (all on tower-compute, tpierson user scope)

1. Analyzer backend: the standing `edgelab-analyzer.service`,
   moved to 127.0.0.1:8779 by a systemd drop-in
   (`EDGELAB_ANALYZER_PORT=8779`), not enabled at boot. Its code,
   models, and data dir are untouched.
2. `edgelab-analyzer-proxy.socket`: listens on 127.0.0.1:8771 (the
   port the EdgeLab app already uses). Enabled at boot.
3. `edgelab-analyzer-proxy.service`: `systemd-socket-proxyd
   --exit-idle-time=5min 127.0.0.1:8779`, Requires the backend,
   and waits for backend /health (ExecStartPre, up to 90 s) before
   proxying, so the first app call waits for model load instead of
   failing.
4. Idle stopper: `gpu-arbiter-idle-stop` script + 5-minute user
   timer. Stops the backend only when ALL hold: proxy service
   inactive, no established connections to 8779, no analyzer job
   file in a non-terminal state, and the newest job-file activity
   is at least IDLE_MINUTES old (default 10).
5. Window arbiter: `gpu-arbiter` script + 1-minute user timer,
   reading `~/.syncyard/gpu-arbiter/windows.json` (list of
   {name, start, end}, ISO 8601 with offset). Every tick logs a
   timestamped state line to
   `~/.syncyard/gpu-arbiter/arbiter.log` and converges: inside a
   window, paird active (runner user scope), analyzer backend
   stopped, proxy socket stopped (8771 refuses, so the app shows
   its honest analyzer-down state); outside a window, paird
   stopped, proxy socket active, backend left to the on-demand
   and idle-stop machinery. A manual paird start outside a window
   is stood down within a minute, by design, and the log says why.

## Requirements

- **FR-001 — On-demand start.** With the backend stopped and the
  proxy socket active, a request to 127.0.0.1:8771/health returns
  the analyzer's own health (ready=true, backend "real") without
  any manual service start.
- **FR-002 — Idle stop.** The backend stops automatically when
  idle per component 4, and never stops while a job file is in a
  non-terminal state.
- **FR-003 — Window state.** Inside a registered window, paird is
  active at its registered fingerprint and the analyzer backend
  and proxy socket are inactive.
- **FR-004 — Window end.** At window end, paird stops and the
  proxy socket returns, without manual action.
- **FR-005 — No tenant modification.** No EdgeLab or paird code,
  model, or data files are modified. All changes are systemd
  units, drop-ins, and arbiter scripts under
  ~/.config/systemd/user and ~/.syncyard/gpu-arbiter.
- **FR-006 — Logged actions.** Every arbiter and idle-stop action
  is logged with a timestamp and the reason, so any state change
  can be explained from the log.
- **FR-007 — Interrupted jobs survive.** Analyzer jobs interrupted
  by a window are not lost: the analyzer's own persisted-job
  resume re-queues them at next start.

## Test cases

- TC-1 (FR-001): backend stopped, socket active; curl /health via
  8771; expect ready=true, backend real, backend service active
  afterwards. **PASS 2026-11-29** (24.5 s cold start).
- TC-2 (FR-001): GET /jobs/<existing completed job id> via 8771
  returns the stored record. **PASS 2026-11-29**.
- TC-3 (FR-002): with proxy service stopped and IDLE_MINUTES=0,
  run the idle stopper; expect the backend stops and GPU0 frees
  its allocation; TC-1 again proves restart on demand. **PASS
  2026-11-29**.
- TC-4 (FR-003): register a window covering now; run the arbiter;
  expect paird active and serving /v1/models, backend inactive,
  socket inactive, 8771 refusing connections. **PASS 2026-11-29**.
- TC-5 (FR-004): move the window end into the past; run the
  arbiter; expect paird inactive and socket active; restore the
  real window and paird returns by the mechanism alone. **PASS
  2026-11-29**.
- TC-6 (FR-007): not live-tested (no sacrificial job); evidence
  is the analyzer's own resume log line of 2026-11-28
  ("re-queued 0 persisted job(s)", none outstanding) and its
  persisted job files. **Evidence-based**.
