# Feature Specification: GPU Management and Smart Scheduling

**Status**: **Specified — not yet built** (owner directive
2026-11-30). Landed in this repo by the 2026-12-02 spec-kit + AEE
enforcement change from the program record
GPU-MANAGEMENT-SPEC-2026-11-30.md (Desktop Access program
folder). The starting point (spec 043's arbiter) is live; the
management system specified here is not.

## The gap

The owner's directive (2026-11-30, fleet-wide): all GPU-using
work runs under Syncyard GPU management, no exceptions, and the
yard's scheduling optimizes across GPU and CPU resources. Today
GPU use is arbitrated on one host by spec 043's window arbiter;
nothing registers GPU tenants fleet-wide, jobs do not declare GPU
need, and admission is not checked against real VRAM.

## Starting point (already live)

- GPU arbiter on tower-compute (spec 043): paird vs the EdgeLab
  analyzer across GPU0 and GPU1 by registered windows, on-demand
  analyzer start through the socket proxy, idle stop. TC-1
  through TC-5 passed live.
- Gatekeeper sweep and queue: jobs already carry lane, expected
  minutes, and priority machinery (effective priority with aging)
  for CPU dispatch.
- Fleet inventory on record: tower-compute GPU0 RTX 4070 SUPER
  12 GB, GPU1 RTX 5060 Ti 16 GB (degraded PCIe link, x4 at
  5.0 GT/s); tower-offsite RTX 5060 Ti 8 GB almost fully held by
  its resident process (about 355 MiB free, 2026-11-12).

## Requirements

- **FR-001 — GPU registry.** Per Syncyard host, per GPU: model,
  total and free VRAM, current tenants (process, owner program,
  since when), and reservations. Refreshed by telemetry, readable
  by the gatekeeper and the sweep.
- **FR-002 — Declared need.** Every gatekeeper job that uses a
  GPU declares it at submit time (GPU count, minimum VRAM,
  exclusive or shareable, expected minutes). Undeclared GPU use
  is a submission defect.
- **FR-003 — Admission.** The scheduler admits a GPU job only
  when its declared need fits a real GPU on a candidate host, or
  when a registered window or a preemptible tenant makes room
  under policy. No silent oversubscription.
- **FR-004 — CPU/GPU placement.** Placement weighs what the job
  is bound by (GPU VRAM, GPU compute, CPU, RAM, disk, profile or
  session ties) across tower-compute and tower-offsite, per the
  standing tower-offsite candidacy rule. CPU-bound work does not
  sit in a GPU queue behind GPU work.
- **FR-005 — Windows and standing tenants.** Registered windows
  (the arbiter's windows.json pattern) generalize to any
  program. Standing interactive tenants (EdgeLab STT) are
  registered as non-preemptible; batch tenants are preemptible
  or window-bound by their registration.
- **FR-006 — Enforcement.** A periodic check compares live GPU
  processes against the registry. An unmanaged GPU process is
  reported to the owning chat and to the Syncyard chat the same
  cycle it is first seen; it is never killed on sight. Bringing
  it under management (register, window, or stand down) is the
  follow-through.
- **FR-007 — Progress and verdicts.** Every scheduled GPU job
  emits the standing timestamped progress indicators (work done
  vs total). Wrapper success is never the verdict; the payload
  verdict governs.
- **FR-008 — Local enforcement agent.** The tower-compute arbiter
  generalizes into the per-host agent that executes the
  scheduler's decisions (start, stop, window transitions) and
  logs every transition with a timestamp and a reason.

## Test cases

- TC-1 (FR-001) Registry accuracy: registry contents match
  nvidia-smi and the process list on tower-compute at check
  time, both GPUs, all tenants named.
- TC-2 (FR-003) Admission denial: a job declaring more VRAM than
  any GPU can free is held in queue with the reason recorded,
  never dispatched into an OOM.
- TC-3 (FR-005) Window arbitration: with a registered window
  active, a conflicting batch job waits; at window end it is
  admitted without manual action (extends spec 043 TC-4/TC-5).
- TC-4 (FR-004) CPU placement: a CPU-bound job submitted while
  both GPUs are busy is placed on a CPU lane on the better host
  and runs without waiting for a GPU.
- TC-5 (FR-006) Unmanaged detection: a GPU process started
  outside the gatekeeper appears in the enforcement report
  within one check cycle, named by host, GPU, and PID.
- TC-6 (FR-005) Preemption discipline: standing interactive
  tenants are never stopped by the scheduler under any test
  load; a window-bound tenant is stopped only at its window end
  or by its own program.

## Phasing

1. Registry and telemetry (FR-001, FR-006 detection half) on
   tower-compute, then tower-offsite.
2. Declared need at submit plus admission (FR-002, FR-003) in
   the gatekeeper.
3. Placement and generalized windows (FR-004, FR-005, FR-008),
   absorbing the existing arbiter.
4. Enforcement follow-through (FR-006 second half) once the
   program chats are notified and their work is registered.
