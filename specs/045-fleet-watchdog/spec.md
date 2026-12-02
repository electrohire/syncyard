# Feature Specification: Fleet Watchdog Program — sshd Self-Check and Hardware Watchdog

**Status**: **Implemented on the fleet** (2026-11-24 rollout;
tower-compute's on-site leg remains pending the owner's own
session, per his order). Landed in this repo by the 2026-12-02
spec-kit + AEE enforcement change from the program record
WATCHDOG-PROGRAM-2026-11-24.md (Desktop Access program folder).

## The gap

On 2026-11-24 the SSH route to tower-compute stalled for hours
while its GitHub runners kept working: the fault was in the
host's session path, invisible to every check that only asks
whether a service is "active". The owner's order: every machine
gets a self-check that its SSH server is really answering, with
a recovery pattern if it ever goes down, and the fixed-location
machines also get a hardware watchdog so a GPU death that
freezes the computer still leaves a recovery option. No reboot
of tower-compute was authorized under this program.

## Requirements

- **FR-001 — sshd self-check (Part A, all fleet Linux hosts).**
  A drop-in for the ssh unit sets Restart=always, RestartSec=5s;
  `syncyard-sshd-watchdog.timer` fires every 2 minutes and runs
  /usr/local/sbin/syncyard-sshd-watchdog.sh, which checks the
  unit is active AND that a real TCP connection to 127.0.0.1:22
  returns an "SSH-" banner within 5 s. Either failure restarts
  the unit and appends a timestamped line to
  /var/log/syncyard-watchdog.log; a still-failing post-restart
  probe logs SSHD_WATCHDOG_FAIL.
- **FR-002 — The banner probe is the point.** An sshd that is
  "active" but wedged (the tower-compute failure shape) passes
  is-active and fails the probe, and the probe failure is what
  triggers recovery.
- **FR-003 — Hardware watchdog (Part B, fixed-location
  machines).** The chipset watchdog device (Intel iTCO on the
  towers) is armed by systemd via
  /etc/systemd/system.conf.d/10-syncyard-watchdog.conf:
  RuntimeWatchdogSec=60, RebootWatchdogSec=10min, applied with
  `systemctl daemon-reexec` and verified from the journal and
  `systemctl show -p RuntimeWatchdogUSec`. If PID 1 stops
  petting the device, the hardware resets the machine with no
  human present. Honest limit: a userspace watchdog cannot run
  when the whole kernel is wedged; that case belongs to Part B,
  and Part A cannot cover it.
- **FR-004 — Pre-existing configuration is preserved.** The
  installer detects a pre-existing RuntimeWatchdogSec and leaves
  it in force rather than shadowing it (all three reachable
  fixed hosts already had one: tower-offsite 30 s, mini-server
  30 s, sbc-inference 120 s).
- **FR-005 — Applicability and exclusions.** Part A: every fleet
  Linux host. Part B: fixed-location machines with a watchdog
  device; laptop-bench is Part A only (no /dev/watchdog, recorded
  NOT AVAILABLE, and enabling Part B config there must not break
  boot). air-inference (household Mac) and the webinar laptop
  (not fleet-owned) are excluded; nothing is installed on them
  without the owner's explicit go.
- **FR-006 — Every recovery is logged.** Each probe failure,
  restart, and recovery appends a timestamped line to
  /var/log/syncyard-watchdog.log, so any state change can be
  explained from the log.

## Test cases

- TC-1 (FR-001) Crash recovery: on the pilot host, stop the ssh
  unit; within one timer interval the banner probe passes again
  and the watchdog log carries the restart line.
- TC-2 (FR-001, FR-002) Hang recovery: SIGSTOP the sshd listener
  on the pilot host; the banner probe fails, the watchdog
  restarts the unit, the probe passes, and the log carries
  SSHD_WATCHDOG recovered. **PASS 2026-11-24 on tower-offsite**
  against the real sshd.service (log lines 2026-11-24T12:47:36Z /
  12:47:41Z).
- TC-3 (FR-003) Freeze recovery: on site only, with the owner's
  go, in a maintenance window: SIGSTOP PID 1 on a tower; the
  hardware watchdog resets the machine within
  RuntimeWatchdogSec plus margin and it returns unattended.
  **Not run** (awaits the owner's on-site session).
- TC-4 (FR-005) No watchdog device: enabling the Part B config
  on a machine without /dev/watchdog must not break boot; the
  journal shows systemd continuing without a hardware watchdog.
  **Recorded for laptop-bench**: Part B NOT AVAILABLE, as
  expected.

## Rollout record (2026-11-24)

1. Pilot: tower-offsite, DONE. Part A installed (timer active);
   TC-2 passed against the real sshd.service.
2. mini-server and sbc-inference: Part A installed, timers
   active.
3. laptop-bench: Part A installed; Part B NOT AVAILABLE (no
   /dev/watchdog device), as expected for the laptop.
4. tower-compute: on site with the owner (onsite sheet), Parts A
   and B, plus the runner sudoers drop-in. PENDING his session.
