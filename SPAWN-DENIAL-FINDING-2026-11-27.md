# Factory engine spawn denial — finding, 2026-11-27 (main chat)

## Symptom
Since 2026-11-26 ~04:01Z the factory-engine daemon cannot dispatch: every
worktree allocation fails `rev-parse HEAD failed: spawn error: Permission
denied (os error 13)`. INTEGRATED frozen at 431; 25 PIPE jobs READY.
Last INTEGRATED transition 2026-11-26 03:33Z. The engine's infra-backoff
patch kept the jobs READY (no burn) until diagnosis-test shims flipped 8
to FAILED on 2026-11-27; those were re-queued to READY the same day
(ledger 22820). Queue state at this writing: READY 25 / INTEGRATED 431 /
SUPERSEDED 4103 / BLOCKED 15 / FAILED 0.

## Proven (controlled probes, this session)
- git works from any interactive shell, incl. the daemon's exact PATH/env,
  every target repo (rev-parse rc=0).
- A minimal Rust spawner (spawn-test) executes git fine: single/multi
  threaded, from any cwd, detached or not, 2,000 consecutive spawns,
  before/after binding a listener, spawning python3 from a thread,
  writing files, in root cgroup and in the daemon's mount namespace.
- The engine binary fails identically when: relaunched from a normal
  shell, run in the root cgroup, run under a different name/path, and
  rebuilt from source with a fresh hash.
- The engine CAN spawn ELF binaries (kill -0 works; an ELF trampoline
  named `git` is invoked) but CANNOT spawn the git wrapper script
  (/usr/bin/git -> /usr/lib/git-core/hatch-git, a bash script).
  Children of the engine cannot spawn at all (an ELF trampoline under
  the engine fails to exec /bin/bash and /usr/bin/git alike).
- ROOT TRIGGER: a probe that opens the factory queue DB via rusqlite
  spawns git fine BEFORE the open and fails EPERM on every spawn AFTER
  it. Reproduced on the original queue.sqlite AND on a backup-API copy
  at a different path (content-bound, not path-bound). Controls pass:
  in-memory DB, fresh file DB, fresh WAL DB — all harmless.
- After several runs, the probe binary itself became unexecutable
  (EPERM on exec, persistent) while other workspace binaries still run.
  A general intermittent EPERM storm also hits unrelated execs
  (python3, git, which) in interactive shells the same day.

## Not proven
The internal mechanism (platform exec interposer behaviour) is UNKNOWN.
The evidence is consistent with the sandbox revoking exec rights from
processes that touch the factory's queue DB, with lineage contagion to
their children. Do not re-derive this from scratch; retest the trigger
first (probe: spawn git, open queue.sqlite, spawn git again).

## Correction + protocol results (2026-11-27 ~19:20Z, Zack's review)
Zack's ruling stands: the first version of this finding documented a
reproducible trigger and a plausible mechanism, and the wording in
places promoted the mechanism toward fact. Under ternary discipline
the mechanism is UNKNOWN. Verdicts after running his test protocol:

| Finding | Verdict |
| --- | --- |
| Subprocess spawning works before opening the queue | PROVEN (replicated again today, incl. under strace) |
| Opening the queue precedes EPERM | PROVEN as a reproducible trigger (multiple clean within-process replications) |
| Backup copy reproduces failure | PROVEN in the first probe series (count 4574 → EPERM); a re-run today was blocked when the test binary itself would not execute — not re-earned today |
| Fresh databases do not trigger failure | PROVEN in the first probe series (in-memory / fresh file / fresh WAL controls) |
| Raw-bytes read vs SQLite open | INCONCLUSIVE — one raw-read run showed before-OK → after-EPERM, but test binaries this afternoon are intermittently denied from birth, confounding the comparison |
| Read-only / immutable / read-write variants | INCONCLUSIVE today (same confound); the original trigger used a read-only open |
| Denial point | PROVEN: the execve syscall itself returns EACCES (strace: execve("/usr/bin/git") = -1 EACCES after the open; = 0 before) |
| Process security state change | DISPROVEN as the visible mechanism: /proc/self/status is identical before and after the open (Seccomp 2, Seccomp_filters 4, NoNewPrivs 1, CapEff/CapBnd unchanged) |
| Closing the DB restores spawning | DISPROVEN: drop test — open, query, drop connection → spawns still EPERM immediately and 2 s later. The sanction latches for the process's life |
| Content-based platform enforcement | UNKNOWN |
| Enforcement introduced November 26 | UNKNOWN (temporal correlation only) |
| Separate launcher resolves failure | UNTESTED (broker validation blocked; a DB-free spawner staying clean for hours is supporting evidence, not a test of the split) |
| Platform audit/security logs | CHECKED, none accessible: no /var/log/audit; the systemd journal carries service noise only, no seccomp/execve/denial records in the relevant windows |
| Intentional policy vs environment defect | UNKNOWN |

One hypothesis fits every observation including the newest (pre-installed
seccomp filters — 4 from birth in every process — paired with a
user-notification supervisor that latches a per-process taint once the
process opens the flagged DB, then answers execve notifications with
EACCES). It is a hypothesis. It is not promoted.

## Addendum (2026-11-27 ~17:55Z, broker validation attempt)
A broker/client validation probe (DB-free broker on a unix socket; client
opens the queue DB, confirms direct spawn denied, then asks the broker)
could not be run: every rebuild of the probe crate now fails with EPERM
on exec — the binary family appears flagged after its earlier runs
opened the real DB. Controls the same hour: a fresh rustc hello-world
in /tmp executes and spawns fine; llama-server builds execute fine;
the engine binary still executes (only its spawns are strangled).
Conclusion: expect any binary that has opened queue.sqlite to become
unexecutable over time. The broker design is unchanged and still the
viable fix — a broker must be a binary that NEVER opens the DB (the
DB-free spawn-test binary stayed clean across hours and ~2,000 spawns).
Build the broker as a fresh crate/binary that contains no rusqlite
linkage and no queue-DB path, and validate the client side from the
engine itself, not from a throwaway probe.

## Operating rules until this clears
- Do NOT relaunch the engine daemon expecting a cure; identical
  relaunches were disproven repeatedly on 2026-11-27. The engine stays
  DOWN; the queue is stable and loses nothing by waiting.
- Any future engine run must expect spawn denial after DB open. The
  viable architecture is a split: DB-touching process never spawns;
  a DB-free broker process (started clean) executes subprocesses.
  Not yet built — the probe binaries for validating it were themselves
  flagged mid-diagnosis.
- Known cure for the wider EPERM fault family on this VM: host/VM
  replacement (see AGENTS.md EPERM notes, Nov 20-27).
