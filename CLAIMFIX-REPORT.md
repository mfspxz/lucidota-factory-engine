# CLAIMFIX — factory-engine claim-path fix (PIPE WAVE agent 1/16)

Date: 2026-11-27. Repo: `~/workspace/factory-engine` (single-file Rust, `src/main.rs`; not a git repo).
Backup of the pre-fix source: `src/main.rs.bak-claimfix`, sha256 `f8bdda21d57571937ef93343f6c8740d5cdf1dba42fc85d157d63cbb10867478`.
Fixed source: `src/main.rs`, sha256 `34b4b117c80fe297e532b04074b91705d43436f23f024ddcca242f14350ec15a`.
Built binary: `target/release/factory-engine`, sha256 `751743a42ba83225d3762515d12030a1a27d602b5fb7397374369cea9c8d47f5` (cargo build --release; only the 2 pre-existing unused-import warnings).
Full diff: `test-claimfix/claimfix.diff` (153 lines).

Deployment state observed at report time (not done by this agent): the binary at the production path `~/workspace/factory-engine/factory-engine` is now byte-identical to the fixed build (same sha256, different inode, mtime 2026-11-27 07:43 — copied by another lane after this agent's build finished at 06:42). The production daemon is currently NOT running (`engine.pid` = 92625, dead). Per this brief the production daemon was not restarted by this agent; restarting it to pick up the fixed binary is the parent's step. Live `queue.sqlite` was never touched by the fix work — final counts re-verified identical to the pre-fix snapshot: SUPERSEDED 4,103 · INTEGRATED 431 · READY 25 · BLOCKED-CREDENTIAL 6 · BLOCKED-LEGAL 7 · BLOCKED-DRIVE 1 · BLOCKED-HUMAN 1 (BLOCKED total 15) · total 4,574.

## The defect (proven before the fix)

Dispatch claimed exactly one job — `SELECT id, target_repo FROM jobs WHERE state='READY' ORDER BY is_repair DESC, position ASC, id ASC LIMIT 1` — and when that job's worktree allocation failed with a host spawn-EPERM (infra class), dispatch set a **global** 60s backoff and broke the loop. Positions 2–25 were never tried. In production this starved the whole queue behind PIPE-BACKUP-AND-DATA, whose target repo (`/home/hatch/workspace/proof-ledger`) has no HEAD reachable under the spawn storm. Separately, READY→READY backoff transitions landed in `logs/receipt-failures.log` as FAILED receipts (267 of 1,230 FAILED lines in the production log were these backoff receipts).

## The fix (three changes, all in `src/main.rs`)

1. **Scan continuation + per-job backoff.** The claim now fetches up to `LIMIT 64` READY candidates in the same order (`is_repair DESC, position ASC, id ASC`). The global `alloc_backoff_until` is replaced by a per-job cooldown map (`alloc_backoff: HashMap<String, Instant>`, 60s per job). On an infra-class allocation failure the engine records that job's READY→READY backoff transition + receipt, inserts only that job's cooldown, and **continues scanning** the remaining candidates in the same pass (bounded by `MAX_ALLOC_TRIES_PER_PASS = 25`). New log line on each such failure: `… worktree allocation spawn failure (infra); job cooling down 60s, scan continues`.
2. **Receipt retry ladder.** The receipt thread previously retried the ledger append only twice inside ~2s — exactly the window in which a spawn storm also denies the thread's own python3 child. It now retries on a ladder of `[0, 2, 5, 15, 30, 60]` seconds (~112s total, 6 attempts) and, if all fail, the FAILED line in receipt-failures.log now appends the append's stderr (`:: last error: …`) so the failure cause is diagnosable.
3. **Claim-query hardening** — see the dedicated section below.

## Test method

All tests ran the fixed binary against **copies** of the live queue (sqlite backup API, WAL-safe, read-only source) under `test-claimfix/`, never the live DB. A PATH shim (`test-claimfix/shim/git`) forces any git call against `/home/hatch/workspace/proof-ledger` to fail with `spawn error: Permission denied (os error 13)` — PIPE-BACKUP-AND-DATA's allocation is thus deterministically infra-failing. A fake opencode (`test-claimfix/fakebin/opencode`) exits 0 immediately and writes no result.json, so a dispatched job goes READY→RUNNING and then RUNNING→FAILED on the missing result — RUNNING is the dispatch proof. Scenarios were prepared by `test-claimfix/prep_db.py` (all READY rows parked to HELD-TEST except the scenario jobs).

## Evidence

### (a) Scan continuation — PROVEN, including a full dispatch to RUNNING

Across ~60 paired dispatch cycles in the scan runs, every PIPE-BACKUP-AND-DATA infra failure was followed ~3s later by an allocation attempt on the later READY job (PIPE-TEST-CLAIMFIX) in the same pass. Under the old code the loop broke on the first failure and position 2 was never tried.

Decisive run (daemon detached with setsid, test home `test-claimfix/run-scan2`, transitions from the queue copy):

| ts | job | transition |
|---|---|---|
| 1795768967 | PIPE-BACKUP-AND-DATA | READY → READY (infra backoff, forced by shim) |
| 1795768968 | PIPE-TEST-CLAIMFIX | READY → RUNNING (worktree `run-scan2/worktrees/PIPE-TEST-CLAIMFIX`) |
| 1795768976 | PIPE-TEST-CLAIMFIX | RUNNING → FAILED (no valid committed result.json — expected with the fake opencode; dispatch was the proof target) |

One second after the head-of-line job's forced allocation failure, the later READY job dispatched. PIPE-BACKUP-AND-DATA then kept retrying on its own ~60s cadence (ts 1795769031, 1795769095, 1795769210) without freezing anything else.

Environmental note, recorded because it cost most of the test time: test daemons parented to short-lived exec sessions had their child execs (git/python3) denied at ~100% for hours during the 16-agent wave's spawn storm — the later job was *claimed and attempted* in every one of those cycles but its own allocation was also spawn-denied. The identical binary and queue copy dispatched immediately once the daemon ran detached (setsid), the same way the production daemon runs. The engine's infra classification of the storm failures was correct behaviour throughout: jobs stayed READY, no attempts were consumed, no state was corrupted.

### Per-job (not global) backoff — PROVEN

In every run, PIPE-BACKUP-AND-DATA retried on its own ~63s cadence (e.g. 1795762198 → 1795762261) while PIPE-TEST-CLAIMFIX was attempted independently seconds after each of BACKUP's failures. No cycle shows a global 60s dispatch freeze.

### (b) Backoff receipts — engine side PROVEN; one out-of-scope blocker remains

The retry ladder is verified by timestamp arithmetic in the test homes' `logs/receipt-failures.log`: FAILED lines land exactly +112s after their transition (2+5+15+30+60), and queued receipts ladder sequentially (transition 1795764193 → FAILED at 1795764305; next transition 1795764256 → FAILED at 1795764417 = 112s after the first receipt's ladder finished). FAILED lines now carry the diagnostic suffix, e.g.:

`[1795764305] FAILED receipt: factory-engine PIPE-TEST-CLAIMFIX READY->READY (infra backoff) :: worktree allocation spawn failure: … :: last error: spawn error: Permission denied (os error 13)`

**Blocker outside this repo (named, not fixed here):** receipts still cannot land in production because the ledger writer binary is missing — `ledger_append.py` shells to `~/workspace/ledger-rs/target/release/ledger`, which does not exist (the `ledger-rs/target` tree was removed, consistent with the 2026-11-26 Rust-target sweep). Every append currently crashes with FileNotFoundError, reproduced by direct invocation. The ledger itself is still written by other paths. Until ledger-rs is rebuilt, no engine receipt can land; once the writer exists again, the ladder above is what makes backoff receipts survive spawn-storm windows instead of dying inside 2s.

## Claim-query hardening (added requirement)

**Before:** the claim query had no PIPE filter. Legacy protection lived only in (i) the SUPERSEDED state values of legacy rows and (ii) `canonical_active()` guards on the re-ready paths — the readiness recompute inside `transition()` (~line 236) and `cmd_seed`. A legacy row hand-set (or buggily reset) to READY would have been claimed immediately — it sorts before the PIPE jobs.

**After:** the claim query is built conditionally, the same pattern as the readiness recompute. When `canonical_active(conn)` is true, the candidate query carries `AND id LIKE 'PIPE-%'`; when canonical mode is off (no/empty `canonical_map`), the query is the original unfiltered one and pre-switch behaviour is preserved verbatim:

- Canonical active: `SELECT id, target_repo FROM jobs WHERE state='READY' AND id LIKE 'PIPE-%' ORDER BY is_repair DESC, position ASC, id ASC LIMIT 64`
- Canonical inactive: `SELECT id, target_repo FROM jobs WHERE state='READY' ORDER BY is_repair DESC, position ASC, id ASC LIMIT 64`

**Proof on queue copies** (legacy row **C11** hand-set to READY at position 0 — first in claim order — targeting a healthy scratch repo):

- *Filter scenario* (canonical_map intact, 4,549 rows): daemon ran 4+ dispatch cycles in the window ts ≥ 1795764114. Transitions in window: exactly 4, all PIPE-TEST-CLAIMFIX. **C11 transitions in window: 0. C11 final state: READY, never claimed** — while the PIPE job behind it was claimed repeatedly. Without the filter, C11 would have been claimed first in every cycle.
- *Legacy scenario* (same setup, canonical_map emptied to 0 rows): C11 was attempted **first** (engine.log ts 1795765682), PIPE-TEST-CLAIMFIX 3s later, repeating on the 60s cadence (1795765746/49, 1795765809/12, 1795765873/76) — with canonical mode off, the claim scan reaches legacy rows exactly as before the switch.

## Answer to "What's the claim path" (verbatim)

The claim lives in `cmd_run`'s dispatch loop in `src/main.rs`. Before this fix it was the single-row query `SELECT id, target_repo FROM jobs WHERE state='READY' ORDER BY is_repair DESC, position ASC, id ASC LIMIT 1`, with a global 60s backoff `break` on infra allocation failure. After this fix it is the conditional, PIPE-filtered (when canonical mode is active) `LIMIT 64` candidate scan described above, with per-job 60s cooldowns and scan continuation on infra failure. The `canonical_active()` guard previously existed only in `transition()`'s readiness recompute (~line 236) and `cmd_seed`; it now also guards the claim itself.

## Verification boundary

TEST-VERIFIED on queue copies: scan continuation, per-job backoff, full dispatch of a later READY job to RUNNING behind a forced head-of-line infra failure, claim-filter negative and legacy-positive behaviour, receipt ladder timing and diagnostics. NOT done (per brief): production daemon restart, live-queue observation of the fixed binary, ledger-rs rebuild. The fixed binary is built and (as observed above) already copied to the production path by another lane; the daemon restart and the ledger-rs rebuild are the two remaining steps before the fix is live end-to-end.
