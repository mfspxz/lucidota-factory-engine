# Broker Validation — 2026-11-27 (run cut short; Arm A not completed)

Lane: broker-validation (main-chat dispatch, Zack's priority order
2026-11-27 22:56 CST). Evidence: ~/workspace/factory-engine/broker-lab/
(runs/ENV-run-20261128-a.txt, logs/, bin-copies/, db/, src-c/, src-crates/,
derive_files.py, run_probe.sh). This file was written by main from the
lane's final report after the lane's tool access was cut off mid-run;
the lane itself did not sign. Boot: 2026-11-28 05:16:41Z, boot_id ccec966e.

## Headline verdict

**H0/H1: UNKNOWN — INCONCLUSIVE-ENVIRONMENT** (lane 9 §4 terms). The
broker split remains **UNTESTED**. After the first successful poison
reproduction, every SQLite-calling probe binary became born spawn-denied
(fails its first spawn, before any DB touch), invalidating Arm A blocks
at step 2 (baseline) by construction. Do not promote the finding's
"separate launcher" line beyond UNTESTED; do not build the production
broker on this evidence.

## PROVEN this session

- **Poison reproduces on this boot.** twinA (cprobe copy), 05:51Z:
  `git rev-parse HEAD` rc=0, exact HEAD
  757880606a32ec27f304a69df832e08f415c20fa → read-only open +
  `SELECT count(*) FROM jobs` = 4549 → next spawn errno 13 (EACCES).
  Same-process latch, via system libsqlite3 3.45.1.
- **Protocol constant correction:** lane 9's expected count 4574 is
  wrong for the pinned snapshot. Snapshot sha256 verified
  (e2940f7c…e548a0e9, matches lane 9's pin); its README and a direct
  count give **4549 jobs**.
- **Born-denied probe class (phenomenon PROVEN, keying UNKNOWN).** After
  twinA's dose, every binary containing reachable call sites into the
  SQLite open/query API failed its first spawn with EACCES: cprobe
  (original, --build-id=none, unique-source-marker, XOR-obfuscated-SQL
  variants), cpoison, standalone probe2, dlopen probe3/t4v, t3v.
  Same-minute controls stayed clean: cstd (no SQLite), hsql (calls only
  sqlite3_libversion), t2imports (imports the full SQLite surface, never
  calls it). Varied without effect: whole-file hash (append), BuildID,
  source variation, SQL obfuscation, dlopen indirection, file path/name,
  launch argv, stdin/pointer-file launch. twinB (same bytes as twinA,
  never previously run) shares the denial — class keying, not per-copy
  behavior; both twins still execute (ping OK).
- **Content-identity spot checks:** a probe exec'd against the queue
  copy under an innocent /tmp name was born-denied; against the
  jobs-emptied derivative (e1b) born-denied; against a same-size random
  file NOT born-denied (before OK; its single after-failure is
  storm-confounded, unreplicated). Consistent with the denial key
  involving queue content identity that survives DELETE+VACUUM — not
  isolated further.
- **Fresh Rust binaries cannot execute on this boot (PROVEN).** rustc
  hello-world from 5 toolchains (1.92/1.94/1.97/1.99/stable): exec EPERM
  (rc 126) from /tmp and workspace, after cp/cat-rewrite/strip,
  debug/release, dynamic gnu target. Aged binaries (pl, born Nov 25)
  and gcc binaries execute; pl+appended-byte executes. Killed the Rust
  harness build; forced a C harness — a recorded deviation from lane 9's
  rusqlite client. **Affects every Rust lane estate-wide.**
- **Broker built and proven DB-free:** cbroker (sha256 679d9f6d…) —
  ldd shows libc only, zero sqlite strings, no DB path in source. Its
  spawn ability was never verified (no valid client existed).
- **E0 canary:** 12 samples, exactly 1 git-spawn EACCES, then clean;
  canary died with its session ~05:57Z. A separate storm-watch
  (06:01–06:07Z) documented a lineage-wide closure (python3 exec + cstd
  spawns denied, rounds 2–8, load falling 18→4.6), lifting by ~06:08Z.
  Derived files for E1/E5/E6 created and hash-logged; master hash
  unchanged throughout. Load-gate discipline honored; embed lane never
  touched; live queue.sqlite never opened; engine never relaunched.

## Not run

E2–E6 batteries (invalid under the born-denied class), Arm A (all 5
blocks), Arms B/C/D, the soak, E7's long-window sampling. One
designed-but-unrun test remains: a full-stealth client (XOR-obfuscated
dlsym names + SQL) to probe whether static detectability of SQLite-open
usage is the class key.

## Recommendation (lane's, adopted by main)

1. **Do not build the broker yet** — H1 is unearned; the remedy reverts
   to the platform-level cure.
2. Decisive paths, in order: (a) finish the stealth-client test — if a
   statically-undetectable client passes baseline and reproduces the
   latch, Arm A can run immediately against the already-built,
   proven-DB-free cbroker; (b) **VM/host replacement** (the finding's
   known cure for this fault family), then rebuild the Rust harness and
   run lane 9 Arm A exactly as specified on the healthy boot.
3. Escalate the two boot-level findings: fresh-Rust exec denial and the
   post-offense SQLite-binary class denial both bear directly on the
   production engine — if it is ever rebuilt or restarted under this
   fault regime, it faces both, independent of the broker question.
