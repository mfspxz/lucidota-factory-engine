# Factory order PIPE-BACKUP-AND-DATA

Project: Backup and Data
Title: Canonical pipeline: Backup and Data

Acceptance: Canonical pipeline for Backup and Data (Operation Dialed In switch, 2026-11-26). Complete when every member clause mapped to this pipeline in ~/workspace/dialed-in/factory-switch-2026-11-26/coverage-map.jsonl is Proven under its own preserved predicate (text in jobs.acceptance; sha256 in the coverage map), or carries a recorded gate/disposition. 200 member clauses. Work member clauses in the pipeline's own gap order; preserve each member's acceptance text verbatim. Cross-cutting obligations tagged on member clauses (rust-conversion, organelle-conversion, cloudflare-port) are finish criteria of this pipeline, discharged with the shared pass PIPE-ESTATE-VERIFY. First unlanded member clauses: BACKUP-HT-SNAPSHOT, BACKUP-MONOREPO, BKX-001, BKX-002, BKX-003.

Target repo: /home/hatch/workspace/proof-ledger
Your worktree: /home/hatch/workspace/factory-engine/worktrees/PIPE-BACKUP-AND-DATA (branch codeall/PIPE-BACKUP-AND-DATA, based on codeall/staging)

Resolved sources (use directly, no re-discovery):
(no IR-resolved sources; work from the order text and the target repo)

RULES (binding):
1. Write the production code (or the document/artifact) this order requires. No sketches, stubs, TODO shells. Rust for estate code; follow the repo's existing structure and conventions.
2. DO NOT compile or test anything: no cargo build/check/test, no npm build/test, no test runners. This phase is code production only.
3. Work ONLY inside your worktree. Commit ALL your changes on the current branch with message "PIPE-BACKUP-AND-DATA: <summary>".
4. If the order requires actual expenditure, credentials, a legal act, an indispensable human act, or a Drive create/upload, do not attempt it: report blocked (below) with the gate name (SPEND, CREDENTIAL, LEGAL, DRIVE, HUMAN).
5. As your FINAL act, write result.json in the worktree root and commit it:
landed: {"status":"landed","files":["relative/path",...],"summary":"what was built"}
blocked: {"status":"blocked","gate":"SPEND|CREDENTIAL|LEGAL|DRIVE|HUMAN","summary":"why"}
Decision-gated orders add "decisions":[{"question":"...","decision":"...","basis":"..."}].
6. Never write to any branch other than your own. Never use git reset/stash/clean/force.
