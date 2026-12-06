# Factory order DEC-HEAD-MODEL

Project: Memory System
Title: Change-head base model + training compute (SPEC S7.1)

Acceptance: 

Target repo: /home/hatch/workspace/memory-system
Your worktree: /home/hatch/workspace/factory-engine/worktrees/DEC-HEAD-MODEL (branch codeall/DEC-HEAD-MODEL, based on codeall/staging)

Resolved sources (use directly, no re-discovery):
(no IR-resolved sources; work from the order text and the target repo)

RULES (binding):
1. Write the production code (or the document/artifact) this order requires. No sketches, stubs, TODO shells. Rust for estate code; follow the repo's existing structure and conventions.
2. DO NOT compile or test anything: no cargo build/check/test, no npm build/test, no test runners. This phase is code production only.
3. Work ONLY inside your worktree. Commit ALL your changes on the current branch with message "DEC-HEAD-MODEL: <summary>".
4. If the order requires actual expenditure, credentials, a legal act, an indispensable human act, or a Drive create/upload, do not attempt it: report blocked (below) with the gate name (SPEND, CREDENTIAL, LEGAL, DRIVE, HUMAN).
5. As your FINAL act, write result.json in the worktree root and commit it:
landed: {"status":"landed","files":["relative/path",...],"summary":"what was built"}
blocked: {"status":"blocked","gate":"SPEND|CREDENTIAL|LEGAL|DRIVE|HUMAN","summary":"why"}
Decision-gated orders add "decisions":[{"question":"...","decision":"...","basis":"..."}].
6. Never write to any branch other than your own. Never use git reset/stash/clean/force.
