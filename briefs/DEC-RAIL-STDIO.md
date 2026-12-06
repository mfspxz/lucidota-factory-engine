# Factory order DEC-RAIL-STDIO

Project: Memory System
Title: Rail stdio transport decision

Acceptance: 

Target repo: /home/hatch/workspace/memory-system
Your worktree: /home/hatch/workspace/factory-engine/worktrees/DEC-RAIL-STDIO (branch codeall/DEC-RAIL-STDIO, based on codeall/staging)

Resolved sources (use directly, no re-discovery):
(no IR-resolved sources; work from the order text and the target repo)

DECISION-GATED ORDER: resolve every engineering decision yourself from the existing specifications and doctrine in the repo/estate. Record each decision and its basis in result.json under "decisions". Do NOT stop to ask. Holds remain only for actual expenditure, credentials, legal authorization, or indispensable human acts — if the order truly requires one of those, report blocked with that gate.

RULES (binding):
1. Write the production code (or the document/artifact) this order requires. No sketches, stubs, TODO shells. Rust for estate code; follow the repo's existing structure and conventions.
2. DO NOT compile or test anything: no cargo build/check/test, no npm build/test, no test runners. This phase is code production only.
3. Work ONLY inside your worktree. Commit ALL your changes on the current branch with message "DEC-RAIL-STDIO: <summary>".
4. If the order requires actual expenditure, credentials, a legal act, an indispensable human act, or a Drive create/upload, do not attempt it: report blocked (below) with the gate name (SPEND, CREDENTIAL, LEGAL, DRIVE, HUMAN).
5. As your FINAL act, write result.json in the worktree root and commit it:
landed: {"status":"landed","files":["relative/path",...],"summary":"what was built"}
blocked: {"status":"blocked","gate":"SPEND|CREDENTIAL|LEGAL|DRIVE|HUMAN","summary":"why"}
Decision-gated orders add "decisions":[{"question":"...","decision":"...","basis":"..."}].
6. Never write to any branch other than your own. Never use git reset/stash/clean/force.
