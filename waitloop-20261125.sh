#!/bin/bash
# Sanctioned wait-loop (AGENTS.md pattern): probe the flaky exec layer every
# 300s; 3 consecutive fully-clean rounds = clear; then requeue the no-HEAD
# furnace victims and relaunch the factory daemon. Cap 24 rounds (~2h).
ENG=/home/hatch/workspace/factory-engine
LOG=$ENG/logs/waitloop-20261125.log
exec >> "$LOG" 2>&1
echo "=== waitloop start $(date -u +%FT%TZ) ==="
probe_round() {
  local fail=0
  for repo in /home/hatch/workspace/park-send-wreck /home/hatch/workspace/noter /home/hatch/workspace/factory-engine/artifact-repo /home/hatch/workspace/notion-board; do
    for i in 1 2 3 4 5; do git -C "$repo" rev-parse HEAD >/dev/null 2>&1 || fail=1; done
  done
  for i in 1 2 3 4 5; do python3 -c "pass" 2>/dev/null || fail=1; done
  local pf=$ENG/.probe-write-test
  echo "probe-content-$$" > "$pf" 2>/dev/null || fail=1
  grep -q "probe-content-$$" "$pf" 2>/dev/null || fail=1
  rm -f "$pf"
  return $fail
}
clean=0
for round in $(seq 1 24); do
  if probe_round; then clean=$((clean+1)); echo "round $round: CLEAN ($clean/3) $(date -u +%FT%TZ)"
  else clean=0; echo "round $round: FAIL $(date -u +%FT%TZ)"; fi
  if [ "$clean" -ge 3 ]; then
    echo "layer clear after round $round - requeue + relaunch"
    python3 - <<'PYEOF'
import sqlite3, time
c = sqlite3.connect('/home/hatch/workspace/factory-engine/queue.sqlite')
now = int(time.time())
ids = [r[0] for r in c.execute("select id from jobs where state='FAILED' and id in (select job_id from transitions where to_state='FAILED' and detail like 'worktree allocation: no HEAD%')").fetchall()]
for jid in ids:
    c.execute("update jobs set state='READY', updated_at=? where id=?", (now, jid))
    c.execute("insert into transitions (job_id, from_state, to_state, detail, ts) values (?, 'FAILED', 'READY', ?, ?)",
              (jid, 'operator requeue 2026-11-25 (waitloop): no-HEAD allocation failures from the EPERM spawn-denial window; layer probe-clear, daemon relaunching on binary 2f6c38a8', now))
c.commit()
print(f"waitloop requeued {len(ids)} jobs")
PYEOF
    cd "$ENG" && FACTORY_WORKER_MODEL=router/auto setsid nohup ./factory-engine run >> logs/engine.log 2>&1 < /dev/null &
    echo "daemon relaunched $(date -u +%FT%TZ)"
    echo "DONE" > $ENG/waitloop-20261125.done
    exit 0
  fi
  sleep 300
done
echo "gave up after 24 rounds $(date -u +%FT%TZ)" > $ENG/waitloop-20261125.gaveup
echo "=== waitloop end (gave up) ==="
