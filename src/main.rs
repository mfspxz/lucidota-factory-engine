// factory-engine: deterministic execution engine for the CODE-ALL queue.
// One scheduler. SQLite ready queue + dependency DAG with transition-driven
// readiness. Git worktree/branch allocation per job, staging-branch
// integration, provider token buckets + resource gates, opencode workers,
// automatic ledger receipts. Zero LLM calls in the scheduler itself.
//
// Subcommands: seed | run | status
// Design notes: see ~/workspace/factory-takeover-2026-11-24/engine-build.md

use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::time::{SystemTime, UNIX_EPOCH};

const TERMINAL_OK: &[&str] = &["CODE-LANDED", "INTEGRATED"];
// Bound on worktree-allocation attempts per dispatch pass: the claim scan
// walks past jobs whose allocation just failed on the host spawn storm, but
// a pass never burns unbounded time re-trying allocations. Sized to the
// canonical pipeline count (25 PIPE-* jobs) so one pass can always reach
// every pipeline.
const MAX_ALLOC_TRIES_PER_PASS: usize = 25;

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

fn home() -> PathBuf {
    std::env::var("FACTORY_ENGINE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/home/hatch/workspace/factory-engine"))
}
fn db_path() -> PathBuf { home().join("queue.sqlite") }
fn queue_file() -> PathBuf {
    PathBuf::from("/home/hatch/workspace/factory-takeover-2026-11-24/QUEUE-ACCELERATED.jsonl")
}
fn ir_file() -> PathBuf {
    PathBuf::from("/home/hatch/workspace/factory-takeover-2026-11-24/throughput/correction/ir2-v2.jsonl")
}
fn opencode_bin() -> String {
    std::env::var("OPENCODE_BIN")
        .unwrap_or_else(|_| "/home/hatch/workspace/.npm-global/bin/opencode".to_string())
}
fn worker_timeout_secs() -> u64 {
    std::env::var("FACTORY_WORKER_TIMEOUT").ok().and_then(|v| v.parse().ok()).unwrap_or(2400)
}
fn max_slots_hard() -> usize {
    std::env::var("FACTORY_MAX_SLOTS").ok().and_then(|v| v.parse().ok()).unwrap_or(6)
}

fn log_line(msg: &str) {
    let line = format!("[{}] {}", now(), msg);
    println!("{}", line);
    let p = home().join("logs/engine.log");
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&p) {
        use std::io::Write;
        let _ = writeln!(f, "{}", line);
    }
}

// ---------- ledger receipts (async; receipts describe execution, never dictate it) ----------
struct ReceiptTx(Sender<String>);
impl ReceiptTx {
    fn send(&self, summary: String) {
        let _ = self.0.send(summary); // never blocks the daemon meaningfully; drop on full/dead
    }
}
fn spawn_receipt_thread() -> ReceiptTx {
    let (tx, rx) = channel::<String>();
    std::thread::spawn(move || {
        for summary in rx {
            // Retry across the host's spawn-denial (EPERM) storm window, not
            // just 2 attempts inside 2s. The old window guaranteed failure
            // for exactly the receipts that matter most: infra-backoff
            // transitions are emitted *while* the storm is denying process
            // spawns — including this thread's python3 child — so both
            // attempts died inside the same sub-second-to-minutes outage
            // and the receipt landed in receipt-failures.log as FAILED
            // (267 READY->READY backoff receipts lost 2026-11-26/27).
            // Receipts are async and never gate execution, so the thread
            // can afford a ~2-minute bounded retry ladder; the final
            // failure line now carries the append's stderr for diagnosis.
            const RETRY_DELAYS_SECS: [u64; 6] = [0, 2, 5, 15, 30, 60];
            let mut ok = false;
            let mut last_err = String::new();
            for delay in RETRY_DELAYS_SECS {
                if delay > 0 { std::thread::sleep(std::time::Duration::from_secs(delay)); }
                let out = Command::new("python3")
                    .arg("/home/hatch/workspace/custom-skills/local-ledger-append/scripts/ledger_append.py")
                    .arg("--actor").arg("factory-engine")
                    .arg("--type").arg("factory-transition")
                    .arg("--summary").arg(&summary)
                    .stdout(Stdio::piped()).stderr(Stdio::piped())
                    .output();
                match out {
                    Ok(o) if o.status.success() => { ok = true; break; }
                    Ok(o) => {
                        last_err = String::from_utf8_lossy(&o.stderr).trim().to_string();
                    }
                    Err(e) => { last_err = format!("spawn error: {}", e); }
                }
            }
            if !ok {
                let p = home().join("logs/receipt-failures.log");
                if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&p) {
                    use std::io::Write;
                    let _ = writeln!(f, "[{}] FAILED receipt: {} :: last error: {}", now(), summary, last_err);
                }
            }
        }
    });
    ReceiptTx(tx)
}

// ---------- small helpers ----------
fn sh(cmd: &str, args: &[&str], cwd: Option<&Path>) -> (bool, String) {
    let mut c = Command::new(cmd);
    c.args(args).stdin(Stdio::null());
    if let Some(d) = cwd { c.current_dir(d); }
    match c.output() {
        Ok(o) => {
            let mut s = String::from_utf8_lossy(&o.stdout).to_string();
            s.push_str(&String::from_utf8_lossy(&o.stderr));
            (o.status.success(), s)
        }
        Err(e) => (false, format!("spawn error: {}", e)),
    }
}
fn git(repo: &Path, args: &[&str]) -> (bool, String) {
    let mut full: Vec<&str> = vec!["-C"];
    let rs = repo.to_string_lossy().to_string();
    full.push(Box::leak(rs.into_boxed_str()));
    full.extend_from_slice(args);
    // Bounded retry: this host's exec layer intermittently denies process
    // spawns (EPERM) for sub-second windows; without absorption, a transient
    // spawn denial reads as a repository defect and terminally fails the job
    // (252 jobs burned 2026-11-25, mislabelled "no HEAD"). Six attempts over
    // ~1.5 s absorbs the transient; a persistent failure still fails, with
    // the real output preserved for the caller's error detail.
    let mut last = (false, String::new());
    for attempt in 0..6 {
        last = sh("git", &full, None);
        if last.0 { return last; }
        if attempt < 5 { std::thread::sleep(std::time::Duration::from_millis(300)); }
    }
    last
}
fn mem_available_mb() -> u64 {
    if let Ok(s) = std::fs::read_to_string("/proc/meminfo") {
        for line in s.lines() {
            if line.starts_with("MemAvailable:") {
                if let Some(kb) = line.split_whitespace().nth(1) {
                    if let Ok(v) = kb.parse::<u64>() { return v / 1024; }
                }
            }
        }
    }
    0
}
fn load1() -> f64 {
    if let Ok(s) = std::fs::read_to_string("/proc/loadavg") {
        if let Some(v) = s.split_whitespace().next() { if let Ok(f) = v.parse::<f64>() { return f; } }
    }
    0.0
}
fn pid_alive(pid: i64) -> bool {
    if pid <= 0 { return false; }
    Command::new("kill").arg("-0").arg(pid.to_string()).stdout(Stdio::null()).stderr(Stdio::null())
        .status().map(|s| s.success()).unwrap_or(false)
}
fn sanitize_branch(id: &str) -> String {
    id.chars().map(|c| if c.is_ascii_alphanumeric() || "._-/".contains(c) { c } else { '-' }).collect()
}
fn read_jsonl(path: &Path) -> Vec<Value> {
    let mut out = Vec::new();
    if let Ok(f) = std::fs::File::open(path) {
        for line in BufReader::new(f).lines() {
            if let Ok(l) = line {
                let l = l.trim().to_string();
                if !l.is_empty() { if let Ok(v) = serde_json::from_str::<Value>(&l) { out.push(v); } }
            }
        }
    }
    out
}
fn s(v: &Value, key: &str) -> String {
    v.get(key).and_then(|x| x.as_str()).unwrap_or("").to_string()
}

// ODI switch (2026-11-26): once canonical_map exists and is non-empty, the
// canonical pipelines (PIPE-* jobs) are the only dispatchable units. Seed and
// the transition-driven readiness recompute must never ready a legacy row.
fn canonical_active(conn: &Connection) -> bool {
    let t: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='canonical_map'",
        [], |r| r.get(0)).unwrap_or(0);
    if t == 0 { return false; }
    conn.query_row("SELECT COUNT(*) FROM canonical_map", [], |r| r.get::<_, i64>(0)).unwrap_or(0) > 0
}

// ---------- DB ----------
fn open_db() -> Connection {
    let conn = Connection::open(db_path()).expect("open queue db");
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=15000;").ok();
    conn
}
fn init_schema(conn: &Connection) {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY, position INTEGER, wave INTEGER, title TEXT, project TEXT,
            tier TEXT, acceptance TEXT, bucket TEXT, mirror_status TEXT,
            target_repo TEXT, branch TEXT, worktree TEXT,
            state TEXT NOT NULL, gate TEXT, resolve_doctrine INTEGER DEFAULT 0,
            push_status TEXT, commit_sha TEXT, worker_pid INTEGER, lease_expires INTEGER,
            attempts INTEGER DEFAULT 0, is_repair INTEGER DEFAULT 0, repair_of TEXT,
            result_json TEXT, priority REAL DEFAULT 0, updated_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS deps (job_id TEXT, depends_on TEXT, PRIMARY KEY (job_id, depends_on));
        CREATE TABLE IF NOT EXISTS transitions (
            n INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT, from_state TEXT, to_state TEXT,
            detail TEXT, ts INTEGER);
        CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state, priority, position);
        CREATE INDEX IF NOT EXISTS idx_deps_dep ON deps(depends_on);",
    ).expect("schema");
}

// Transition: update state, write transition row, emit ledger receipt, and —
// when a job lands — incrementally recompute readiness for its dependents
// (a single indexed UPDATE driven by this transition, not a rescan loop).
fn transition(conn: &Connection, receipts: &ReceiptTx, id: &str, to: &str, detail: &str) {
    let from: Option<String> = conn
        .query_row("SELECT state FROM jobs WHERE id=?1", params![id], |r| r.get(0))
        .ok();
    let from = from.unwrap_or_else(|| "?".to_string());
    if from == to { return; }
    let gate: Option<String> = if let Some(g) = to.strip_prefix("BLOCKED-") {
        Some(g.to_string())
    } else { None };
    conn.execute(
        "UPDATE jobs SET state=?1, gate=?2, updated_at=?3 WHERE id=?4",
        params![to, gate.clone(), now(), id],
    ).ok();
    conn.execute(
        "INSERT INTO transitions (job_id, from_state, to_state, detail, ts) VALUES (?1,?2,?3,?4,?5)",
        params![id, from, to, detail, now()],
    ).ok();
    log_line(&format!("{} {} -> {} ({})", id, from, to, detail));
    let branch: String = conn.query_row("SELECT COALESCE(branch,'') FROM jobs WHERE id=?1", params![id], |r| r.get(0)).unwrap_or_default();
    let commit: String = conn.query_row("SELECT COALESCE(commit_sha,'') FROM jobs WHERE id=?1", params![id], |r| r.get(0)).unwrap_or_default();
    receipts.send(format!(
        "factory-engine {} {}->{} branch={} commit={} gate={} :: {}",
        id, from, to, branch, commit, gate.clone().unwrap_or_default(), detail
    ));
    if TERMINAL_OK.contains(&to) {
        // incremental readiness: dependents whose deps are now all landed flip READY
        // ODI switch: after the canonical switch, only PIPE-* pipelines may be
        // readied; legacy rows stay historical even if a dep lands.
        let guard = if canonical_active(conn) { " AND id LIKE 'PIPE-%'" } else { "" };
        let sql = format!(
            "UPDATE jobs SET state='READY', updated_at=?1 WHERE state='QUEUED'{} AND id IN (
                SELECT d.job_id FROM deps d WHERE d.depends_on=?2
            ) AND NOT EXISTS (
                SELECT 1 FROM deps d2 JOIN jobs dep ON dep.id=d2.depends_on
                WHERE d2.job_id=jobs.id AND dep.state NOT IN ('CODE-LANDED','INTEGRATED')
            )", guard);
        conn.execute(&sql, params![now(), id]).ok();
    }
}

// ---------- repo resolution ----------
fn enclosing_repo(path: &Path, cache: &mut HashMap<PathBuf, Option<PathBuf>>) -> Option<PathBuf> {
    let mut cur: Option<PathBuf> = if path.is_dir() { Some(path.to_path_buf()) } else { path.parent().map(|p| p.to_path_buf()) };
    while let Some(d) = cur {
        if let Some(v) = cache.get(&d) { return v.clone(); }
        let dot = d.join(".git");
        if dot.exists() {
            cache.insert(d.clone(), Some(d.clone()));
            return Some(d);
        }
        cur = d.parent().map(|p| p.to_path_buf());
    }
    None
}
fn slug(x: &str) -> String {
    x.chars().filter(|c| c.is_ascii_alphanumeric()).flat_map(|c| c.to_lowercase()).collect()
}
fn workspace_repos() -> Vec<PathBuf> {
    let mut out = Vec::new();
    let roots = [PathBuf::from("/home/hatch/workspace"), PathBuf::from("/home/hatch/workspace/full-send/projects")];
    for root in roots {
        if let Ok(rd) = std::fs::read_dir(&root) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() && p.join(".git").exists() { out.push(p); }
            }
        }
    }
    out
}
fn artifact_repo() -> PathBuf {
    let p = home().join("artifact-repo");
    if !p.join(".git").exists() {
        std::fs::create_dir_all(&p).ok();
        sh("git", &["init", "-b", "main", p.to_str().unwrap()], None);
        std::fs::write(p.join("README.md"), "# factory-engine artifact repo\n\nStaging home for CODE-ALL orders with no resolvable source repo. Work lands on per-job branches and integrates to codeall/staging; production promotion is a separate, later act.\n").ok();
        git(&p, &["add", "README.md"]);
        git(&p, &["-c", "user.email=engine@factory.local", "-c", "user.name=factory-engine", "commit", "-m", "init artifact repo"]);
    }
    p
}

// Gate classification per ENGINE AMENDMENT: holds remain ONLY for actual
// expenditure, credentials, legal authorization, or connector-hard blocks.
// Decision-gated orders are ELIGIBLE (resolve per doctrine).
fn classify_gate(text: &str) -> Option<&'static str> {
    let t = text.to_lowercase();
    if t.contains("incorporat") { return Some("LEGAL"); }
    let no_purchase = t.contains("nothing is purchased") || t.contains("no purchase") || t.contains("not purchased");
    if !no_purchase {
        if (t.contains("purchase") || t.contains("buy ") || t.contains("provision"))
            && (t.contains("ovh") || t.contains("vps") || t.contains("hosting")) {
            return Some("SPEND");
        }
        if t.contains("ovh") && (t.contains("order") || t.contains("deploy") || t.contains("provision")) {
            return Some("SPEND");
        }
        if t.contains("deepseek") && (t.contains("top-up") || t.contains("top up") || t.contains("credit")) {
            return Some("SPEND");
        }
    }
    if t.contains("heartbeat_secret") || t.contains("turnstile") || t.contains("passkey")
        || (t.contains("oauth") && (t.contains("approv") || t.contains("device"))) {
        return Some("CREDENTIAL");
    }
    if t.contains("upload to drive") || t.contains("uploading to drive") || t.contains("backup to drive") {
        return Some("DRIVE");
    }
    None
}

fn cmd_seed() {
    let conn = open_db();
    init_schema(&conn);
    let art = artifact_repo();
    let rows = read_jsonl(&queue_file());
    let ir_rows = read_jsonl(&ir_file());
    let mut ir: HashMap<String, Value> = HashMap::new();
    for r in &ir_rows { let id = s(r, "id"); if !id.is_empty() { ir.insert(id, r.clone()); } }
    let repos = workspace_repos();
    let mut cache: HashMap<PathBuf, Option<PathBuf>> = HashMap::new();
    let (mut inserted, mut blocked, mut doctrine, mut dropped_deps) = (0i64, 0i64, 0i64, 0i64);
    let mut seen: HashSet<String> = HashSet::new();
    for r in &rows {
        let id = s(r, "id");
        if id.is_empty() || !seen.insert(id.clone()) { continue; }
        // resolve target repo: IR locators first (most common enclosing repo),
        // then project-slug match over workspace git repos, else artifact repo.
        let mut repo: Option<PathBuf> = None;
        if let Some(irv) = ir.get(&id) {
            let mut counts: HashMap<PathBuf, usize> = HashMap::new();
            if let Some(srcs) = irv.get("resolved_sources").and_then(|v| v.as_array()) {
                for src in srcs {
                    let loc = s(src, "locator");
                    if loc.starts_with("/home/hatch/workspace") {
                        if let Some(rp) = enclosing_repo(Path::new(&loc), &mut cache) {
                            *counts.entry(rp).or_insert(0) += 1;
                        }
                    }
                }
            }
            if let Some((rp, _)) = counts.iter().max_by_key(|(_, c)| *c) { repo = Some(rp.clone()); }
        }
        if repo.is_none() {
            let ps = slug(&s(r, "project"));
            if !ps.is_empty() {
                repo = repos.iter().find(|rp| slug(&rp.file_name().unwrap_or_default().to_string_lossy()) == ps).cloned();
            }
        }
        let repo = repo.unwrap_or(art.clone());
        let text = format!("{} {} {:?} {:?}", s(r, "title"), s(r, "acceptance"), r.get("notes"), r.get("disposition"));
        let gate = classify_gate(&text);
        let bucket = s(r, "bucket");
        let resolve_doctrine = bucket == "ready-for-zack"
            || (bucket == "held" && text.to_lowercase().contains("decision"))
            || s(r, "disposition").to_lowercase().contains("decision");
        if resolve_doctrine { doctrine += 1; }
        let state = match gate { Some(g) => { blocked += 1; format!("BLOCKED-{}", g) }, None => "QUEUED".to_string() };
        let branch = format!("codeall/{}", sanitize_branch(&id));
        let n = conn.execute(
            "INSERT OR IGNORE INTO jobs (id, position, wave, title, project, tier, acceptance, bucket, mirror_status, target_repo, branch, state, gate, resolve_doctrine, priority, updated_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
            params![
                id, r.get("position").and_then(|v| v.as_i64()).unwrap_or(0),
                r.get("wave").and_then(|v| v.as_i64()).unwrap_or(0),
                s(r, "title"), s(r, "project"), s(r, "tier"), s(r, "acceptance"),
                bucket, s(r, "mirror_status"), repo.to_string_lossy().to_string(),
                branch, state, gate, if resolve_doctrine { 1 } else { 0 },
                r.get("position").and_then(|v| v.as_f64()).unwrap_or(0.0), now()
            ],
        ).unwrap_or(0);
        inserted += n as i64;
    }
    // deps from `unblocks`: X unblocks Y  =>  Y depends on X
    let ids: HashSet<String> = {
        let mut st = conn.prepare("SELECT id FROM jobs").unwrap();
        let m = st.query_map([], |r| r.get::<_, String>(0)).unwrap();
        m.flatten().collect()
    };
    for r in &rows {
        let id = s(r, "id");
        if let Some(u) = r.get("unblocks").and_then(|v| v.as_array()) {
            for dep in u {
                if let Some(d) = dep.as_str() {
                    if ids.contains(d) {
                        conn.execute("INSERT OR IGNORE INTO deps (job_id, depends_on) VALUES (?1,?2)", params![d, id]).ok();
                    } else { dropped_deps += 1; }
                }
            }
        }
    }
    // initial readiness (the transition function applied once at seed;
    // runtime readiness is thereafter driven by transitions only)
    // ODI switch: once canonical_map is populated, seed may only ready PIPE-*
    // pipeline jobs. New source rows land QUEUED and stay non-dispatchable
    // until a mapping pass assigns them to a pipeline — replaying the import
    // can never repopulate the legacy runnable queue.
    if canonical_active(&conn) {
        conn.execute(
            "UPDATE jobs SET state='READY', updated_at=?1 WHERE state='QUEUED' AND id LIKE 'PIPE-%'",
            params![now()],
        ).ok();
    } else {
        conn.execute(
            "UPDATE jobs SET state='READY', updated_at=?1 WHERE state='QUEUED' AND NOT EXISTS (
                SELECT 1 FROM deps d JOIN jobs dep ON dep.id=d.depends_on
                WHERE d.job_id=jobs.id AND dep.state NOT IN ('CODE-LANDED','INTEGRATED'))",
            params![now()],
        ).ok();
    }
    let total: i64 = conn.query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0)).unwrap_or(0);
    let ready: i64 = conn.query_row("SELECT COUNT(*) FROM jobs WHERE state='READY'", [], |r| r.get(0)).unwrap_or(0);
    println!("seed: rows={} inserted={} total_jobs={} blocked_at_seed={} resolve_doctrine={} ready={} dropped_external_deps={}",
        rows.len(), inserted, total, blocked, doctrine, ready, dropped_deps);
}

// ---------- staging + worktrees ----------
fn branch_exists(repo: &Path, br: &str) -> bool {
    git(repo, &["rev-parse", "--verify", &format!("refs/heads/{}", br)]).0
}
fn ensure_staging(repo: &Path) -> Result<String, String> {
    if branch_exists(repo, "codeall/staging") { return Ok("exists".to_string()); }
    let (ok, head) = git(repo, &["rev-parse", "HEAD"]);
    if !ok { return Err(format!("no HEAD in {}: rev-parse HEAD failed: {}", repo.display(), head.trim())); }
    let head = head.trim().to_string();
    // dirty tree? overlay the as-found delta (modified + untracked files per
    // git status) onto a scratch worktree and preservation-commit it; the
    // staging base is that commit. Clean tree: staging straight from HEAD.
    let (_, status) = git(repo, &["status", "--porcelain=v1", "-z"]);
    let dirty = !status.trim().is_empty();
    if !dirty {
        let (ok, out) = git(repo, &["branch", "codeall/staging", &head]);
        if !ok { return Err(format!("branch staging failed: {}", out)); }
        return Ok(format!("staging from HEAD {}", &head[..8.min(head.len())]));
    }
    let scratch = home().join("preserve").join(format!("{}-{}", sanitize_branch(&repo.to_string_lossy()), now()));
    std::fs::create_dir_all(scratch.parent().unwrap()).ok();
    let (ok, out) = git(repo, &["worktree", "add", "--detach", scratch.to_str().unwrap(), &head]);
    if !ok { return Err(format!("preserve worktree failed: {}", out)); }
    let mut copied = 0usize;
    for entry in status.split('\0') {
        if entry.len() < 4 { continue; }
        let rel = &entry[3..];
        if rel.is_empty() { continue; }
        let srcp = repo.join(rel);
        let dstp = scratch.join(rel);
        if srcp.is_dir() {
            // untracked dir: copy contents except heavy/generated dirs
            let _ = Command::new("rsync").args(["-a", "--exclude", "target", "--exclude", "node_modules", "--exclude", ".git"])
                .arg(format!("{}/", srcp.display())).arg(format!("{}/", dstp.display()))
                .stdout(Stdio::null()).stderr(Stdio::null()).status();
            copied += 1;
        } else if srcp.exists() {
            if let Some(parent) = dstp.parent() { std::fs::create_dir_all(parent).ok(); }
            if std::fs::copy(&srcp, &dstp).is_ok() { copied += 1; }
        } else {
            // deleted in working tree: remove from scratch to mirror as-found
            let _ = std::fs::remove_file(&dstp);
        }
    }
    git(&scratch, &["add", "-A"]);
    let (cok, cout) = git(&scratch, &["-c", "user.email=engine@factory.local", "-c", "user.name=factory-engine",
        "commit", "--allow-empty", "-m", &format!("preserve as-found state {}", now())]);
    if !cok { return Err(format!("preservation commit failed: {}", cout)); }
    let (_, psha) = git(&scratch, &["rev-parse", "HEAD"]);
    let psha = psha.trim().to_string();
    let pbranch = format!("codeall/preserve-{}", now());
    git(repo, &["branch", &pbranch, &psha]);
    let (bok, bout) = git(repo, &["branch", "codeall/staging", &psha]);
    git(repo, &["worktree", "remove", "--force", scratch.to_str().unwrap()]);
    if !bok { return Err(format!("branch staging from preservation failed: {}", bout)); }
    Ok(format!("staging from preservation {} ({} paths overlaid) on {}", &psha[..8.min(psha.len())], copied, pbranch))
}

fn integration_worktree(repo: &Path) -> Result<PathBuf, String> {
    let key = sanitize_branch(&repo.to_string_lossy().replace('/', "_"));
    let wt = home().join("integration").join(key);
    if wt.join(".git").exists() || wt.exists() && git(&wt, &["rev-parse", "HEAD"]).0 {
        return Ok(wt);
    }
    std::fs::create_dir_all(wt.parent().unwrap()).ok();
    let (ok, out) = git(repo, &["worktree", "add", wt.to_str().unwrap(), "codeall/staging"]);
    if !ok { return Err(format!("integration worktree failed: {}", out)); }
    Ok(wt)
}

fn alloc_worktree(conn: &Connection, id: &str) -> Result<PathBuf, String> {
    let (repo_s, branch): (String, String) = conn.query_row(
        "SELECT target_repo, branch FROM jobs WHERE id=?1", params![id], |r| Ok((r.get(0)?, r.get(1)?)),
    ).map_err(|e| e.to_string())?;
    let repo = PathBuf::from(&repo_s);
    ensure_staging(&repo)?;
    let wt = home().join("worktrees").join(sanitize_branch(id));
    if wt.exists() && git(&wt, &["rev-parse", "HEAD"]).0 { return Ok(wt); }
    std::fs::create_dir_all(wt.parent().unwrap()).ok();
    let args: Vec<String> = if branch_exists(&repo, &branch) {
        vec!["worktree".into(), "add".into(), wt.to_string_lossy().into(), branch.clone()]
    } else {
        vec!["worktree".into(), "add".into(), "-b".into(), branch.clone(), wt.to_string_lossy().into(), "codeall/staging".into()]
    };
    let argrefs: Vec<&str> = args.iter().map(|x| x.as_str()).collect();
    let (ok, out) = git(&repo, &argrefs);
    if !ok { return Err(format!("worktree add failed: {}", out)); }
    conn.execute("UPDATE jobs SET worktree=?1 WHERE id=?2", params![wt.to_string_lossy().to_string(), id]).ok();
    Ok(wt)
}

// ---------- briefs ----------
fn write_brief(conn: &Connection, id: &str, wt: &Path) -> PathBuf {
    let (title, acceptance, project, repo, branch, doctrine): (String, String, String, String, String, i64) = conn.query_row(
        "SELECT title, acceptance, project, target_repo, branch, resolve_doctrine FROM jobs WHERE id=?1",
        params![id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
    ).unwrap_or_default();
    let ir_rows = read_jsonl(&ir_file());
    let mut sources = String::new();
    if let Some(irv) = ir_rows.iter().find(|v| s(v, "id") == id) {
        if let Some(srcs) = irv.get("resolved_sources").and_then(|v| v.as_array()) {
            for src in srcs {
                sources.push_str(&format!("- {} @ {} [{}] {}\n", s(src, "locator"), s(src, "revision"), s(src, "status"), s(src, "note")));
            }
        }
    }
    if sources.is_empty() { sources = "(no IR-resolved sources; work from the order text and the target repo)\n".to_string(); }
    let decision_block = if doctrine == 1 {
        "\nDECISION-GATED ORDER: resolve every engineering decision yourself from the existing specifications and doctrine in the repo/estate. Record each decision and its basis in result.json under \"decisions\". Do NOT stop to ask. Holds remain only for actual expenditure, credentials, legal authorization, or indispensable human acts — if the order truly requires one of those, report blocked with that gate.\n"
    } else { "" };
    let brief = format!(
        "# Factory order {id}\n\nProject: {project}\nTitle: {title}\n\nAcceptance: {acceptance}\n\nTarget repo: {repo}\nYour worktree: {wt} (branch {branch}, based on codeall/staging)\n\nResolved sources (use directly, no re-discovery):\n{sources}{decision_block}\nRULES (binding):\n\
        1. Write the production code (or the document/artifact) this order requires. No sketches, stubs, TODO shells. Rust for estate code; follow the repo's existing structure and conventions.\n\
        2. DO NOT compile or test anything: no cargo build/check/test, no npm build/test, no test runners. This phase is code production only.\n\
        3. Work ONLY inside your worktree. Commit ALL your changes on the current branch with message \"{id}: <summary>\".\n\
        4. If the order requires actual expenditure, credentials, a legal act, an indispensable human act, or a Drive create/upload, do not attempt it: report blocked (below) with the gate name (SPEND, CREDENTIAL, LEGAL, DRIVE, HUMAN).\n\
        5. As your FINAL act, write result.json in the worktree root and commit it:\n\
           landed: {{\"status\":\"landed\",\"files\":[\"relative/path\",...],\"summary\":\"what was built\"}}\n\
           blocked: {{\"status\":\"blocked\",\"gate\":\"SPEND|CREDENTIAL|LEGAL|DRIVE|HUMAN\",\"summary\":\"why\"}}\n\
           Decision-gated orders add \"decisions\":[{{\"question\":\"...\",\"decision\":\"...\",\"basis\":\"...\"}}].\n\
        6. Never write to any branch other than your own. Never use git reset/stash/clean/force.\n",
        id = id, project = project, title = title, acceptance = acceptance, repo = repo,
        wt = wt.display(), branch = branch, sources = sources, decision_block = decision_block
    );
    let briefs_dir = home().join("briefs");
    let _ = std::fs::create_dir_all(&briefs_dir);
    let p = briefs_dir.join(format!("{}.md", sanitize_branch(id)));
    std::fs::write(&p, brief).ok();
    p
}

// ---------- push ----------
// Returns PUSHED | PUSH-PENDING | LOCAL-ONLY. Never faked: a failure is recorded.
fn push_branch(repo: &Path, branch: &str) -> String {
    let (rok, remote) = git(repo, &["remote", "get-url", "origin"]);
    if !rok { return "LOCAL-ONLY".to_string(); }
    let remote = remote.trim().to_string();
    let (pok, _) = sh("timeout", &["90", "git", "-C", repo.to_str().unwrap(), "push", "origin", branch], None);
    if pok { return "PUSHED".to_string(); }
    // fallback: GitHub Contents-API push of the branch worktree (whole-tree;
    // only for github remotes and modest trees)
    if remote.contains("github.com") {
        if let Some(owner_repo) = remote.split("github.com").nth(1) {
            let owner_repo = owner_repo.trim_start_matches(['/', ':']).trim_end_matches(".git").trim().to_string();
            let (wok, wtlist) = git(repo, &["worktree", "list", "--porcelain"]);
            if wok {
                for line in wtlist.lines() {
                    if let Some(wp) = line.strip_prefix("worktree ") {
                        // find the worktree on our branch
                        let (bok, bout) = git(Path::new(wp), &["rev-parse", "--abbrev-ref", "HEAD"]);
                        if bok && bout.trim() == branch {
                            let (_, duout) = sh("du", &["-sm", wp], None);
                            let mb: i64 = duout.split_whitespace().next().and_then(|v| v.parse().ok()).unwrap_or(i64::MAX);
                            if mb < 200 {
                                let (aok, _) = sh("python3", &["/home/hatch/workspace/bin/github-api-push.py",
                                    &owner_repo, wp, branch, &format!("{} via factory-engine", branch)], None);
                                if aok { return "PUSHED".to_string(); }
                            }
                        }
                    }
                }
            }
        }
    }
    "PUSH-PENDING".to_string()
}

// ---------- token bucket (provider dispatch ceilings, measured) ----------
struct Bucket { cap: f64, tokens: f64, refill_per_sec: f64, last: i64 }
impl Bucket {
    fn new(rpm: f64) -> Self { Bucket { cap: rpm, tokens: rpm, refill_per_sec: rpm / 60.0, last: now() } }
    fn take(&mut self) -> bool {
        let t = now();
        let elapsed = (t - self.last).max(0) as f64;
        self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.cap);
        self.last = t;
        if self.tokens >= 1.0 { self.tokens -= 1.0; true } else { false }
    }
}
fn provider_buckets() -> HashMap<String, Bucket> {
    // REDLINE measured ceilings (RPM). opencode's default route is held to the
    // binding sustained ceiling (NIM 60 RPM operating rate).
    let mut m = HashMap::new();
    m.insert("opencode-default".to_string(), Bucket::new(60.0));
    m.insert("nim".to_string(), Bucket::new(60.0));
    m.insert("cerebras".to_string(), Bucket::new(130.0));
    m.insert("groq".to_string(), Bucket::new(68.0));
    m.insert("cohere".to_string(), Bucket::new(20.0));
    m.insert("mistral".to_string(), Bucket::new(8.0));
    m
}

// ---------- worker completion ----------
struct Done { id: String, exit_ok: bool }
fn process_done(conn: &Connection, receipts: &ReceiptTx, d: &Done) {
    let (repo_s, branch, wt_s): (String, String, Option<String>) = conn.query_row(
        "SELECT target_repo, branch, worktree FROM jobs WHERE id=?1", params![d.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap_or_default();
    let repo = PathBuf::from(&repo_s);
    let wt = wt_s.map(PathBuf::from).unwrap_or_else(|| home().join("worktrees").join(sanitize_branch(&d.id)));
    let result_path = wt.join("result.json");
    let parsed: Option<Value> = std::fs::read_to_string(&result_path).ok()
        .and_then(|t| serde_json::from_str(&t).ok());
    let (bok, tip) = git(&repo, &["rev-parse", "--verify", &format!("refs/heads/{}", branch)]);
    let tip = tip.trim().to_string();
    // completion evidence: result.json exists, parses, and is committed on the branch
    let committed = bok && git(&repo, &["cat-file", "-e", &format!("{}:result.json", branch)]).0;
    match parsed {
        Some(v) if committed => {
            let status = s(&v, "status");
            conn.execute("UPDATE jobs SET result_json=?1, commit_sha=?2 WHERE id=?3",
                params![v.to_string(), tip, d.id]).ok();
            if status == "blocked" {
                let g = s(&v, "gate");
                let g = if ["SPEND", "CREDENTIAL", "LEGAL", "DRIVE", "HUMAN"].contains(&g.as_str()) { g } else { "WORKER".to_string() };
                transition(conn, receipts, &d.id, &format!("BLOCKED-{}", g), &format!("worker-reported gate: {}", s(&v, "summary")));
            } else {
                transition(conn, receipts, &d.id, "CODE-LANDED",
                    &format!("result.json committed at {}; worker exit_ok={}", &tip[..8.min(tip.len())], d.exit_ok));
                let ps = push_branch(&repo, &branch);
                conn.execute("UPDATE jobs SET push_status=?1 WHERE id=?2", params![ps, d.id]).ok();
                log_line(&format!("{} push: {}", d.id, ps));
            }
        }
        _ => {
            transition(conn, receipts, &d.id, "FAILED",
                &format!("no valid committed result.json (exit_ok={}, result_exists={}, committed={}); log logs/workers/{}.log",
                    d.exit_ok, result_path.exists(), committed, sanitize_branch(&d.id)));
        }
    }
    conn.execute("UPDATE jobs SET worker_pid=NULL WHERE id=?1", params![d.id]).ok();
}

// ---------- integration (deterministic per-repo FIFO, no compiling) ----------
fn integrate_one(conn: &Connection, receipts: &ReceiptTx) -> bool {
    let row: Option<(String, String, String)> = conn.query_row(
        "SELECT id, target_repo, branch FROM jobs WHERE state='CODE-LANDED' ORDER BY updated_at ASC LIMIT 1",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).ok();
    let (id, repo_s, branch) = match row { Some(x) => x, None => return false };
    let repo = PathBuf::from(&repo_s);
    let wt = match integration_worktree(&repo) { Ok(w) => w, Err(e) => { log_line(&format!("integrate {}: {}", id, e)); return false; } };
    git(&wt, &["checkout", "codeall/staging"]);
    let (mut mok, mout) = git(&wt, &["-c", "user.email=engine@factory.local", "-c", "user.name=factory-engine",
        "merge", "--no-ff", "-m", &format!("integrate {} (factory-engine, unverified)", id), &branch]);
    if !mok {
        // result.json is a per-job control artifact committed at the root of
        // every job branch; two jobs from one repo therefore ALWAYS conflict
        // on it at integration (benchmark: 31/44 landed jobs CONFLICT at
        // 21-way concurrency). Its authoritative copy already lives in the
        // jobs table (process_done stores result_json), so a conflict whose
        // ONLY path is result.json resolves mechanically: take the incoming
        // branch's copy and complete the merge. Any other conflicted path
        // keeps the existing CONFLICT behaviour untouched.
        let (_, uout) = git(&wt, &["diff", "--name-only", "--diff-filter=U"]);
        let unmerged: Vec<&str> = uout.lines().map(|l| l.trim()).filter(|l| !l.is_empty()).collect();
        if unmerged.len() == 1 && unmerged[0] == "result.json" {
            let (c1, _) = git(&wt, &["checkout", "--theirs", "result.json"]);
            let (c2, _) = git(&wt, &["add", "result.json"]);
            let (c3, _) = git(&wt, &["-c", "user.email=engine@factory.local", "-c", "user.name=factory-engine",
                "commit", "-m", &format!("integrate {} (factory-engine, unverified)", id)]);
            if c1 && c2 && c3 {
                mok = true;
                log_line(&format!("integrate {}: result.json-only conflict resolved mechanically", id));
            }
        }
    }
    if mok {
        transition(conn, receipts, &id, "INTEGRATED", "merged into codeall/staging");
        // free the job worktree (branch persists)
        if let Ok(Some(wts)) = conn.query_row("SELECT worktree FROM jobs WHERE id=?1", params![id], |r| r.get::<_, Option<String>>(0)) {
            git(&repo, &["worktree", "remove", wts.as_str()]);
        }
        // a landed repair unblocks its conflicted job: requeue it for integration
        let repaired: Vec<String> = {
            let mut st = conn.prepare("SELECT id FROM jobs WHERE state='CONFLICT' AND id IN (SELECT repair_of FROM jobs WHERE id=?1)").unwrap();
            let m = st.query_map(params![id], |r| r.get::<_, String>(0)).unwrap();
            m.flatten().collect()
        };
        for cid in repaired {
            conn.execute("UPDATE jobs SET state='CODE-LANDED', updated_at=?1 WHERE id=?2", params![now(), cid]).ok();
            log_line(&format!("{} requeued for integration after repair {}", cid, id));
        }
        true
    } else {
        git(&wt, &["merge", "--abort"]);
        transition(conn, receipts, &id, "CONFLICT", &format!("merge conflict into codeall/staging: {}", mout.lines().take(3).collect::<Vec<_>>().join(" | ")));
        // repair job ONLY if the conflict blocks successor jobs in this repo
        let blocked: i64 = conn.query_row(
            "SELECT COUNT(*) FROM deps d JOIN jobs j ON j.id=d.job_id WHERE d.depends_on=?1 AND j.state IN ('QUEUED','READY')",
            params![id], |r| r.get(0)).unwrap_or(0);
        if blocked > 0 {
            let rid = format!("{}-REPAIR", id);
            let exists: i64 = conn.query_row("SELECT COUNT(*) FROM jobs WHERE id=?1", params![rid], |r| r.get(0)).unwrap_or(0);
            if exists == 0 {
                conn.execute(
                    "INSERT INTO jobs (id, position, title, project, target_repo, branch, state, is_repair, repair_of, priority, updated_at)
                     VALUES (?1, 0, ?2, ?3, ?4, ?5, 'READY', 1, ?6, -1, ?7)",
                    params![rid, format!("Resolve merge conflict integrating {} into codeall/staging", id),
                        conn.query_row("SELECT project FROM jobs WHERE id=?1", params![id], |r| r.get::<_, String>(0)).unwrap_or_default(),
                        repo_s, format!("codeall/{}", sanitize_branch(&rid)), id, now()],
                ).ok();
                conn.execute("UPDATE jobs SET branch=?1 WHERE id=?2", params![format!("codeall/{}", sanitize_branch(&rid)), rid]).ok();
                log_line(&format!("enqueued repair {} (blocks {} successors)", rid, blocked));
            }
        }
        let _ = mout;
        true
    }
}

// ---------- recovery (crash/idempotence) ----------
fn recover(conn: &Connection, receipts: &ReceiptTx) {
    let running: Vec<(String, Option<i64>, String, String)> = {
        let mut st = conn.prepare("SELECT id, worker_pid, target_repo, branch FROM jobs WHERE state='RUNNING'").unwrap();
        let m = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?))).unwrap();
        m.flatten().collect()
    };
    for (id, pid, repo_s, branch) in running {
        if pid.map(pid_alive).unwrap_or(false) { continue; }
        let repo = PathBuf::from(&repo_s);
        // idempotence: a branch already carrying a committed result.json is never re-executed
        if git(&repo, &["cat-file", "-e", &format!("{}:result.json", branch)]).0 {
            let (_, tip) = git(&repo, &["rev-parse", &branch]);
            conn.execute("UPDATE jobs SET commit_sha=?1 WHERE id=?2", params![tip.trim(), id]).ok();
            transition(conn, receipts, &id, "CODE-LANDED", "recovered: result.json already committed on branch");
            let ps = push_branch(&repo, &branch);
            conn.execute("UPDATE jobs SET push_status=?1 WHERE id=?2", params![ps, id]).ok();
        } else {
            conn.execute("UPDATE jobs SET attempts=attempts+1, worker_pid=NULL WHERE id=?1", params![id]).ok();
            transition(conn, receipts, &id, "READY", "recovered: worker pid dead, no result.json; worktree kept");
        }
    }
}

// ---------- daemon ----------
fn cmd_run() {
    let pidfile = home().join("engine.pid");
    if let Ok(p) = std::fs::read_to_string(&pidfile) {
        if let Ok(pid) = p.trim().parse::<i64>() {
            if pid_alive(pid) { println!("engine already running pid {}", pid); return; }
        }
    }
    std::fs::write(&pidfile, format!("{}", std::process::id())).ok();
    ensure_relay();
    let conn = open_db();
    init_schema(&conn);
    let receipts = spawn_receipt_thread();
    recover(&conn, &receipts);
    // worker provider route: opencode -> local relay -> ai-router (measured;
    // see relay notes). Key is read once from the keyman file into memory and
    // passed to workers via env interpolation — never written to any config.
    let router_key = std::fs::read_to_string("/home/hatch/workspace/keys/ROUTER_KEY")
        .map(|k| k.trim().to_string()).unwrap_or_default();
    let worker_model = std::env::var("FACTORY_WORKER_MODEL").unwrap_or_else(|_| "router/auto".to_string());
    let mut last_start = std::time::Instant::now() - std::time::Duration::from_secs(10);
    // Per-job worktree-allocation backoff (infra failures only): job id ->
    // instant until which the claim scan skips it. Replaces the old single
    // global backoff, under which one storm-hit job at position 1 starved
    // every later READY job (the 2026-11-26/27 head-of-line stall).
    let mut alloc_backoff: HashMap<String, std::time::Instant> = HashMap::new();
    let mut buckets = provider_buckets();
    let (tx, rx) = channel::<Done>();
    let mut running: HashMap<String, ()> = HashMap::new();
    // adopt still-live workers from a previous daemon incarnation
    {
        let mut st = conn.prepare("SELECT id FROM jobs WHERE state='RUNNING'").unwrap();
        let m = st.query_map([], |r| r.get::<_, String>(0)).unwrap();
        for id in m.flatten() { running.insert(id, ()); }
    }
    log_line(&format!("engine start: {} running adopted, max_slots_hard={}", running.len(), max_slots_hard()));
    let mut idle_since = now();
    loop {
        // reap finished workers
        while let Ok(d) = rx.try_recv() {
            running.remove(&d.id);
            process_done(&conn, &receipts, &d);
            idle_since = now();
        }
        // expire leases of workers whose pid died without reporting
        let expired: Vec<(String, Option<i64>)> = {
            let mut st = conn.prepare("SELECT id, worker_pid FROM jobs WHERE state='RUNNING' AND lease_expires < ?1").unwrap();
            let m = st.query_map(params![now()], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?))).unwrap();
            m.flatten().collect()
        };
        for (id, pid) in expired {
            if !pid.map(pid_alive).unwrap_or(false) && running.contains_key(&id) {
                // our thread is gone too; treat as failed completion
                running.remove(&id);
                process_done(&conn, &receipts, &Done { id, exit_ok: false });
                idle_since = now();
            }
        }
        // integration: one merge per loop pass (fast, deterministic FIFO)
        if integrate_one(&conn, &receipts) { idle_since = now(); }
        // dispatch
        let mut alloc_tries = 0usize; // allocation attempts this pass (bounded scan)
        loop {
            if running.len() >= max_slots_hard() { break; }
            if mem_available_mb() < 800 { break; }
            if load1() > 8.0 { break; }
            // pacing: the original 2s stagger guarded opencode's shared
            // session DB under simultaneous cold starts. Per-worker
            // XDG_DATA_HOME isolation (spawn env below) removed the shared
            // file entirely, and the 2026-11-25 benchmark measured the 2s
            // stagger as the system throughput ceiling (~1,271 int/hr at
            // 1/5/50 slots alike). 250ms remains only to spread spawn cost;
            // the token bucket is the provider-side governor.
            if last_start.elapsed() < std::time::Duration::from_millis(250) { break; }
            if !buckets.get_mut("opencode-default").map(|b| b.take()).unwrap_or(false) { break; }
            // Claim: scan a bounded window of READY candidates, never just
            // position 1. Defense in depth after the ODI canonical switch:
            // when canonical_map is active, the claim query itself carries
            // the PIPE-* filter (same conditional-query pattern as the
            // readiness recompute in transition()), so legacy protection no
            // longer rests only on legacy rows' SUPERSEDED state and the
            // guarded re-ready paths — a legacy row hand-set to READY is
            // not claimable while canonical mode is active. Pre-switch
            // (no/empty canonical_map) the query is unchanged.
            let claim_sql = if canonical_active(&conn) {
                "SELECT id, target_repo FROM jobs WHERE state='READY' AND id LIKE 'PIPE-%' ORDER BY is_repair DESC, position ASC, id ASC LIMIT 64"
            } else {
                "SELECT id, target_repo FROM jobs WHERE state='READY' ORDER BY is_repair DESC, position ASC, id ASC LIMIT 64"
            };
            let candidates: Vec<(String, String)> = {
                let mut st = match conn.prepare(claim_sql) { Ok(s) => s, Err(_) => break };
                let m = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)));
                match m { Ok(rows) => rows.flatten().collect(), Err(_) => break }
            };
            // Skip jobs inside their own per-job infra cooldown; the scan
            // continues to the next READY candidate in the same pass.
            let tnow = std::time::Instant::now();
            let next = candidates.into_iter().find(|(cid, _)| {
                alloc_backoff.get(cid).map(|until| *until <= tnow).unwrap_or(true)
            });
            let (id, _repo) = match next { Some(x) => x, None => break };
            if alloc_tries >= MAX_ALLOC_TRIES_PER_PASS { break; }
            alloc_tries += 1;
            let wt = match alloc_worktree(&conn, &id) {
                Ok(w) => w,
                Err(e) => {
                    // Host spawn storm (EPERM / bad interpreter): git child
                    // processes are denied at exec time. That is an
                    // infrastructure outage, not a defect in the job or its
                    // repo — 795 jobs were terminally FAILED on 2026-11-26 by
                    // misreading it as "no HEAD". Leave the job READY, record
                    // the infra event, and cool THIS job down for 60s — then
                    // keep scanning: later READY jobs in the same pass still
                    // dispatch. (The old code also set one global 60s backoff
                    // and broke the loop, so a single storm-hit job at
                    // position 1 starved positions 2..N indefinitely.)
                    if e.contains("Permission denied") || e.contains("bad interpreter") || e.contains("spawn error") {
                        conn.execute(
                            "INSERT INTO transitions (job_id, from_state, to_state, detail, ts) VALUES (?1,'READY','READY',?2,?3)",
                            params![id, format!("infra: worktree allocation spawn failure (host EPERM storm), job left READY: {}", e), now()],
                        ).ok();
                        receipts.send(format!("factory-engine {} READY->READY (infra backoff) :: worktree allocation spawn failure: {}", id, e));
                        log_line(&format!("{} worktree allocation spawn failure (infra); job cooling down 60s, scan continues", id));
                        alloc_backoff.insert(id.clone(), std::time::Instant::now() + std::time::Duration::from_secs(60));
                        continue;
                    }
                    transition(&conn, &receipts, &id, "FAILED", &format!("worktree allocation: {}", e)); continue;
                }
            };
            let brief = write_brief(&conn, &id, &wt);
            std::fs::create_dir_all(home().join("worker-data").join(sanitize_branch(&id))).ok();
            transition(&conn, &receipts, &id, "RUNNING", &format!("worktree {}", wt.display()));
            let logp = home().join("logs/workers").join(format!("{}.log", sanitize_branch(&id)));
            std::fs::create_dir_all(logp.parent().unwrap()).ok();
            let prompt = format!("Read the brief at {} and execute it exactly. Work only inside {}. Your final act is the committed result.json described in the brief.", brief.display(), wt.display());
            let timeout = worker_timeout_secs();
            let spawn = Command::new("timeout")
                .args(["--signal=KILL", &timeout.to_string(), &opencode_bin(), "run", "--auto", "--model", &worker_model, &prompt])
                .current_dir(&wt)
                .stdin(Stdio::null())
                .stdout(Stdio::from(std::fs::File::create(&logp).unwrap()))
                .stderr(Stdio::from(std::fs::File::create(&logp).unwrap()))
                .env("PATH", "/home/hatch/workspace/.npm-global/bin:/home/hatch/.cargo/bin:/usr/local/bin:/usr/bin:/bin")
                .env("OPENCODE_CONFIG", home().join("opencode-router.json"))
                .env("FACTORY_ROUTER_KEY", &router_key)
                // per-worker opencode data home: the shared session DB is a
                // contention point under concurrency ("database is locked",
                // "Failed to execute statement" — B5, BKX-122, C11). Isolated
                // XDG_DATA_HOME per job removes the shared file entirely.
                .env("XDG_DATA_HOME", home().join("worker-data").join(sanitize_branch(&id)))
                .spawn();
            last_start = std::time::Instant::now();
            match spawn {
                Ok(mut child) => {
                    let pid = child.id() as i64;
                    conn.execute("UPDATE jobs SET worker_pid=?1, lease_expires=?2, attempts=attempts+1 WHERE id=?3",
                        params![pid, now() + timeout as i64 + 300, id]).ok();
                    running.insert(id.clone(), ());
                    let txc = tx.clone();
                    let idc = id.clone();
                    std::thread::spawn(move || {
                        let ok = child.wait().map(|s| s.success()).unwrap_or(false);
                        let _ = txc.send(Done { id: idc, exit_ok: ok });
                    });
                    idle_since = now();
                }
                Err(e) => {
                    transition(&conn, &receipts, &id, "FAILED", &format!("worker spawn: {}", e));
                }
            }
        }
        // status heartbeat
        let counts = state_counts(&conn);
        let status = json!({"ts": now(), "pid": std::process::id(), "running": running.len(), "counts": counts});
        std::fs::write(home().join("status.json"), status.to_string()).ok();
        // exit condition: nothing runnable, nothing in flight, and every QUEUED
        // job is chained to a terminal dep (fixpoint check, idle-time only)
        let active: i64 = conn.query_row(
            "SELECT COUNT(*) FROM jobs WHERE state IN ('READY','RUNNING','CODE-LANDED')", [], |r| r.get(0)).unwrap_or(0);
        if active == 0 && now() - idle_since > 60 {
            if queued_all_terminal_blocked(&conn) {
                log_line("no executable work remains; engine exiting");
                break;
            }
            idle_since = now(); // chains may still resolve; re-check in 60s
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    std::fs::remove_file(&pidfile).ok();
}

fn queued_all_terminal_blocked(conn: &Connection) -> bool {
    // fixpoint: a QUEUED job can still run only if some dep can still land.
    // Iterate the small in-memory dep graph — idle-time exit check only.
    let jobs: Vec<(String, String)> = {
        let mut st = conn.prepare("SELECT id, state FROM jobs").unwrap();
        let m = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).unwrap();
        m.flatten().collect()
    };
    let state: HashMap<String, String> = jobs.into_iter().collect();
    let deps: Vec<(String, String)> = {
        let mut st = conn.prepare("SELECT job_id, depends_on FROM deps").unwrap();
        let m = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).unwrap();
        m.flatten().collect()
    };
    let mut depmap: HashMap<String, Vec<String>> = HashMap::new();
    for (j, d) in deps { depmap.entry(j).or_default().push(d); }
    // can_land(id): landed, or QUEUED with all deps can_land (memoized DFS)
    fn can_land(id: &str, state: &HashMap<String, String>, depmap: &HashMap<String, Vec<String>>,
                memo: &mut HashMap<String, bool>, stack: &mut HashSet<String>) -> bool {
        if let Some(v) = memo.get(id) { return *v; }
        let st = match state.get(id) { Some(s) => s.clone(), None => return true };
        if TERMINAL_OK.contains(&st.as_str()) { memo.insert(id.to_string(), true); return true; }
        if st != "QUEUED" && st != "READY" { memo.insert(id.to_string(), false); return false; }
        if !stack.insert(id.to_string()) { return false; } // cycle: cannot land
        let mut ok = true;
        if let Some(ds) = depmap.get(id) {
            for d in ds { if !can_land(d, state, depmap, memo, stack) { ok = false; break; } }
        }
        stack.remove(id);
        memo.insert(id.to_string(), ok);
        ok
    }
    let mut memo = HashMap::new();
    let mut stack = HashSet::new();
    for (id, st) in &state {
        if st == "QUEUED" && can_land(id, &state, &depmap, &mut memo, &mut stack) { return false; }
    }
    true
}

fn state_counts(conn: &Connection) -> Value {
    let mut m = serde_json::Map::new();
    let mut st = conn.prepare("SELECT state, COUNT(*) FROM jobs GROUP BY state ORDER BY state").unwrap();
    let rows = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))).unwrap();
    for r in rows.flatten() { m.insert(r.0, json!(r.1)); }
    Value::Object(m)
}

fn cmd_status() {
    let conn = open_db();
    let counts = state_counts(&conn);
    let total: i64 = conn.query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0)).unwrap_or(0);
    let pidfile = home().join("engine.pid");
    let daemon = std::fs::read_to_string(&pidfile).ok()
        .and_then(|p| p.trim().parse::<i64>().ok())
        .map(|pid| if pid_alive(pid) { format!("running pid {}", pid) } else { format!("not running (stale pidfile {})", pid) })
        .unwrap_or_else(|| "not running".to_string());
    println!("factory-engine: {} | total jobs {}", daemon, total);
    println!("{}", serde_json::to_string_pretty(&counts).unwrap());
    if let Ok(s) = std::fs::read_to_string(home().join("status.json")) { println!("last heartbeat: {}", s); }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(|s| s.as_str()) {
        Some("seed") => cmd_seed(),
        Some("run") => cmd_run(),
        Some("status") => cmd_status(),
        Some("relay") => relay_serve(),
        _ => {
            eprintln!("usage: factory-engine <seed|run|status|relay>");
            std::process::exit(2);
        }
    }
}

// ---------- local relay (transport shim, in-engine) ----------
// Why: opencode's Bun fetch stalls indefinitely through this VM's egress
// proxy toward Cloudflare Workers (same class as the git/GnuTLS stall),
// while OpenSSL clients stream fine; the ai-router worker also 403s
// non-curl user agents. The relay accepts opencode's requests on
// 127.0.0.1:8799 (no proxy, no TLS) and forwards them upstream via the
// OS curl binary, streaming the response back chunk-by-chunk. Pure
// transport: no scheduling, no inference, no state.
fn relay_handle(mut s: std::net::TcpStream) {
    use std::io::{Read, Write};
    s.set_read_timeout(Some(std::time::Duration::from_secs(900))).ok();
    // read request head until \r\n\r\n (cap 128 KiB)
    let mut head = Vec::new();
    let mut b = [0u8; 1];
    while head.len() < 128 * 1024 {
        match s.read(&mut b) { Ok(0) => return, Ok(_) => {
            head.push(b[0]);
            if head.ends_with(b"\r\n\r\n") { break; }
        } Err(_) => return }
    }
    let head_s = String::from_utf8_lossy(&head).to_string();
    let mut lines = head_s.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut content_length = 0usize;
    let mut auth: Option<String> = None;
    let mut ctype: Option<String> = None;
    for line in lines {
        let l = line.to_lowercase();
        if l.starts_with("content-length:") {
            content_length = l[15..].trim().parse().unwrap_or(0);
        } else if l.starts_with("authorization:") {
            auth = Some(line[14..].trim().to_string());
        } else if l.starts_with("content-type:") {
            ctype = Some(line[13..].trim().to_string());
        }
    }
    if path == "/health" {
        let body = b"{\"ok\":true}";
        let _ = s.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes());
        let _ = s.write_all(body);
        return;
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 && s.read_exact(&mut body).is_err() { return; }
    // forward via OS curl (OpenSSL transport — the proven path through the proxy)
    let hdrfile = std::env::temp_dir().join(format!("relay-hdr-{}", std::process::id()));
    let hdrpath = format!("{}-{:?}", hdrfile.display(), std::thread::current().id());
    let url = format!("https://ai-router.cutecity.workers.dev{}", path);
    let mut cmd = Command::new("curl");
    cmd.args(["-s", "-N", "--no-buffer", "-m", "900", "-A", "curl/8.5.0",
              "-D", &hdrpath, "-X", &method, "--data-binary", "@-", &url])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
    if let Some(a) = &auth { cmd.args(["-H", &format!("Authorization: {}", a)]); }
    if let Some(c) = &ctype { cmd.args(["-H", &format!("Content-Type: {}", c)]); }
    let mut child = match cmd.spawn() { Ok(c) => c, Err(_) => {
        let _ = s.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n");
        return;
    } };
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(&body);
    }
    // wait for upstream headers to land in the dump file, then relay status
    let mut status = 200u32;
    let mut resp_ctype = "text/event-stream".to_string();
    for _ in 0..100 {
        if let Ok(h) = std::fs::read_to_string(&hdrpath) {
            if h.contains("\r\n\r\n") || h.contains("\n\n") {
                if let Some(first) = h.lines().next() {
                    status = first.split_whitespace().nth(1).and_then(|v| v.parse().ok()).unwrap_or(200);
                }
                for line in h.lines() {
                    let l = line.to_lowercase();
                    if l.starts_with("content-type:") { resp_ctype = line[13..].trim().to_string(); }
                }
                break;
            }
        }
        if child.try_wait().map(|o| o.is_some()).unwrap_or(false) { break; }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let _ = std::fs::remove_file(&hdrpath);
    let head_out = format!("HTTP/1.1 {}\r\nContent-Type: {}\r\nTransfer-Encoding: chunked\r\n\r\n", status, resp_ctype);
    if s.write_all(head_out.as_bytes()).is_err() { let _ = child.kill(); return; }
    if let Some(mut out) = child.stdout.take() {
        let mut buf = [0u8; 4096];
        loop {
            match out.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let frame = format!("{:x}\r\n", n);
                    if s.write_all(frame.as_bytes()).is_err() ||
                       s.write_all(&buf[..n]).is_err() ||
                       s.write_all(b"\r\n").is_err() ||
                       s.flush().is_err() { let _ = child.kill(); break; }
                }
                Err(_) => break,
            }
        }
    }
    let _ = s.write_all(b"0\r\n\r\n");
    let _ = child.wait();
}
fn relay_serve() {
    let listener = match std::net::TcpListener::bind("127.0.0.1:8799") {
        Ok(l) => l,
        Err(e) => { log_line(&format!("relay bind failed: {}", e)); return; }
    };
    log_line("relay listening on 127.0.0.1:8799 -> ai-router via curl");
    for stream in listener.incoming() {
        if let Ok(s) = stream {
            std::thread::spawn(move || relay_handle(s));
        }
    }
}
fn ensure_relay() {
    if std::net::TcpStream::connect("127.0.0.1:8799").is_ok() { return; }
    std::thread::spawn(relay_serve);
    std::thread::sleep(std::time::Duration::from_millis(300));
}

// rebuild probe 2026-11-27 (spawn-denial diagnosis)
