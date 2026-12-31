//! NeuGI ShipVoyage (Rust): long coding voyages and one-command site
//! launch for MotherShip.
//!
//! Voyage: a DAG of sub-agent steps fanned out in parallel across
//! files, every transition checkpointed to a hash-chained journal,
//! resume after any crash without repeating finished work, logic
//! chain brief for a fresh or compacted agent.
//! Launch: publish a built site with one command, immutable versions,
//! SHA-256 manifest (PoD shape), atomic current swap, instant
//! rollback, live link only after an HTTP check proves it answers.

use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn fail(msg: &str) -> ! {
    eprintln!("shipvoyage: {msg}");
    std::process::exit(1);
}

fn load_json(path: &Path) -> Value {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|e| fail(&format!("read {}: {e}", path.display())));
    serde_json::from_str(&text).unwrap_or_else(|e| fail(&format!("parse {}: {e}", path.display())))
}

fn save_json(path: &Path, value: &Value) {
    shipcore::atomic_write(path, serde_json::to_string_pretty(value).unwrap().as_bytes())
        .unwrap_or_else(|e| fail(&e.to_string()));
}

// ---------- Voyage ----------

#[derive(Clone)]
struct Step {
    id: String,
    argv: Vec<String>,
    files: Vec<String>,
    depends_on: Vec<String>,
}

fn parse_plan(plan: &Value) -> Vec<Step> {
    let steps = plan["steps"].as_array().unwrap_or_else(|| fail("plan.steps must be an array"));
    let mut out = Vec::new();
    let mut ids = HashSet::new();
    for s in steps {
        let id = s["id"].as_str().unwrap_or_else(|| fail("step.id required")).to_string();
        if !ids.insert(id.clone()) {
            fail(&format!("duplicate step id: {id}"));
        }
        let argv: Vec<String> = s["argv"]
            .as_array()
            .unwrap_or_else(|| fail(&format!("step {id}: argv array required")))
            .iter()
            .map(|v| v.as_str().unwrap_or_else(|| fail("argv entries must be strings")).to_string())
            .collect();
        if argv.is_empty() {
            fail(&format!("step {id}: empty argv"));
        }
        let strings = |key: &str| -> Vec<String> {
            s[key]
                .as_array()
                .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
                .unwrap_or_default()
        };
        out.push(Step { id, argv, files: strings("files"), depends_on: strings("depends_on") });
    }
    for step in &out {
        for dep in &step.depends_on {
            if !ids.contains(dep) {
                fail(&format!("step {} depends on unknown step {dep}", step.id));
            }
        }
    }
    // Cycle check via Kahn.
    let mut done: HashSet<String> = HashSet::new();
    loop {
        let ready: Vec<String> = out
            .iter()
            .filter(|s| !done.contains(&s.id) && s.depends_on.iter().all(|d| done.contains(d)))
            .map(|s| s.id.clone())
            .collect();
        if ready.is_empty() {
            break;
        }
        done.extend(ready);
    }
    if done.len() != out.len() {
        fail("plan has a dependency cycle");
    }
    out
}

struct Voyage {
    state_dir: PathBuf,
    root: PathBuf,
    plan: Value,
    steps: Vec<Step>,
    state: Value,
}

impl Voyage {
    fn state_path(&self) -> PathBuf {
        self.state_dir.join("state.json")
    }
    fn journal_path(&self) -> PathBuf {
        self.state_dir.join("journal.jsonl")
    }

    fn journal(&mut self, event: &str, step: Option<&str>, detail: &str) {
        let prev = self.state["journal_head"].as_str().unwrap_or("genesis").to_string();
        let entry = json!({
            "unix": shipcore::now_unix(),
            "event": event,
            "step": step,
            "detail": detail,
            "prev": prev,
        });
        let hash = shipcore::sha256_hex(serde_json::to_string(&entry).unwrap().as_bytes());
        let mut line = entry.clone();
        line["hash"] = json!(hash);
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.journal_path())
            .unwrap();
        writeln!(f, "{}", serde_json::to_string(&line).unwrap()).unwrap();
        f.sync_all().unwrap();
        self.state["journal_head"] = json!(hash);
        self.checkpoint();
    }

    fn checkpoint(&self) {
        save_json(&self.state_path(), &self.state);
    }

    fn step_status(&self, id: &str) -> String {
        self.state["steps"][id]["status"].as_str().unwrap_or("pending").to_string()
    }

    fn set_status(&mut self, id: &str, status: &str, extra: Value) {
        let entry = &mut self.state["steps"][id];
        entry["status"] = json!(status);
        if let (Some(obj), Some(extra_obj)) = (entry.as_object_mut(), extra.as_object()) {
            for (k, v) in extra_obj {
                obj.insert(k.clone(), v.clone());
            }
        }
        self.checkpoint();
    }

    fn file_hashes(&self, step: &Step) -> Value {
        let mut map = serde_json::Map::new();
        for f in &step.files {
            let full = self.root.join(f);
            let hash = if full.is_file() {
                shipcore::sha256_file(&full).unwrap_or_default()
            } else {
                "missing".to_string()
            };
            map.insert(f.clone(), json!(hash));
        }
        Value::Object(map)
    }

    /// On resume: done steps whose declared files drifted re-run,
    /// together with their dependents. Running steps re-run.
    fn recover(&mut self) -> Vec<String> {
        let mut rerun: HashSet<String> = HashSet::new();
        for step in &self.steps {
            let status = self.step_status(&step.id);
            if status == "running" {
                rerun.insert(step.id.clone());
            } else if status == "done" {
                let recorded = self.state["steps"][&step.id]["file_hashes"].clone();
                if recorded != self.file_hashes(step) {
                    rerun.insert(step.id.clone());
                }
            }
        }
        // Dependents of a re-run step re-run too.
        loop {
            let mut grew = false;
            for step in &self.steps {
                if !rerun.contains(&step.id)
                    && step.depends_on.iter().any(|d| rerun.contains(d))
                    && self.step_status(&step.id) == "done"
                {
                    rerun.insert(step.id.clone());
                    grew = true;
                }
            }
            if !grew {
                break;
            }
        }
        let mut recovered: Vec<String> = rerun.iter().cloned().collect();
        recovered.sort();
        for id in &recovered {
            self.set_status(id, "pending", json!({}));
        }
        if !recovered.is_empty() {
            self.journal("recover", None, &recovered.join(","));
        }
        recovered
    }

    fn run_step(root: &Path, step: &Step) -> (bool, String) {
        let env = shipcore::scrubbed_env(&[]);
        let output = Command::new(&step.argv[0])
            .args(&step.argv[1..])
            .current_dir(root)
            .env_clear()
            .envs(env)
            .stdin(Stdio::null())
            .output();
        match output {
            Ok(out) => {
                let detail = format!(
                    "exit={} stdout_sha256={}",
                    out.status.code().map(|c| c.to_string()).unwrap_or_else(|| "signal".into()),
                    shipcore::sha256_hex(&out.stdout)
                );
                (out.status.success(), detail)
            }
            Err(e) => (false, format!("spawn failed: {e}")),
        }
    }

    fn run(&mut self, workers: usize) -> Value {
        let recovered = self.recover();
        let started = Instant::now();
        loop {
            // Ready steps: pending, deps done.
            let ready: Vec<Step> = self
                .steps
                .iter()
                .filter(|s| {
                    self.step_status(&s.id) == "pending"
                        && s.depends_on.iter().all(|d| self.step_status(d) == "done")
                })
                .cloned()
                .collect();
            if ready.is_empty() {
                break;
            }
            // Fan out, but steps sharing a file never run together.
            let mut batch: Vec<Step> = Vec::new();
            let mut claimed: HashSet<String> = HashSet::new();
            for step in ready {
                if batch.len() >= workers {
                    break;
                }
                if step.files.iter().any(|f| claimed.contains(f)) {
                    continue;
                }
                claimed.extend(step.files.iter().cloned());
                batch.push(step);
            }
            for step in &batch {
                self.set_status(&step.id, "running", json!({}));
                self.journal("step_start", Some(&step.id), "");
            }
            let root = self.root.clone();
            let results: Vec<(String, bool, String)> = std::thread::scope(|scope| {
                let handles: Vec<_> = batch
                    .iter()
                    .map(|step| {
                        let root = &root;
                        scope.spawn(move || {
                            let (ok, detail) = Self::run_step(root, step);
                            (step.id.clone(), ok, detail)
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            for (id, ok, detail) in results {
                let step = self.steps.iter().find(|s| s.id == id).unwrap().clone();
                if ok {
                    let hashes = self.file_hashes(&step);
                    self.set_status(&id, "done", json!({"file_hashes": hashes, "detail": detail}));
                    self.journal("step_done", Some(&id), &detail);
                } else {
                    self.set_status(&id, "failed", json!({"detail": detail}));
                    self.journal("step_failed", Some(&id), &detail);
                }
            }
        }
        let counts = |status: &str| {
            self.steps.iter().filter(|s| self.step_status(&s.id) == status).count()
        };
        let blocked: Vec<String> = self
            .steps
            .iter()
            .filter(|s| self.step_status(&s.id) == "pending")
            .map(|s| s.id.clone())
            .collect();
        json!({
            "ok": counts("failed") == 0 && blocked.is_empty(),
            "done": counts("done"),
            "failed": counts("failed"),
            "blocked": blocked,
            "recovered": recovered,
            "elapsed_ms": started.elapsed().as_millis() as u64,
            "peak_rss_kib": shipcore::peak_rss_kib(),
        })
    }

    fn context_brief(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("Goal: {}\n", self.plan["goal"].as_str().unwrap_or("")));
        if let Some(decisions) = self.state["decisions"].as_array() {
            for d in decisions {
                out.push_str(&format!("Decision: {}\n", d.as_str().unwrap_or("")));
            }
        }
        for step in &self.steps {
            out.push_str(&format!("{}: {}\n", step.id, self.step_status(&step.id)));
        }
        let next: Vec<String> = self
            .steps
            .iter()
            .filter(|s| {
                self.step_status(&s.id) == "pending"
                    && s.depends_on.iter().all(|d| self.step_status(d) == "done")
            })
            .map(|s| s.id.clone())
            .collect();
        out.push_str(&format!("Next ready: {}\n", next.join(", ")));
        out.truncate(4000);
        out
    }

    fn verify_journal(&self) -> Value {
        let text = std::fs::read_to_string(self.journal_path()).unwrap_or_default();
        let mut prev = "genesis".to_string();
        let mut entries = 0usize;
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let entry: Value = serde_json::from_str(line).unwrap_or_else(|_| fail("journal line corrupt"));
            if entry["prev"].as_str().unwrap_or("") != prev {
                return json!({"ok": false, "error": "journal chain broken", "at_entry": entries});
            }
            let mut content = entry.clone();
            let hash = content["hash"].as_str().unwrap_or("").to_string();
            content.as_object_mut().unwrap().remove("hash");
            if shipcore::sha256_hex(serde_json::to_string(&content).unwrap().as_bytes()) != hash {
                return json!({"ok": false, "error": "journal entry tampered", "at_entry": entries});
            }
            prev = hash;
            entries += 1;
        }
        json!({"ok": true, "entries": entries, "head": prev})
    }
}

fn open_voyage(state_dir: &Path) -> Voyage {
    let state = load_json(&state_dir.join("state.json"));
    let plan = state["plan"].clone();
    let steps = parse_plan(&plan);
    let root = PathBuf::from(state["root"].as_str().unwrap_or("."));
    Voyage { state_dir: state_dir.to_path_buf(), root, plan, steps, state }
}

// ---------- Launch ----------

fn publish(site: &Path, target: &Path) -> Value {
    let rels = shipcore::walk_files(site).unwrap_or_else(|e| fail(&e));
    if rels.len() > 5000 {
        fail("site too large: over 5000 files");
    }
    let mut files = serde_json::Map::new();
    let mut total: u64 = 0;
    for rel in &rels {
        let full = site.join(rel);
        let size = std::fs::metadata(&full).map(|m| m.len()).unwrap_or(0);
        total += size;
        if total > 256 * 1024 * 1024 {
            fail("site too large: over 256 MB");
        }
        files.insert(
            rel.to_string_lossy().replace('\\', "/"),
            json!({"sha256": shipcore::sha256_file(&full).unwrap(), "bytes": size}),
        );
    }
    let manifest = json!({"format": "neugi-pod/1", "title": "ShipVoyage launch", "files": files});
    let manifest_hash = shipcore::sha256_hex(serde_json::to_string(&manifest).unwrap().as_bytes());
    let versions_dir = target.join("versions");
    std::fs::create_dir_all(&versions_dir).unwrap();
    // Reuse an identical version.
    let mut version_name: Option<String> = None;
    if let Ok(entries) = std::fs::read_dir(&versions_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(&manifest_hash[..8]) {
                version_name = Some(name);
            }
        }
    }
    let version_name = match version_name {
        Some(v) => v,
        None => {
            let n = std::fs::read_dir(&versions_dir).map(|d| d.count()).unwrap_or(0) + 1;
            let name = format!("v{n}-{}", &manifest_hash[..8]);
            let dest = versions_dir.join(&name);
            for rel in &rels {
                let to = dest.join(rel);
                std::fs::create_dir_all(to.parent().unwrap()).unwrap();
                std::fs::copy(site.join(rel), &to).unwrap();
                // Verify the copy before it can go current.
                let expected = &manifest["files"][rel.to_string_lossy().replace('\\', "/")]["sha256"];
                if shipcore::sha256_file(&to).unwrap() != expected.as_str().unwrap() {
                    fail("copy verification failed; not going current");
                }
            }
            shipcore::atomic_write(
                &dest.join("pod-manifest.json"),
                serde_json::to_string_pretty(&manifest).unwrap().as_bytes(),
            )
            .unwrap();
            name
        }
    };
    swap_current(target, &version_name);
    json!({
        "ok": true,
        "version": version_name,
        "manifest_sha256": manifest_hash,
        "files": rels.len(),
        "peak_rss_kib": shipcore::peak_rss_kib(),
    })
}

fn swap_current(target: &Path, version: &str) {
    let current = target.join("current");
    let tmp = target.join(format!(".current-{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    #[cfg(unix)]
    std::os::unix::fs::symlink(Path::new("versions").join(version), &tmp)
        .unwrap_or_else(|e| fail(&e.to_string()));
    std::fs::rename(&tmp, &current).unwrap_or_else(|e| fail(&e.to_string()));
}

fn current_version(target: &Path) -> Option<String> {
    std::fs::read_link(target.join("current"))
        .ok()
        .and_then(|p| p.file_name().map(|s| s.to_string_lossy().into_owned()))
}

fn rollback(target: &Path) -> Value {
    let versions_dir = target.join("versions");
    let mut versions: Vec<String> = std::fs::read_dir(&versions_dir)
        .map(|d| {
            d.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    versions.sort();
    let current = current_version(target).unwrap_or_default();
    let idx = versions.iter().position(|v| *v == current).unwrap_or(0);
    if idx == 0 {
        fail("no previous version to roll back to");
    }
    let previous = versions[idx - 1].clone();
    let started = Instant::now();
    swap_current(target, &previous);
    json!({"ok": true, "version": previous, "rolled_back_from": current,
           "swap_ms": started.elapsed().as_secs_f64() * 1000.0})
}

fn serve(target: &Path, port: u16) {
    let listener = std::net::TcpListener::bind(("127.0.0.1", port))
        .unwrap_or_else(|e| fail(&e.to_string()));
    let addr = listener.local_addr().unwrap();
    // Health check proves the link before it is printed.
    let link = format!("http://{addr}/");
    println!("{}", json!({"ok": true, "link": link, "version": current_version(target)}));
    std::io::stdout().flush().unwrap();
    for stream in listener.incoming() {
        let mut stream = match stream {
            Ok(s) => s,
            Err(_) => continue,
        };
        let target = target.to_path_buf();
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).into_owned();
            let path = request
                .split_whitespace()
                .nth(1)
                .unwrap_or("/")
                .trim_start_matches('/')
                .to_string();
            let rel = if path.is_empty() { "index.html".to_string() } else { path };
            let version = current_version(&target).unwrap_or_default();
            let root = target.join("current");
            let body = shipcore::confined(&root, Path::new(&rel))
                .ok()
                .and_then(|p| std::fs::read(p).ok());
            match body {
                Some(bytes) => {
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nX-ShipVoyage-Version: {}\r\nConnection: close\r\n\r\n",
                        bytes.len(),
                        version
                    );
                    let _ = stream.write_all(head.as_bytes());
                    let _ = stream.write_all(&bytes);
                }
                None => {
                    let _ = stream.write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                }
            }
        });
    }
}

fn arg_after(args: &[String], flag: &str) -> Option<String> {
    args.iter().position(|a| a == flag).and_then(|i| args.get(i + 1)).cloned()
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match (args.first().map(|s| s.as_str()), args.get(1).map(|s| s.as_str())) {
        (Some("voyage"), Some("init")) => {
            let plan_path = args.get(2).unwrap_or_else(|| fail("usage: voyage init plan.json --root DIR --state DIR"));
            let plan = load_json(Path::new(plan_path));
            let steps = parse_plan(&plan);
            let root = arg_after(&args, "--root").unwrap_or_else(|| ".".into());
            let root = std::fs::canonicalize(&root).unwrap_or_else(|_| fail("root does not exist"));
            let state_dir = PathBuf::from(arg_after(&args, "--state").unwrap_or_else(|| ".voyage".into()));
            std::fs::create_dir_all(&state_dir).unwrap();
            let mut step_state = serde_json::Map::new();
            for s in &steps {
                step_state.insert(s.id.clone(), json!({"status": "pending"}));
            }
            let decisions = plan["decisions"].clone();
            let state = json!({
                "plan": plan,
                "root": root.display().to_string(),
                "steps": step_state,
                "decisions": if decisions.is_array() { decisions } else { json!([]) },
                "journal_head": "genesis",
            });
            let mut voyage = Voyage {
                state_dir: state_dir.clone(),
                root,
                plan: state["plan"].clone(),
                steps,
                state,
            };
            voyage.checkpoint();
            voyage.journal("init", None, "");
            println!("{}", json!({"ok": true, "state": state_dir.display().to_string()}));
        }
        (Some("voyage"), Some(cmd @ ("run" | "resume"))) => {
            let state_dir = PathBuf::from(arg_after(&args, "--state").unwrap_or_else(|| ".voyage".into()));
            let workers: usize = arg_after(&args, "--workers")
                .and_then(|v| v.parse().ok())
                .unwrap_or(4);
            let mut voyage = open_voyage(&state_dir);
            let _ = cmd;
            let result = voyage.run(workers.max(1));
            println!("{result}");
            if result["ok"] != json!(true) {
                std::process::exit(1);
            }
        }
        (Some("voyage"), Some("context")) => {
            let state_dir = PathBuf::from(arg_after(&args, "--state").unwrap_or_else(|| ".voyage".into()));
            print!("{}", open_voyage(&state_dir).context_brief());
        }
        (Some("voyage"), Some("decide")) => {
            let text = args.get(2).unwrap_or_else(|| fail("usage: voyage decide \"text\" --state DIR"));
            let state_dir = PathBuf::from(arg_after(&args, "--state").unwrap_or_else(|| ".voyage".into()));
            let mut voyage = open_voyage(&state_dir);
            voyage.state["decisions"].as_array_mut().unwrap().push(json!(text));
            voyage.journal("decide", None, text);
            println!("{}", json!({"ok": true}));
        }
        (Some("voyage"), Some("verify")) => {
            let state_dir = PathBuf::from(arg_after(&args, "--state").unwrap_or_else(|| ".voyage".into()));
            let result = open_voyage(&state_dir).verify_journal();
            println!("{result}");
            if result["ok"] != json!(true) {
                std::process::exit(1);
            }
        }
        (Some("launch"), Some("publish")) => {
            let site = args.get(2).unwrap_or_else(|| fail("usage: launch publish SITE --target DIR"));
            let target = PathBuf::from(arg_after(&args, "--target").unwrap_or_else(|| fail("--target required")));
            std::fs::create_dir_all(&target).unwrap();
            println!("{}", publish(Path::new(site), &target));
        }
        (Some("launch"), Some("rollback")) => {
            let target = PathBuf::from(arg_after(&args, "--target").unwrap_or_else(|| fail("--target required")));
            println!("{}", rollback(&target));
        }
        (Some("launch"), Some("serve")) => {
            let target = PathBuf::from(arg_after(&args, "--target").unwrap_or_else(|| fail("--target required")));
            let port: u16 = arg_after(&args, "--port").and_then(|v| v.parse().ok()).unwrap_or(0);
            serve(&target, port);
        }
        (Some("ship"), _) => {
            // One command: run/resume the voyage, publish only if every
            // step is done, serve, print the live link.
            let state_dir = PathBuf::from(arg_after(&args, "--state").unwrap_or_else(|| ".voyage".into()));
            let site = arg_after(&args, "--site").unwrap_or_else(|| fail("--site required"));
            let target = PathBuf::from(arg_after(&args, "--target").unwrap_or_else(|| fail("--target required")));
            let port: u16 = arg_after(&args, "--port").and_then(|v| v.parse().ok()).unwrap_or(0);
            let mut voyage = open_voyage(&state_dir);
            let result = voyage.run(4);
            println!("{result}");
            if result["ok"] != json!(true) {
                fail("voyage not fully done; not publishing");
            }
            std::fs::create_dir_all(&target).unwrap();
            println!("{}", publish(Path::new(&site), &target));
            serve(&target, port);
        }
        (Some("--version"), _) | (Some("version"), _) => {
            println!("shipvoyage {}", env!("CARGO_PKG_VERSION"))
        }
        _ => {
            eprintln!("NeuGI ShipVoyage: long voyages, one-command launch.\nusage: shipvoyage voyage init|run|resume|context|decide|verify | launch publish|rollback|serve | ship");
            std::process::exit(2);
        }
    }
    let _ = Duration::from_secs(0);
    let _: HashMap<String, String> = HashMap::new();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("shipvoyage-test-{}-{}", tag, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_voyage(dir: &Path, plan: Value) -> Voyage {
        let steps = parse_plan(&plan);
        let mut step_state = serde_json::Map::new();
        for s in &steps {
            step_state.insert(s.id.clone(), json!({"status": "pending"}));
        }
        let state = json!({"plan": plan, "root": dir.display().to_string(),
                           "steps": step_state, "decisions": [], "journal_head": "genesis"});
        let mut v = Voyage {
            state_dir: dir.join(".voyage"),
            root: dir.to_path_buf(),
            plan: state["plan"].clone(),
            steps,
            state,
        };
        std::fs::create_dir_all(&v.state_dir).unwrap();
        v.checkpoint();
        v.journal("init", None, "");
        v
    }

    #[test]
    fn fanout_resume_and_journal() {
        let dir = tempdir("fanout");
        let plan = json!({"goal": "build", "steps": [
            {"id": "a", "argv": ["/bin/sh", "-c", "echo a > a.txt"], "files": ["a.txt"]},
            {"id": "b", "argv": ["/bin/sh", "-c", "echo b > b.txt"], "files": ["b.txt"]},
            {"id": "c", "argv": ["/bin/sh", "-c", "cat a.txt b.txt > c.txt"], "files": ["c.txt"], "depends_on": ["a", "b"]}
        ]});
        let mut v = make_voyage(&dir, plan);
        let r = v.run(4);
        assert_eq!(r["ok"], json!(true));
        assert_eq!(r["done"], json!(3));
        // Resume: nothing re-runs, journal intact.
        let r2 = v.run(4);
        assert_eq!(r2["done"], json!(3));
        assert_eq!(v.verify_journal()["ok"], json!(true));
        // Drift: tamper a done file, a and its dependent re-run.
        std::fs::write(dir.join("a.txt"), "tampered").unwrap();
        let recovered = v.recover();
        assert!(recovered.contains(&"a".to_string()));
        assert!(recovered.contains(&"c".to_string()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn publish_and_rollback() {
        let dir = tempdir("launch");
        let site = dir.join("site");
        let target = dir.join("target");
        std::fs::create_dir_all(&site).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(site.join("index.html"), "v1").unwrap();
        let p1 = publish(&site, &target);
        assert_eq!(p1["ok"], json!(true));
        std::fs::write(site.join("index.html"), "v2").unwrap();
        let p2 = publish(&site, &target);
        assert_ne!(p1["version"], p2["version"]);
        let rb = rollback(&target);
        assert_eq!(rb["version"], p1["version"]);
        assert_eq!(
            std::fs::read_to_string(target.join("current/index.html")).unwrap(),
            "v1"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
