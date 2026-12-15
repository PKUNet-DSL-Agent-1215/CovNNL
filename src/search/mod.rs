//! Search, evaluate, and independently verify collective candidates.

mod archive;
pub(crate) mod cost;
mod evaluation;
mod parameters;

use self::{
    archive::{Pool, Store},
    cost::RunCost,
    evaluation::Phase,
    parameters::{digest, Space},
};
use crate::{
    collective::{task, BoundTask, Candidate},
    simulation::{simulate_summary, Model},
    tools::project_files::Catalog,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) use archive::Winner;

#[derive(Default)]
pub(crate) struct Progress {
    pub run_id: Option<String>,
    pub calls: Vec<Value>,
    pub attempts: Vec<Value>,
    pub stages: Vec<Value>,
    pub active_islands: Vec<usize>,
    pub model_call_limit: usize,
    pub island_count: usize,
    pub rounds_per_stage: usize,
    pub model_wait: std::time::Duration,
}

pub const DEFAULT_BUDGET: usize = 256;
const MAX_ARCHIVE: usize = 5;

pub struct Options {
    pub target_ns: Option<u64>,
    pub budget: Option<usize>,
    pub model: Model,
    pub cache: Option<PathBuf>,
    pub winners: Option<PathBuf>,
    pub local_rate: Option<f64>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            target_ns: None,
            budget: Some(DEFAULT_BUDGET),
            model: Model::CongestionAware,
            cache: None,
            winners: None,
            local_rate: None,
        }
    }
}

/// Search a project with the built-in Rust engine and return its structured report.
pub fn optimize(
    catalog: Catalog,
    task: &str,
    topology: Option<&str>,
    options: Options,
) -> Result<Value, String> {
    match open(
        catalog,
        task,
        topology.unwrap_or_default(),
        options,
        false,
        false,
    )? {
        Input::Report(report, _, _) => Ok(report),
        Input::Search(mut session) => {
            session.local()?;
            session
                .finish("local_search_complete", Progress::default())
                .map(|(report, _)| report)
        }
    }
}

pub(crate) enum Input {
    Search(Box<Session>),
    Report(Value, u8, [PathBuf; 3]),
}

pub(crate) struct Session {
    bound: BoundTask,
    catalog: Catalog,
    options: Options,
    cache: PathBuf,
    _temporary: Option<tempfile::TempDir>,
    store: Store,
    info: Value,
    attempts: Vec<Value>,
    started: Instant,
    previous: Option<Arc<Winner>>,
    shared: Pool,
    workers: BTreeMap<usize, Pool>,
    fallback_source: Option<String>,
}

fn default_winners() -> Result<PathBuf, String> {
    let base = env::var_os("XDG_STATE_HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/state")))
        .ok_or("set --winners-dir or XDG_STATE_HOME for winner storage")?;
    Ok(base.join("DSL/winners"))
}

pub(crate) fn open(
    catalog: Catalog,
    name: &str,
    topology: &str,
    options: Options,
    reference: bool,
    allow_proposals: bool,
) -> Result<Input, String> {
    let definition = task::definition(&catalog, name, topology, true)?;
    let mut header = json!({
        "engine": "default",
        "mode": "search",
        "scenario": catalog.config_dir.file_name().and_then(|name| name.to_str()).unwrap_or(name),
        "target_ns": options.target_ns,
        "task_identity": definition.task_identity,
        "task": definition.document,
        "profile": definition.profile,
        "topology": definition.network,
        "backend": definition.backend,
        "benchmark": definition.document.as_ref().map(|doc| &doc["benchmark"]),
        "unchecked_constraints": definition.unchecked_constraints,
        "tuning_budget": options.budget,
    });
    if reference {
        let plan = task::reference_plan(&definition);
        let summary = simulate_summary(&definition.network, &plan, options.model)?;
        let mut metrics = serde_json::to_value(summary).map_err(|e| e.to_string())?;
        metrics["semantics"] = json!("expanded_task_graph");
        metrics["timing"] = json!("deterministic_network_simulation");
        metrics["numeric_candidate_validation"] = json!(false);
        metrics["zero_cost_local_math"] = json!(true);
        metrics["strict_search_unavailable"] = json!(definition.unsupported);
        header["engine"] = json!("communication_reference");
        header["mode"] = json!("reference");
        header["optimization_result"] = json!(false);
        header["calls"] = json!([]);
        header["stop_reason"] = json!("reference_only");
        header["best_candidate"] = Value::Null;
        header["success"] = Value::Null;
        header["notice"] = json!("仅参考计时。优化结果要求已验证候选。");
        header["reference"] = metrics;
        return Ok(Input::Report(header, 3, definition.files));
    }
    if definition.binding.is_none() {
        let reasons = if definition.blocked.is_empty() {
            definition.unsupported.into_iter().collect()
        } else {
            definition.blocked
        };
        header["mode"] = json!("unsupported");
        header["stop_reason"] = json!("unsupported_contract");
        header["optimization_result"] = json!(false);
        header["success"] = json!(false);
        header["best_candidate"] = Value::Null;
        header["calls"] = json!([]);
        header["blocking_fields"] = json!(reasons);
        return Ok(Input::Report(header, 4, definition.files));
    }

    let bound = BoundTask::from_definition(name, definition)?;
    header["task_spec"] = bound.algorithm_spec();
    let winners = options.winners.clone().map_or_else(default_winners, Ok)?;
    let store = Store::new(&winners, &bound.identity, options.model);
    let temporary = options
        .cache
        .is_none()
        .then(|| tempfile::Builder::new().prefix("astra-search-").tempdir())
        .transpose()
        .map_err(|e| e.to_string())?;
    let cache = options
        .cache
        .clone()
        .unwrap_or_else(|| temporary.as_ref().unwrap().path().to_path_buf());
    header["winner_path"] = json!(store.winner_path());
    let previous = store.load()?;
    let mut shared = Pool::new(if allow_proposals { MAX_ARCHIVE } else { 1 });
    if let Some(winner) = &previous {
        shared.add(winner.clone());
    }
    Ok(Input::Search(Box::new(Session {
        bound,
        catalog,
        options,
        cache,
        _temporary: temporary,
        store,
        info: header,
        attempts: Vec::new(),
        started: Instant::now(),
        previous,
        shared,
        workers: BTreeMap::new(),
        fallback_source: None,
    })))
}

impl Session {
    pub fn context(&self) -> &Value {
        &self.info
    }

    pub fn target_hit(&self) -> bool {
        self.options.target_ns.is_some_and(|target| {
            self.shared
                .ranked
                .first()
                .is_some_and(|w| w.makespan_ns <= target)
        })
    }

    pub fn fallback_source(&self) -> Option<&str> {
        self.fallback_source.as_deref()
    }

    pub fn archive(&self) -> &[Arc<Winner>] {
        &self.shared.ranked
    }

    pub fn input_files(&self) -> Vec<&Path> {
        self.bound
            .files
            .iter()
            .map(PathBuf::as_path)
            .chain(
                self.catalog
                    .tasks
                    .values()
                    .chain(self.catalog.plans.values())
                    .chain(self.catalog.algorithms.values())
                    .chain(self.catalog.topologies.values())
                    .map(PathBuf::as_path),
            )
            .collect()
    }

    pub fn local(&mut self) -> Result<(), String> {
        if self.target_hit() {
            return Ok(());
        }
        let mut kinds = self.bound.seed_strategies();
        let exclusions = env::var("COVNNL_TEMPLATE_EXCLUDE").unwrap_or_default();
        let excluded = |name: &str| {
            exclusions.split(',').map(str::trim).any(|pattern| {
                !pattern.is_empty() && glob_match(pattern.as_bytes(), name.as_bytes())
            })
        };
        let mut seeds = Vec::new();
        if let Some(first) = kinds.first().copied() {
            kinds.remove(0);
            seeds.push((format!("comm_{}", first.name()), Some(first), true));
        }
        for strategy in kinds {
            seeds.push((format!("comm_{}", strategy.name()), Some(strategy), false));
        }
        for name in self.catalog.algorithms.keys() {
            if !name.starts_with('_') && !seeds.iter().any(|(seed, _, _)| seed == name) {
                seeds.push((name.clone(), None, false));
            }
        }
        if seeds.len() > 1 {
            seeds[1..].sort_by(|a, b| a.0.cmp(&b.0));
        }
        let mut seen = BTreeSet::new();
        for (name, kind, first) in seeds {
            let origin = format!("{}:{name}", if first { "initial" } else { "project" });
            if !first && (excluded(&name) || excluded(&origin)) {
                continue;
            }
            let started = Instant::now();
            let configured = self.catalog.algorithms.get(&name);
            let result = if let Some(path) = configured {
                fs::read_to_string(path)
                    .map_err(|e| e.to_string())
                    .and_then(|source| Space::from_source(&source).map(|space| (space, source)))
            } else {
                Space::native(kind.unwrap())
            };
            let mut pool = std::mem::replace(&mut self.shared, Pool::new(1));
            let row = match result {
                Ok((space, source)) => {
                    if !seen.insert(digest(&source)) {
                        self.shared = pool;
                        continue;
                    }
                    if self.fallback_source.is_none() {
                        self.fallback_source = Some(source.clone());
                    }
                    self.record(&mut pool, space, &source, &origin, Phase::Local)
                        .0
                }
                Err(detail) => json!({"origin": origin, "correct": false, "detail": detail}),
            };
            self.shared = pool;
            tracing::debug!(target: "covnnl::attempt", event = "local", origin = origin.as_str(),
                verified = row["cold_verified"].as_bool().unwrap_or(false), correct = row["correct"].as_bool(),
                points = row["points_tested"].as_u64(), candidate_ns = row["makespan_ns"].as_u64(),
                candidate_id = row["candidate_id"].as_str(), best_ns = self.shared.ranked.first().map(|v| v.makespan_ns),
                elapsed_ms = started.elapsed().as_millis() as u64, "本地候选");
            self.attempts.push(row);
            if self.target_hit() {
                break;
            }
        }
        Ok(())
    }

    /// Submit a cold-start proposal to the shared pool before forking any workers.
    pub fn seed(&mut self, source: &str, origin: &str) -> Value {
        let mut pool = std::mem::replace(&mut self.shared, Pool::new(1));
        let (attempt, _) = self.evaluate_proposal(&mut pool, source, origin, Phase::ColdStart);
        self.shared = pool;
        attempt
    }

    pub fn fork(&mut self, worker: usize) {
        self.workers.insert(worker, self.shared.clone());
    }

    pub fn propose(
        &mut self,
        worker: usize,
        source: &str,
        origin: &str,
    ) -> Result<(Value, bool), String> {
        let mut pool = self
            .workers
            .remove(&worker)
            .ok_or("unknown search worker")?;
        let result = self.evaluate_proposal(&mut pool, source, origin, Phase::Island);
        self.workers.insert(worker, pool);
        Ok(result)
    }

    fn evaluate_proposal(
        &self,
        pool: &mut Pool,
        source: &str,
        origin: &str,
        phase: Phase,
    ) -> (Value, bool) {
        match Space::from_source(source) {
            Ok(space) => self.record(pool, space, source, origin, phase),
            Err(detail) => (
                json!({"origin": origin, "correct": false, "detail": detail}),
                false,
            ),
        }
    }

    pub fn worker_archive(&self, worker: usize) -> &[Arc<Winner>] {
        &self.workers[&worker].ranked
    }

    pub fn exchange(&mut self) {
        for worker in self.workers.values() {
            self.shared.merge(worker);
        }
        for worker in self.workers.values_mut() {
            *worker = self.shared.clone();
        }
    }

    pub fn finish(
        &mut self,
        mut reason: &str,
        mut progress: Progress,
    ) -> Result<(Value, u8), String> {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let winner = self.store.load()?;
        if let Some(best) = &winner {
            if self.options.cache.is_some()
                && Candidate::load(&best.receipt.candidate_id, &self.cache).is_err()
            {
                self.restore(best)?;
            }
            self.shared.add(best.clone());
        }
        let success = self
            .options
            .target_ns
            .map(|ns| winner.as_ref().is_some_and(|w| w.makespan_ns <= ns));
        if success == Some(true) {
            reason = "target_reached";
        }
        let reused = self
            .previous
            .as_ref()
            .zip(winner.as_ref())
            .is_some_and(|(old, new)| old.receipt.candidate_id == new.receipt.candidate_id);
        let calls = progress.calls;
        let local_seconds = self
            .started
            .elapsed()
            .saturating_sub(progress.model_wait)
            .as_secs_f64();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let record = RunCost {
            run_id: progress.run_id.unwrap_or_else(|| {
                digest(&(
                    now,
                    std::process::id(),
                    SEQUENCE.fetch_add(1, Ordering::Relaxed),
                ))
            }),
            identity: self.store.identity.clone(),
            target_ns: self.options.target_ns,
            success,
            calls: calls.clone(),
            local_seconds: Some(local_seconds),
            local_cost_usd: self
                .options
                .local_rate
                .map(|rate| local_seconds * rate / 3600.0),
            had_previous_winner: self.previous.is_some(),
            reused_winner: reused,
        };
        let mut attempts = std::mem::take(&mut self.attempts);
        attempts.append(&mut progress.attempts);
        let resource = winner
            .as_ref()
            .map(|w| {
                w.receipt.resource_verification["status"]
                    .as_str()
                    .unwrap_or("modeled_constraints")
            })
            .unwrap_or("not_run");
        let report = &mut self.info;
        report["attempts"] = json!(attempts);
        report["calls"] = json!(calls);
        report["stages"] = Value::Array(progress.stages);
        report["active_islands"] = json!(progress.active_islands);
        report["model_call_limit"] = json!(progress.model_call_limit);
        report["rounds_per_stage"] = json!(progress.rounds_per_stage);
        report["island_count"] = json!(progress.island_count);
        report["domain_revisions"] = json!(attempts
            .iter()
            .filter(|x| x["domain_revision"] == true)
            .count());
        report["rejected_duplicates"] = json!(attempts
            .iter()
            .filter(|x| x["rejected_duplicate"] == true)
            .count());
        report["boundary_winners"] = json!(attempts
            .iter()
            .filter(|x| x["cold_verified"] == true && x["tuning"]["at_domain_boundary"] == true)
            .count());
        report["best_candidate"] = json!(winner);
        report["verified_archive"] = json!(self.shared.ranked);
        report["previous_best_ns"] = json!(self.previous.as_ref().map(|w| w.makespan_ns));
        report["winner_origin_this_run"] =
            json!(winner
                .as_ref()
                .map(|w| if reused { "reused" } else { w.origin.as_str() }));
        report["optimization_result"] = json!(winner.is_some());
        report["success_scope"] = json!(if resource == "declared_only" {
            "rust_verified_latency_with_declared_resources"
        } else {
            "rust_verified_latency"
        });
        report["resource_verification"] = json!(resource);
        report["success"] = json!(success);
        report["stop_reason"] = json!(reason);
        report["cost"] = cost::single(&record);
        report["cost_record"] = json!(record);
        let exit = u8::from(winner.is_none() || success == Some(false) || reason == "search_error");
        Ok((report.clone(), exit))
    }
}

fn glob_match(pattern: &[u8], name: &[u8]) -> bool {
    let (mut p, mut n, mut wildcard, mut matched) = (0, 0, None, 0);
    while n < name.len() {
        match pattern.get(p) {
            Some(b'*') => {
                p += 1;
                wildcard = Some(p);
                matched = n;
            }
            Some(&c) if c == b'?' || c == name[n] => {
                p += 1;
                n += 1;
            }
            _ => match wildcard {
                Some(next) => {
                    matched += 1;
                    n = matched;
                    p = next;
                }
                None => return false,
            },
        }
    }
    pattern[p..].iter().all(|&c| c == b'*')
}
