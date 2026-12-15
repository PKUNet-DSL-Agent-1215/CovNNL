//! Parallel model requests with deterministic, single-threaded kernel updates.
use crate::{
    Config, Plan, Search,
    client::{self, Chat, ModelClient, Reply},
    cold_start, prompt,
};
use serde_json::{Value, json};
use std::{
    thread,
    time::{Duration, Instant},
};

const CONVERGENCE_MISSES: usize = 4;

#[derive(Default)]
pub struct Report {
    pub calls: Vec<Value>,
    pub attempts: Vec<Value>,
    pub stages: Vec<Value>,
    pub active_islands: Vec<usize>,
    pub island_count: usize,
    pub model_call_limit: usize,
    pub rounds_per_stage: usize,
    pub stop_reason: &'static str,
    pub model_wait: Duration,
}

struct Island<'a> {
    id: usize,
    model: &'a dyn ModelClient,
    plans: Vec<Plan>,
    attempts: Vec<Value>,
    stalled: usize,
    calls: usize,
    available: bool,
}

fn best(plans: &[Plan]) -> Option<u64> {
    plans.first().map(|p| p.makespan_ns)
}

impl Island<'_> {
    fn accept(&mut self, plans: Vec<Plan>, fresh: bool) {
        if best(&plans).is_some_and(|t| best(&self.plans).is_none_or(|old| t < old)) {
            self.stalled = 0;
        } else if fresh {
            self.stalled += 1;
        }
        self.plans = plans;
    }

    fn apply(
        &mut self,
        session: &mut impl Search,
        mut call: Value,
        result: Result<Reply, String>,
    ) -> Result<Value, String> {
        self.calls += 1;
        let reply = match result {
            Ok(reply) => reply,
            Err(error) => {
                self.available = false;
                call["error"] = json!(error);
                return Ok(call);
            }
        };
        if let Value::Object(usage) = reply.usage {
            call.as_object_mut().unwrap().extend(usage);
        }
        let started = Instant::now();
        let origin = format!("model:{}", call["number"]);
        let (mut attempt, fresh) = match prompt::candidate(&reply.source) {
            Ok(source) => {
                let result = session.propose(self.id, source, &origin)?;
                self.accept(result.archive, result.fresh);
                (result.attempt, result.fresh)
            }
            Err(detail) => (
                json!({"origin":origin,"detail":detail,"correct":false}),
                false,
            ),
        };
        for key in ["number", "phase", "island", "stage", "round"] {
            attempt[key] = call[key].clone();
        }
        attempt["proposal"] = Value::String(reply.source);
        let improved = best(&self.plans)
            .is_some_and(|t| call["best_before_ns"].as_u64().is_none_or(|old| t < old));
        let outcome = if improved {
            "improved"
        } else if attempt["rejected_duplicate"] == true {
            "duplicate"
        } else if attempt["cold_verified"] == true {
            "verified"
        } else {
            "rejected"
        };
        // Error text may include model output. Keep a bounded category here and details in the report.
        let failure = (outcome == "rejected").then(|| {
            if attempt["points_tested"].is_null() {
                "invalid_schedule"
            } else if attempt["makespan_ns"].is_null() {
                "no_valid_point"
            } else {
                "verification_failed"
            }
        });
        let stage = call["stage"].as_u64();
        let number = call["number"].as_u64();
        let candidate_ns = attempt["makespan_ns"].as_u64().map(|ns| ns.to_string());
        tracing::info!(target: "covnnl::attempt", event = "attempt", number,
            island = self.id, stage, round = self.calls,
            points = attempt["points_tested"].as_u64().unwrap_or(0),
            candidate_ns = candidate_ns.as_deref().unwrap_or("-"),
            best_ns = best(&self.plans), outcome, "岛内评估");
        tracing::debug!(target: "covnnl::attempt", number, failure,
            candidate_id = attempt["candidate_id"].as_str(), stalled = self.stalled,
            elapsed_ms = started.elapsed().as_millis() as u64, "候选详情");
        self.attempts.push(attempt);
        call["best_ns"] = json!(best(&self.plans));
        call["stalled_after"] = json!(self.stalled);
        call["fresh_verified_plan"] = json!(fresh);
        call["next_context_limit"] = json!(prompt::limit(self.stalled));
        Ok(call)
    }
}

/// Generate initial designs before forking islands. A saved winner may already meet the target.
pub fn run(config: &Config, session: &mut impl Search) -> Result<Report, String> {
    let mut report = Report {
        island_count: config.islands.len(),
        model_call_limit: config.budget,
        rounds_per_stage: config.rounds,
        stop_reason: "local_search_complete",
        ..Report::default()
    };
    tracing::info!(target: "covnnl::run", event = "config", islands = config.islands.len(),
        budget = config.budget, rounds = config.rounds, "搜索预算");
    let target = session.context()["target_ns"].as_u64();
    let plans = session.archive();
    if target.is_some_and(|limit| best(&plans).is_some_and(|t| t <= limit)) {
        report.stop_reason = "target_reached";
        return Ok(report);
    }
    if config.budget == 0 {
        session.local()?;
        return Ok(report);
    }
    let http = client::client()?;
    let clients = config
        .islands
        .iter()
        .map(|path| Chat::new(&http, &config.endpoints[path]))
        .collect::<Result<Vec<_>, _>>()?;
    let mut models = clients
        .iter()
        .map(|c| c.as_ref().map(|m| m as &dyn ModelClient))
        .collect::<Vec<_>>();
    let mut designs = cold_start::Designs::default();
    while let Some((index, model)) = models
        .iter()
        .enumerate()
        .find_map(|(i, m)| m.map(|model| (i, model)))
    {
        match designs.run(session, model, target, &mut report)? {
            cold_start::Outcome::TargetReached => {
                report.stop_reason = "target_reached";
                return Ok(report);
            }
            cold_start::Outcome::Unavailable => {
                // Do not fan out the failed request to every island using this endpoint.
                for (slot, path) in models.iter_mut().zip(&config.islands) {
                    if *path == config.islands[index] {
                        *slot = None;
                    }
                }
            }
            cold_start::Outcome::Ready | cold_start::Outcome::BudgetExhausted => break,
        }
    }
    if models.iter().all(Option::is_none) || session.archive().is_empty() {
        tracing::warn!(target: "covnnl::run", "模型不可用或初始排名为空，执行本地搜索");
        session.local()?;
    }
    let plans = session.archive();
    tracing::info!(target: "covnnl::run", calls = report.calls.len(), ranked = plans.len(),
        best_ns = best(&plans), "初始排名就绪");
    if target.is_some_and(|limit| best(&plans).is_some_and(|t| t <= limit)) {
        report.stop_reason = "target_reached";
    } else if models.iter().all(Option::is_none) {
        report.stop_reason = if report.calls.is_empty() {
            "model_credentials_unavailable"
        } else {
            "model_unavailable"
        };
    } else if report.calls.len() >= report.model_call_limit {
        report.stop_reason = "model_budget_exhausted";
    } else {
        search(session, models.into_iter(), plans, target, &mut report)?;
    }
    Ok(report)
}

fn request(
    model: &dyn ModelClient,
    messages: &Value,
    number: u64,
    island: usize,
    stage: usize,
    round: usize,
) -> (Result<Reply, String>, u64) {
    tracing::debug!(target: "covnnl::call", event = "request", number, island, stage, round,
        model = model.name(), "请求模型");
    let sent = Instant::now();
    let result = model.complete(messages);
    let latency_ms = sent.elapsed().as_millis() as u64;
    match &result {
        Ok(reply) => tracing::debug!(target: "covnnl::call", event = "response",
            number, island, stage, round, model = model.name(), latency_ms,
            input_tokens = reply.usage["input_tokens"].as_u64(),
            output_tokens = reply.usage["output_tokens"].as_u64(),
            cost_usd = reply.usage["cost_usd"].as_f64(), "模型返回"),
        Err(err) => tracing::warn!(target: "covnnl::call", event = "unavailable",
            number, island, stage, round, model = model.name(), latency_ms,
            error = err.as_str(), "模型请求失败，本岛停止"),
    }
    (result, latency_ms)
}

/// Allocate a single round before launching any network requests. Failures count
/// toward the budget because even an interrupted response may already be billed.
fn run_round(
    session: &mut impl Search,
    islands: &mut [Island<'_>],
    report: &mut Report,
    stage: usize,
    target: Option<u64>,
) -> Result<bool, String> {
    let remaining = report.model_call_limit - report.calls.len();
    let mut batch = Vec::new();
    for (index, island) in islands
        .iter()
        .enumerate()
        .filter(|(_, i)| i.available)
        .take(remaining)
    {
        let limit = if island.calls == 0 {
            5
        } else {
            prompt::limit(island.stalled)
        };
        let (messages, refs) = prompt::messages(
            session.context(),
            session.fallback_source(),
            &island.plans,
            &island.attempts,
            limit,
        );
        let call = json!({
            "number": report.calls.len()+batch.len()+1,
            "phase": "search",
            "model": island.model.name(),
            "island": island.id,
            "stage": stage,
            "round": island.calls+1,
            "context_limit": limit,
            "stalled_before": island.stalled,
            "best_before_ns": best(&island.plans),
            "reference_plans": refs,
            "input_tokens": null,
            "output_tokens": null,
            "cost_usd": null
        });
        batch.push((index, island.model, messages, call));
    }
    let started = Instant::now();
    let results = thread::scope(|scope| {
        let mut pending = Vec::new();
        for (index, model, messages, call) in batch {
            let number = call["number"].as_u64().unwrap();
            let island = islands[index].id;
            let round = islands[index].calls + 1;
            let span = tracing::Span::current();
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            let worker = thread::Builder::new()
                .spawn_scoped(scope, move || {
                    tracing::dispatcher::with_default(&dispatch, || {
                        let _guard = span.enter();
                        request(model, &messages, number, island, stage, round)
                    })
                })
                .map_err(|e| e.to_string())?;
            pending.push((index, call, worker));
        }
        pending
            .into_iter()
            .map(|(index, mut call, worker)| {
                let (result, latency_ms) = worker
                    .join()
                    .map_err(|_| "模型请求线程异常退出".to_string())?;
                call["latency_ms"] = json!(latency_ms);
                Ok((index, call, result))
            })
            .collect::<Result<Vec<_>, String>>()
    })?;
    report.model_wait += started.elapsed();

    // Commit in request order, not response order. Finish accounting for all
    // in-flight requests even if an earlier island has already met the target.
    let mut reached = false;
    for (index, call, result) in results {
        let island = &mut islands[index];
        report.calls.push(island.apply(session, call, result)?);
        reached |= target.is_some_and(|limit| best(&island.plans).is_some_and(|t| t <= limit));
    }
    Ok(reached)
}

fn search<'a>(
    session: &mut impl Search,
    models: impl Iterator<Item = Option<&'a dyn ModelClient>>,
    mut shared: Vec<Plan>,
    target: Option<u64>,
    report: &mut Report,
) -> Result<(), String> {
    let mut islands = Vec::new();
    for (index, client) in models.enumerate() {
        if let Some(model) = client {
            let id = index + 1;
            session.fork(id);
            report.active_islands.push(id);
            tracing::debug!(target: "covnnl::run", event = "fork", island = id, model = model.name(), "搜索岛就绪");
            islands.push(Island {
                id,
                model,
                plans: shared.clone(),
                attempts: Vec::new(),
                stalled: 0,
                calls: 0,
                available: true,
            });
        } else {
            tracing::warn!(target: "covnnl::run", event = "disabled", island = index+1, "模型配置不可用，本岛跳过");
        }
    }
    if islands.is_empty() {
        report.stop_reason = "model_credentials_unavailable";
        return Ok(());
    }

    report.stop_reason = "model_budget_exhausted";
    while report.calls.len() < report.model_call_limit {
        let stage = report.stages.len() + 1;
        let started = Instant::now();
        tracing::info!(target: "covnnl::run", event = "stage", stage,
            active = islands.iter().filter(|i| i.available).count(),
            calls = report.calls.len(), "阶段开始");
        let before = best(&shared);
        let mut reached = false;
        for _ in 0..report.rounds_per_stage {
            let remaining = report.model_call_limit - report.calls.len();
            if reached || remaining == 0 || !islands.iter().any(|i| i.available) {
                break;
            }
            reached = run_round(session, &mut islands, report, stage, target)?;
        }
        session.exchange();
        shared = session.archive();
        let mut archives = json!({});
        for island in &mut islands {
            archives[island.id.to_string()] = json!(island.plans);
            island.accept(shared.clone(), false);
        }
        let verified = islands
            .iter()
            .flat_map(|i| i.attempts.iter().rev().take_while(|a| a["stage"] == stage))
            .filter(|a| a["cold_verified"] == true)
            .count();
        tracing::info!(target: "covnnl::run", event = "exchange", stage, calls = report.calls.len(),
            verified, best_ns = best(&shared), before_ns = before,
            origin = shared.first().map(|p| p.origin.as_str()),
            elapsed_ms = started.elapsed().as_millis() as u64, "阶段合并");
        report.stages.push(json!({
            "stage": stage,
            "best_before_ns": before,
            "best_ns": best(&shared),
            "island_archives": archives,
            "shared_archive": shared
        }));
        if reached {
            report.stop_reason = "target_reached";
            break;
        }
        if !islands.iter().any(|i| i.available) {
            report.stop_reason = "model_unavailable";
            break;
        }
        if islands.len() == report.island_count
            && best(&shared) == before
            && islands
                .iter()
                .all(|i| i.available && i.stalled >= CONVERGENCE_MISSES)
        {
            report.stop_reason = "empirical_convergence";
            break;
        }
    }
    report
        .attempts
        .extend(islands.into_iter().flat_map(|i| i.attempts));
    report.attempts.sort_by_key(|a| a["number"].as_u64());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Evaluation;

    struct FakeSession {
        context: Value,
        submissions: Vec<usize>,
        exchanges: usize,
    }
    impl FakeSession {
        fn new() -> Self {
            Self {
                context: json!({}),
                submissions: vec![],
                exchanges: 0,
            }
        }
    }
    impl Search for FakeSession {
        fn context(&self) -> &Value {
            &self.context
        }
        fn fallback_source(&self) -> Option<&str> {
            None
        }
        fn archive(&self) -> Vec<Plan> {
            vec![Plan {
                candidate_id: "test".into(),
                structure_id: "template".into(),
                plan_fingerprint: "plan".into(),
                origin: "seed".into(),
                makespan_ns: 10,
                point: json!({}),
                profile: json!({"tuning":{}}),
                source: "seed-source".into(),
            }]
        }
        fn local(&mut self) -> Result<(), String> {
            Ok(())
        }
        fn seed(&mut self, source: &str, origin: &str) -> Result<Value, String> {
            let n = self.submissions.len() + 1;
            assert_eq!(origin, format!("cold_start:{n}"));
            assert_eq!(source, "{}");
            self.submissions.push(0);
            if n == 3 || self.context["reject_all"] == true {
                return Ok(
                    json!({"origin":origin, "structure_id":"test-id", "correct":false,
                    "detail":"scratch limit exceeded"}),
                );
            }
            Ok(json!({"origin":origin, "structure_id":"test-id", "cold_verified":true}))
        }
        fn fork(&mut self, _: usize) {}
        fn propose(&mut self, id: usize, source: &str, origin: &str) -> Result<Evaluation, String> {
            assert_eq!(source, "{}");
            self.submissions.push(id);
            Ok(Evaluation {
                attempt: json!({"origin":origin}),
                fresh: true,
                archive: self.archive(),
            })
        }
        fn exchange(&mut self) {
            self.exchanges += 1;
        }
    }

    struct Designer;
    impl ModelClient for Designer {
        fn complete(&self, messages: &Value) -> Result<Reply, String> {
            let data: Value =
                serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
            assert_eq!(data["task"]["id"], "test");
            assert!(data["topology"].is_object());
            assert!(data.get("reference_plans").is_none());
            assert!(data.get("perspective").is_none());
            assert_eq!(
                data["submission"]["number"],
                data["previous_designs"].as_array().unwrap().len() + 1
            );
            assert_eq!(data["submission"]["total"], 5);
            if let Some(draft) = data.get("rejected_draft") {
                assert_eq!(draft["design"], data["submission"]["number"]);
                assert_eq!(draft["detail"], "scratch limit exceeded");
                assert_eq!(draft["schedule"], json!({}));
            }
            for (i, prior) in data["previous_designs"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
            {
                assert!(prior.get("perspective").is_none());
                assert_eq!(prior["design"], i + 1);
                assert_eq!(prior["schedule"], json!({}));
                assert_eq!(prior["verified"], true);
            }
            Ok(Reply {
                source: "{}".into(),
                usage: json!({"input_tokens":2}),
            })
        }
    }

    #[test]
    fn initial_designs_are_serial_and_share_the_island_budget() {
        let mut session = FakeSession::new();
        session.context = json!({"task":{"id":"test"}, "topology":{"topology":"ring"}});
        let mut report = Report {
            island_count: 2,
            rounds_per_stage: 2,
            model_call_limit: 8,
            ..Report::default()
        };
        cold_start::Designs::default()
            .run(&mut session, &Designer, None, &mut report)
            .unwrap();
        assert_eq!(session.submissions, [0; 6]);
        assert_eq!(
            report
                .attempts
                .iter()
                .map(|a| a["design"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [1, 2, 3, 3, 4, 5]
        );
        assert_eq!(report.attempts[2]["outcome"], "rejected");
        assert_eq!(
            report
                .attempts
                .iter()
                .filter(|a| a["cold_verified"] == true)
                .count(),
            5
        );
        let archive = session.archive();
        let model: &dyn ModelClient = &Model(true);
        search(
            &mut session,
            [Some(model), Some(model)].into_iter(),
            archive,
            None,
            &mut report,
        )
        .unwrap();
        assert_eq!(session.submissions, [0, 0, 0, 0, 0, 0, 1, 2]);
        assert_eq!(report.calls.len(), 8);
        assert_eq!(report.attempts.len(), 8);
        for (i, call) in report.calls.iter().enumerate() {
            assert_eq!(call["number"], i + 1);
            assert_eq!(call["phase"], if i < 6 { "cold_start" } else { "search" });
            assert_eq!(call["number"], report.attempts[i]["number"]);
        }
        assert_eq!(report.calls[6]["round"], 1);
        assert_eq!(report.calls[6]["stage"], 1);
    }

    #[test]
    fn cold_start_respects_small_budgets_and_failures() {
        let mut session = FakeSession::new();
        session.context = json!({"task":{"id":"test"}, "topology":{}, "reject_all":true});
        let mut report = Report {
            model_call_limit: 2,
            ..Report::default()
        };
        assert!(matches!(
            cold_start::Designs::default()
                .run(&mut session, &Designer, None, &mut report)
                .unwrap(),
            cold_start::Outcome::BudgetExhausted
        ));
        assert!(report.calls.iter().all(|call| call["design"] == 1));
        assert_eq!(report.calls.len(), 2);
        assert_eq!(session.submissions, [0, 0]);
        let mut report = Report {
            model_call_limit: 5,
            ..Report::default()
        };
        assert!(matches!(
            cold_start::Designs::default()
                .run(&mut session, &Model(false), None, &mut report)
                .unwrap(),
            cold_start::Outcome::Unavailable
        ));
        assert_eq!(report.calls.len(), 1);
        assert_eq!(report.calls[0]["error"], "unavailable");
        assert!(report.attempts.is_empty());
    }

    struct Model(bool);
    impl ModelClient for Model {
        fn complete(&self, messages: &Value) -> Result<Reply, String> {
            if !self.0 {
                return Err("unavailable".into());
            }
            let data: Value =
                serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
            assert_eq!(data["reference_plans"][0]["source"], "seed-source");
            Ok(Reply {
                source: "{}".into(),
                usage: json!({"cost_usd":0.1}),
            })
        }
    }
    fn exercise(models: &[Option<&dyn ModelClient>], budget: usize) -> (FakeSession, Report) {
        let mut session = FakeSession::new();
        let mut report = Report {
            island_count: models.len(),
            rounds_per_stage: 2,
            model_call_limit: budget,
            ..Report::default()
        };
        let archive = session.archive();
        search(
            &mut session,
            models.iter().copied(),
            archive,
            None,
            &mut report,
        )
        .unwrap();
        (session, report)
    }
    #[test]
    fn partial_round_cannot_overspend_or_leak_source_into_call_log() {
        let (session, r) = exercise(&[Some(&Model(true)), Some(&Model(true))], 5);
        assert_eq!(session.submissions, [1, 2, 1, 2, 1]);
        assert_eq!(session.exchanges, 2);
        assert_eq!(r.calls.len(), 5);
        assert_eq!(r.stop_reason, "model_budget_exhausted");
        assert!(!json!(r.calls).to_string().contains("seed-source"));
        assert_eq!(r.attempts[4]["number"], 5);
    }
    #[test]
    fn failed_calls_are_charged_once_and_survivors_continue() {
        let (session, r) = exercise(&[Some(&Model(false)), Some(&Model(true)), None], 4);
        assert_eq!(session.submissions, [2, 2, 2]);
        assert_eq!(r.calls.len(), 4);
        assert_eq!(r.calls[0]["error"], "unavailable");
        assert_eq!(r.active_islands, [1, 2]);
    }
    #[test]
    fn early_stop_reasons_are_distinct() {
        let (_, r) = exercise(&[None], 8);
        assert_eq!(r.stop_reason, "model_credentials_unavailable");
        let (_, r) = exercise(&[Some(&Model(false))], 8);
        assert_eq!(r.stop_reason, "model_unavailable");
        assert_eq!(r.calls.len(), 1);
        let (_, r) = exercise(&[Some(&Model(true))], 8);
        assert_eq!(r.stop_reason, "empirical_convergence");
        assert_eq!(r.calls.len(), 4);
    }
}
