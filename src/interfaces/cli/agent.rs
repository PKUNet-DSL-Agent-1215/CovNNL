//! Adapt the kernel's verified archive to the Agent's limited view of a search.
use crate::search::{Progress, Session, Winner};
use covnnl_agent::{Evaluation, Plan, Report, Search};
use serde_json::{json, Value};
use std::sync::Arc;

fn plans(ranked: &[Arc<Winner>]) -> Vec<Plan> {
    ranked
        .iter()
        .map(|winner| Plan {
            candidate_id: winner.receipt.candidate_id.clone(),
            structure_id: winner.structure_id.clone(),
            plan_fingerprint: winner.receipt.plan_fingerprint.clone(),
            origin: winner.origin.clone(),
            makespan_ns: winner.makespan_ns,
            point: json!(winner.point),
            source: winner.execution_source.clone(),
            profile: winner.receipt.profile.clone(),
        })
        .collect()
}

impl Search for Session {
    fn context(&self) -> &Value {
        self.context()
    }
    fn fallback_source(&self) -> Option<&str> {
        self.fallback_source()
    }
    fn archive(&self) -> Vec<Plan> {
        plans(self.archive())
    }
    fn local(&mut self) -> Result<(), String> {
        self.local()
    }
    fn seed(&mut self, source: &str, origin: &str) -> Result<Value, String> {
        Ok(self.seed(source, origin))
    }
    fn fork(&mut self, island: usize) {
        self.fork(island);
    }
    fn propose(&mut self, island: usize, source: &str, origin: &str) -> Result<Evaluation, String> {
        let (attempt, fresh) = self.propose(island, source, origin)?;
        Ok(Evaluation {
            attempt,
            fresh,
            archive: plans(self.worker_archive(island)),
        })
    }
    fn exchange(&mut self) {
        self.exchange();
    }
}

impl From<Report> for Progress {
    fn from(report: Report) -> Self {
        Self {
            run_id: None,
            calls: report.calls,
            attempts: report.attempts,
            stages: report.stages,
            active_islands: report.active_islands,
            island_count: report.island_count,
            model_call_limit: report.model_call_limit,
            rounds_per_stage: report.rounds_per_stage,
            model_wait: report.model_wait,
        }
    }
}
