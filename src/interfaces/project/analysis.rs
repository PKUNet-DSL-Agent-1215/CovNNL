//! Inspect the bottlenecks or operation trace of a recorded simulation.
use super::{decode, runs::Lookup, session::Session, Tool};
use crate::{
    collective::{
        analyze_candidate,
        diagnosis::{plan_diff, render_summary, DiagnosedRun, ViewParams},
    },
    simulation::{simulate, simulate_summary, Model, Plan, SimulationRequest},
    tools::project_files,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::rc::Rc;

pub(super) const ANALYZE: Tool = Tool {
    name: "analyze",
    execute: Session::analyze,
};

#[derive(Deserialize)]
struct AnalysisInput {
    run_id: usize,
    view: Option<String>,
    other_run_id: Option<usize>,
    #[serde(flatten)]
    params: Map<String, Value>,
}

impl Session {
    fn analyze(&mut self, input: Value) -> Result<Value, String> {
        let spec: AnalysisInput = decode(&input)?;
        let view = spec.view.as_deref().unwrap_or(if self.task.is_some() {
            "summary"
        } else {
            "path"
        });
        if self.task.is_none() && !matches!(view, "path" | "chains" | "links" | "whatif" | "ops") {
            return Err("manual plans support path, chains, links, whatif, and ops".into());
        }
        let params = decode::<ViewParams>(&Value::Object(spec.params))?;
        let run = self.diagnosed_run(spec.run_id)?;
        if view == "diff" {
            let other_id = spec.other_run_id.ok_or("diff 需要 other_run_id。")?;
            let other = self.diagnosed_run(other_id)?;
            let fingerprint = |run_id| {
                self.lookup(Lookup { run_id })?.result["evaluation"]["plan_fingerprint"]
                    .as_str()
                    .ok_or_else(|| "diff 需要两条算法评估记录。".to_owned())
            };
            return Ok(plan_diff::compare(
                &run,
                &other,
                fingerprint(spec.run_id)?,
                fingerprint(other_id)?,
            ));
        }
        if view == "compare" {
            let other_id = spec.other_run_id.ok_or("compare requires other_run_id")?;
            let other = self.diagnosed_run(other_id)?;
            let comparable = |id, run: &DiagnosedRun| {
                let summary = &run.summary;
                json!({
                    "run_id": id, "makespan_ns": summary.analysis.makespan_ns,
                    "waterfall": summary.waterfall, "critical_path": summary.analysis.critical_path,
                    "metrics": summary.metrics, "findings": &summary.findings[..summary.findings.len().min(3)]
                })
            };
            let delta =
                other.summary.analysis.makespan_ns as f64 - run.summary.analysis.makespan_ns as f64;
            return Ok(
                json!({"left": comparable(spec.run_id, &run), "right": comparable(other_id, &other), "delta_ns": delta}),
            );
        }
        let mut result = run.view(view, &params)?;
        if view == "summary" {
            let evaluated = self.lookup(Lookup {
                run_id: spec.run_id,
            })?;
            let text = evaluated.result["text"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| render_summary(&run.summary, &format!("#{} 候选", spec.run_id)));
            result["text"] = json!(text.trim_end());
        }
        Ok(result)
    }

    pub(super) fn diagnosed_run(&mut self, run_id: usize) -> Result<Rc<DiagnosedRun>, String> {
        let run = self.lookup(Lookup { run_id })?;
        let candidate = run.candidate_id().map(str::to_owned);
        let manual = (run.kind == "simulate").then(|| run.request.clone());
        let key = candidate.clone().unwrap_or_else(|| format!("#{run_id}"));
        if let Some(cached) = self.get_diagnosis(&key) {
            return Ok(cached);
        }
        let run = if let Some(candidate) = candidate {
            analyze_candidate(&candidate, &self.cache, self.model)?
        } else if let Some(mut request) = manual {
            let (plan, model) = self.simulation_input(&mut request)?;
            let report = simulate(&self.network, &plan, model)?;
            DiagnosedRun::manual(report, &plan)?
        } else {
            return Err("analyze expects the run_id of an evaluate or simulate run".into());
        };
        let diagnosis = Rc::new(run);
        self.cache_diagnosis(key, Rc::clone(&diagnosis));
        Ok(diagnosis)
    }
}

pub(super) const SIMULATE: Tool = Tool {
    name: "simulate",
    execute: Session::simulate,
};

#[derive(Deserialize)]
#[serde(untagged)]
enum PlanInput {
    Name(String),
    Inline(Plan),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SimulationInput {
    plan: Option<PlanInput>,
    algorithm: Option<String>,
    message_bytes: Option<u64>,
    model: Option<Model>,
}

impl Session {
    fn simulate(&mut self, mut input: Value) -> Result<Value, String> {
        let (plan, model) = self.simulation_input(&mut input)?;
        let score = simulate_summary(&self.network, &plan, model)?;
        Ok(self.record(SIMULATE.name, input, json!(score)))
    }

    fn simulation_input(&self, input: &mut Value) -> Result<(Plan, Model), String> {
        let mut spec: SimulationInput = decode(input)?;
        if spec.plan.is_none() && spec.algorithm.is_none() {
            if let Some(name) = self.default_plan.as_deref() {
                spec.plan = Some(PlanInput::Name(name.to_owned()));
                input["plan"] = json!(name);
            }
        }
        let model = spec.model.unwrap_or(self.model);
        let plan = match spec.plan {
            Some(PlanInput::Name(name)) => {
                if spec.algorithm.is_some() || spec.message_bytes.is_some() {
                    return Err("a named plan accepts only plan and model".into());
                }
                project_files::read_json::<Plan>(self.catalog.plan_path(&name)?)?
            }
            plan => SimulationRequest::resolve_plan(
                &self.network,
                if let Some(PlanInput::Inline(plan)) = plan {
                    Some(plan)
                } else {
                    None
                },
                spec.algorithm.as_deref(),
                spec.message_bytes,
            )?,
        };
        Ok((plan, model))
    }
}
