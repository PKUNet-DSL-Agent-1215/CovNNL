//! Check a candidate against the full task without creating a score.
use super::{decode, evaluate::find_target, runs::Lookup, session::Session, Tool};
use crate::collective::{
    diagnosis::plan_diff::{self, Intent},
    Algorithm,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{fmt::Write, rc::Rc};

pub(super) const CHECK: Tool = Tool {
    name: "check",
    execute: Session::check_algorithm,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    algorithm: String,
    parent_run_id: Option<usize>,
    target: Option<String>,
    intent: Option<Intent>,
}

const STAGES: [(&str, &str); 3] = [
    ("static", "静态检查"),
    ("task", "完整任务校验"),
    ("intent", "改动意图"),
];

#[derive(Serialize)]
struct Step {
    name: &'static str,
    status: &'static str,
    detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    line: Option<usize>,
}

fn step(
    stage: usize,
    status: &'static str,
    detail: impl Into<String>,
    line: Option<usize>,
) -> Step {
    Step {
        name: STAGES[stage].0,
        status,
        detail: detail.into(),
        line,
    }
}

fn compile_step(stage: usize, status: &'static str, error: &str) -> Step {
    let line = error
        .rsplit_once("第 ")
        .or_else(|| error.rsplit_once(", line "))
        .and_then(|(_, tail)| {
            tail.split(|c: char| !c.is_ascii_digit())
                .next()?
                .parse()
                .ok()
        });
    step(stage, status, error.lines().last().unwrap_or(error), line)
}

fn finish(
    mut steps: Vec<Step>,
    algorithm: &str,
    evaluation: Value,
    intent: Option<Value>,
) -> Value {
    while steps.len() < STAGES.len() {
        steps.push(step(steps.len(), "skipped", "等待前一步完成。", None));
    }
    let status = |step: &Step| match step.status {
        "passed" => "通过",
        "failed" => "失败",
        _ => "跳过",
    };
    let mut text = String::new();
    for ((_, label), step) in STAGES.iter().zip(&steps) {
        let _ = writeln!(text, "{label} · {} · {}", status(step), step.detail);
    }
    let next = if let Some(failure) = steps.iter().find(|step| step.status == "failed") {
        let mut view = json!({"name": algorithm});
        if let Some(line) = failure.line {
            view["start_line"] = json!(line.saturating_sub(4).max(1));
            view["end_line"] = json!(line + 4);
        }
        let _ = writeln!(text, "按反例修改后再检查。可调用 view_algorithm {view}");
        json!({"tool": "view_algorithm", "arguments": view, "advice": failure.detail})
    } else {
        let _ = writeln!(text, "可以调用 evaluate {evaluation}");
        json!({"tool": "evaluate", "arguments": evaluation})
    };
    json!({"steps": steps, "next": next, "intent_check": intent, "text": text.trim_end()})
}

impl Session {
    fn check_algorithm(&mut self, input: Value) -> Result<Value, String> {
        let spec: Input = decode(&input)?;
        let algorithm = &spec.algorithm;
        let parent_id = spec.parent_run_id.or(self.best_run_id);
        let parent = parent_id
            .map(|run_id| self.lookup(Lookup { run_id }))
            .transpose()?;
        if parent.is_some_and(|run| run.candidate_id().is_none()) {
            return Err("parent_run_id 需要指向算法评估。".into());
        }
        let previous = parent.map(|run| &run.result["diagnosis"]);
        find_target(previous, spec.target.as_deref(), self.best_run_id)?;
        let target = spec
            .target
            .as_deref()
            .or_else(|| previous.and_then(|result| result["findings"][0]["key"].as_str()))
            .unwrap_or("explore");
        let chunks = parent
            .and_then(|run| run.result["evaluation"]["chunks_per_rank"].as_u64())
            .map(|n| n as usize);
        let mut evaluate = json!({"algorithm": algorithm, "target": target});
        if let Some(parent) = parent_id {
            evaluate["parent_run_id"] = json!(parent);
        }
        if spec.intent.is_some() {
            evaluate["intent"] = input["intent"].clone();
        }
        let source = self.algorithm_source(algorithm)?;
        if let Err((line, detail)) = Algorithm::parse(&source) {
            return Ok(finish(
                vec![step(0, "failed", detail, line)],
                algorithm,
                evaluate,
                None,
            ));
        }
        let mut steps = vec![step(0, "passed", "JSON 调度格式有效。", None)];
        let bound = self.task.as_ref().expect("check is a task tool");
        let full = bound.compile(&self.catalog, algorithm, chunks, &self.cache);
        let analyzed = full.and_then(|candidate| {
            let key = &candidate.evaluation.candidate_id;
            if let Some(diagnosis) = self.get_diagnosis(key) {
                return Ok(diagnosis);
            }
            let diagnosis = Rc::new(candidate.analyze(self.model)?);
            self.cache_diagnosis(key.clone(), Rc::clone(&diagnosis));
            Ok(diagnosis)
        });
        let diagnosis = match analyzed {
            Ok(diagnosis) => diagnosis,
            Err(error) => {
                steps.push(compile_step(1, "failed", &error));
                return Ok(finish(steps, algorithm, evaluate, None));
            }
        };
        steps.push(step(
            1,
            "passed",
            "完整任务的区间数据来源和读写依赖通过验证。",
            None,
        ));
        let intent = match (spec.intent.as_ref(), parent_id) {
            (Some(intent), Some(parent)) => {
                let parent = self.diagnosed_run(parent)?;
                let result = plan_diff::check(&parent, &diagnosis, intent)?;
                let status = if result["status"] == "intent_realized" {
                    "passed"
                } else {
                    "failed"
                };
                let line = result["example"]["first_use"]["line"]
                    .as_u64()
                    .or_else(|| result["example"]["moved"]["line"].as_u64())
                    .map(|n| n as usize);
                steps.push(step(
                    2,
                    status,
                    result["text"].as_str().expect("intent text"),
                    line,
                ));
                Some(result)
            }
            (Some(_), None) => {
                steps.push(step(
                    2,
                    "failed",
                    "先评估父候选，再对照声明的阶段移动。",
                    None,
                ));
                None
            }
            (None, _) => {
                steps.push(step(2, "passed", "可带 intent 对照阶段移动。", None));
                None
            }
        };
        Ok(finish(steps, algorithm, evaluate, intent))
    }
}
