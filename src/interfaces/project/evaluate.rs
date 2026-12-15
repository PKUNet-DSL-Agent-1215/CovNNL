//! Evaluate a named algorithm or a draft in the current project.
use super::{decode, runs::Lookup, session::Session, Tool};
use crate::{
    collective::{
        self,
        diagnosis::{
            number,
            plan_diff::{self, Intent},
            render_summary,
        },
        Candidate,
    },
    simulation::RunSummary,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashSet, path::PathBuf, rc::Rc};

pub(super) const EVALUATE: Tool = Tool {
    name: "evaluate",
    execute: Session::evaluate,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EvaluationInput {
    algorithm: Option<String>,
    source: Option<String>,
    params: Option<Parameters>,
    candidate_id: Option<String>,
    parent_run_id: Option<usize>,
    target: Option<String>,
    hypothesis: Option<String>,
    intent: Option<Intent>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameters {
    chunks_per_rank: Option<Chunks>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Chunks {
    Single(usize),
    Batch(Vec<usize>),
}

impl Session {
    fn evaluate(&mut self, mut input: Value) -> Result<Value, String> {
        let spec: EvaluationInput = decode(&input)?;
        if spec
            .hypothesis
            .as_ref()
            .is_some_and(|s| s.chars().count() > 300)
        {
            return Err("hypothesis can contain up to 300 characters".into());
        }
        let parent = spec
            .parent_run_id
            .or(self.best_run_id)
            .map(|run_id| self.lookup(Lookup { run_id }))
            .transpose()?;
        let parent_chunks = spec.parent_run_id.and_then(|_| {
            parent?.result["evaluation"]["chunks_per_rank"]
                .as_u64()
                .map(|chunks| chunks as usize)
        });
        let parent_id = parent.and_then(|run| run.result["run_id"].as_u64());
        let target = spec.target.as_deref();
        let parent_score = parent
            .map(|run| {
                let makespan = run
                    .makespan()
                    .ok_or("parent_run_id must name a candidate evaluation")?;
                if run.candidate_id().is_none() {
                    return Err("parent_run_id must name a candidate evaluation");
                }
                Ok((makespan, &run.result["diagnosis"]))
            })
            .transpose()?;
        let kind = find_target(
            parent_score.map(|(_, diagnosis)| diagnosis),
            target,
            self.best_run_id,
        )?;
        let parent_metrics =
            parent_score.map(|(time, diagnosis)| (time, diagnosis["metrics"].clone()));
        input["parent_run_id"] = json!(parent_id);
        if let Some(id) = spec.candidate_id {
            if spec.algorithm.is_some() || spec.source.is_some() || spec.params.is_some() {
                return Err(
                    "supply a candidate_id or an algorithm with optional source and params".into(),
                );
            }
            if !self.runs.iter().any(|run| run.candidate_id() == Some(&id)) {
                return Err("use a candidate_id evaluated in this session".into());
            }
            let candidate = Candidate::load(&id, &self.cache)?;
            return self.score(
                candidate,
                input,
                parent_metrics.as_ref(),
                kind.as_deref(),
                spec.intent.as_ref(),
            );
        }
        let name = spec.algorithm.as_deref().ok_or("expected algorithm name")?;
        let chunks = spec.params.and_then(|params| params.chunks_per_rank);
        if let Some(Chunks::Batch(values)) = &chunks {
            if !(1..=4).contains(&values.len())
                || values.iter().collect::<HashSet<_>>().len() != values.len()
            {
                return Err(
                    "chunks_per_rank accepts one to four distinct chunk counts in a batch".into(),
                );
            }
        }
        if let Some(source) = spec.source {
            self.save_draft(name, &source)?;
            input
                .as_object_mut()
                .expect("a decoded request is an object")
                .remove("source");
        }
        let compile = |session: &Self, count| {
            session
                .task
                .as_ref()
                .expect("evaluation tools have a Task")
                .compile(&session.catalog, name, count, &session.cache)
        };
        match chunks {
            Some(Chunks::Batch(values)) => {
                let mut runs = Vec::with_capacity(values.len());
                let mut text = Vec::with_capacity(values.len() + 1);
                let mut best = None::<Value>;
                let mut first_race = None;
                for count in values {
                    input["params"] = json!({"chunks_per_rank": count});
                    let result = compile(self, Some(count)).and_then(|candidate| {
                        self.score(
                            candidate,
                            input.clone(),
                            parent_metrics.as_ref(),
                            kind.as_deref(),
                            spec.intent.as_ref(),
                        )
                    });
                    match result {
                        Ok(result) => {
                            let raced = result["data_race"] == true;
                            if raced && first_race.is_none() {
                                first_race = result["text"]
                                    .as_str()
                                    .and_then(|text| text.lines().next())
                                    .map(str::to_owned);
                            }
                            text.push(format!(
                                "#{} · {count} 块/卡 · {} ns · {}",
                                result["run_id"],
                                number(result["makespan_ns"].as_u64().unwrap_or_default()),
                                if raced {
                                    "数据竞争"
                                } else {
                                    result["verification"]["data_check"]
                                        .as_str()
                                        .unwrap_or("未验证")
                                }
                            ));
                            runs.push(json!({
                                "run_id": result["run_id"], "evaluation": result["evaluation"],
                                "makespan_ns": result["makespan_ns"], "verification": result["verification"],
                                "duplicate_of": result["duplicate_of"], "comparison": result["comparison"],
                                "data_race": result["data_race"],
                                "intent_check": result["intent_check"],
                                "port_issue_x2_ns": result["port_issue_x2_ns"],
                            }));
                            let verified = result["verification"]["data_check"].as_str();
                            if !raced
                                && !matches!(verified, Some("mismatch" | "error"))
                                && best.as_ref().is_none_or(|old| {
                                    result["makespan_ns"].as_u64() < old["makespan_ns"].as_u64()
                                })
                            {
                                best = Some(result);
                            }
                        }
                        Err(error) => {
                            let reason = error.lines().last().unwrap_or(&error);
                            text.push(format!("{count} 块/卡 · {reason}"));
                            runs.push(json!({"chunks_per_rank": count, "error": error}));
                        }
                    }
                }
                if let Some(summary) = best.as_ref().and_then(|r| r["text"].as_str()) {
                    text.push(summary.trim_end().to_owned());
                }
                if let Some(race) = first_race {
                    text.insert(0, race);
                }
                Ok(json!({"runs": runs, "best": best, "text": text.join("\n")}))
            }
            other => {
                let count = match other {
                    Some(Chunks::Single(n)) => Some(n),
                    _ => parent_chunks,
                };
                let candidate = compile(self, count)?;
                self.score(
                    candidate,
                    input,
                    parent_metrics.as_ref(),
                    kind.as_deref(),
                    spec.intent.as_ref(),
                )
            }
        }
    }

    fn score(
        &mut self,
        candidate: Candidate,
        input: Value,
        parent_metrics: Option<&(u64, Value)>,
        kind: Option<&str>,
        intent: Option<&Intent>,
    ) -> Result<Value, String> {
        self.outputs
            .protect(
                &candidate
                    .input_files
                    .iter()
                    .map(PathBuf::as_path)
                    .collect::<Vec<_>>(),
            )
            .map_err(|error| error.to_string())?;
        let info = &candidate.evaluation;
        let cached = self.get_diagnosis(&info.candidate_id);
        let diagnosis = match cached {
            Some(report) => report,
            None => Rc::new(candidate.analyze(self.model)?),
        };
        let score = RunSummary::from(&diagnosis.report);
        let summary = &diagnosis.summary;
        let mut result = json!(score);
        result["evaluation"] = json!(info);
        result["parent_run_id"] = input["parent_run_id"].clone();
        result["target"] = input["target"].clone();
        result["hypothesis"] = input["hypothesis"].clone();
        let race = summary.races.as_ref().filter(|races| races.total != 0);
        result["data_race"] = json!(race.is_some());
        if let Some(time) = summary.sensitivity.port_issue_x2_ns {
            result["port_issue_x2_ns"] = json!(time);
        }
        result["bounds_ratio"] = json!(summary.bounds.as_ref().and_then(|b| b.ratio));
        result["reference_ns"] = json!(summary.bounds.as_ref().and_then(|b| b.reference_ns));
        let duplicate = self
            .runs
            .iter()
            .find(|run| {
                run.result["evaluation"]["plan_fingerprint"].as_str()
                    == Some(info.plan_fingerprint.as_str())
            })
            .and_then(|run| run.result["run_id"].as_u64());
        if let Some(duplicate) = duplicate {
            result["duplicate_of"] = json!(duplicate);
        }
        if let Some((parent_time, parent_metrics)) = parent_metrics {
            result["comparison"] = compare(
                *parent_time,
                parent_metrics,
                score.makespan_ns,
                &json!(summary.metrics),
                kind,
                summary.findings.first().map(|finding| json!(finding)),
            );
        }
        let trial_id = self.runs.len() + 1;
        let verify_new_best = race.is_none()
            && self.optimize
            && self
                .best_score()
                .is_none_or(|best| score.makespan_ns < best);
        let mut header = format!(
            "#{trial_id} {} · {} 块/卡 · {} ns",
            info.algorithm,
            info.chunks_per_rank,
            number(score.makespan_ns)
        );
        if let Some(delta) = result["comparison"].as_object() {
            let delta_ns = delta["delta_ns"].as_i64().unwrap_or_default();
            let sign = if delta_ns < 0 { '-' } else { '+' };
            let change = number(delta_ns.unsigned_abs());
            let pct = result["comparison"]["delta_percent"]
                .as_f64()
                .unwrap_or_default();
            let verdict = delta["conclusion"].as_str().unwrap_or_default();
            header.push_str(&format!(
                " · 父 #{}，Δ {sign}{change} ns（{pct:+.1}%），{verdict}",
                result["parent_run_id"]
            ));
            if let Some(metric) = delta["target_metric"].as_object() {
                let name = metric["name"].as_str().unwrap_or_default();
                let before = metric["parent"].as_f64().unwrap_or_default();
                let after = metric["child"].as_f64().unwrap_or_default();
                let values = if name == "used_link_ratio" {
                    format!("{:.1}% → {:.1}%", before * 100.0, after * 100.0)
                } else {
                    format!("{} → {} ns", number(before as u64), number(after as u64))
                };
                header.push_str(&format!(
                    " · {} {name} {values}",
                    result["target"].as_str().unwrap_or_default()
                ));
            }
        }
        if let (Some(intent), Some(parent)) = (intent, input["parent_run_id"].as_u64()) {
            let parent = self.diagnosed_run(parent as usize)?;
            let checked = plan_diff::check(&parent, &diagnosis, intent)?;
            header.push('\n');
            header.push_str(checked["text"].as_str().expect("an intent result has text"));
            result["intent_check"] = checked;
        }
        let recorded = race
            .is_none()
            .then(|| self.verification_for(&info.candidate_id))
            .flatten()
            .cloned();
        let automatic = if verify_new_best && recorded.is_none() {
            Some(match candidate.verify(self.model) {
                Ok(checked) => json!(checked),
                Err(issue) => {
                    json!({"candidate_id": info.candidate_id, "data_check": "error", "issue": issue})
                }
            })
        } else {
            None
        };
        if let Some(checked) = automatic.as_ref().or(recorded.as_ref()) {
            let mut checked = checked.clone();
            if automatic.is_some() {
                checked["run_id"] = json!(trial_id + 1);
            }
            if checked["data_check"] == "sampled_match" {
                header.push_str(if verify_new_best {
                    " · 新的最优，抽样验证通过"
                } else {
                    " · 抽样验证通过"
                });
            } else {
                let issue = checked["issue"].as_str().unwrap_or("未获取验证结果");
                let mut rejection = format!("候选无效 · 抽样验证失败（{issue}）");
                if summary
                    .dataflow
                    .as_ref()
                    .is_some_and(|flow| !flow.early_accesses.is_empty())
                {
                    rejection.push_str(&format!(
                        "\n疑似提前访问缓冲区。核对跨线程块的写入和读取顺序，细看 analyze {}",
                        json!({"run_id": trial_id, "view": "dependencies"})
                    ));
                }
                header = format!("{header}\n{rejection}");
            }
            result["verification"] = checked;
        }
        let mut text = render_summary(summary, &header);
        if let Some(id) = duplicate.filter(|_| race.is_none()) {
            text.insert_str(
                0,
                &format!("执行计划与 #{id} 完全相同，本次修改没有改变执行\n"),
            );
        }
        result["text"] = json!(text.trim_end());
        result["diagnosis"] = json!(summary);
        let result = self.record(EVALUATE.name, input, result);
        if let Some(checked) = automatic {
            self.record(VERIFY.name, json!({"run_id": trial_id}), checked);
        }
        if verify_new_best && result["verification"]["data_check"] == "sampled_match" {
            self.best_run_id = Some(trial_id);
            self.stagnant = 0;
        } else if self.optimize {
            self.stagnant += 1;
        }
        self.cache_diagnosis(info.candidate_id.clone(), diagnosis);
        Ok(result)
    }
}

pub(super) fn find_target(
    parent: Option<&Value>,
    target: Option<&str>,
    default_parent: Option<usize>,
) -> Result<Option<String>, String> {
    let Some(target) = target.filter(|target| *target != "explore") else {
        return Ok(None);
    };
    let findings = parent
        .and_then(|diagnosis| diagnosis["findings"].as_array())
        .into_iter()
        .flatten();
    if let Some(kind) = findings
        .clone()
        .find(|finding| finding["id"] == target)
        .or_else(|| findings.clone().find(|finding| finding["key"] == target))
        .or_else(|| {
            let mut same_kind = findings.clone().filter(|finding| finding["kind"] == target);
            same_kind.next().filter(|_| same_kind.next().is_none())
        })
        .and_then(|finding| finding["kind"].as_str())
    {
        return Ok(Some(kind.into()));
    }
    let choices = findings
        .filter_map(|finding| {
            Some(format!(
                "{} ({})",
                finding["id"].as_str()?,
                finding["key"].as_str()?
            ))
        })
        .chain(std::iter::once("explore".to_owned()))
        .collect::<Vec<_>>()
        .join(", ");
    let current = default_parent.map_or_else(|| "，尚无已验证最优".into(), |id| format!(" #{id}"));
    Err(format!(
        "unknown target {target:?}; available targets: {choices}\n发现编号属于 parent_run_id 指定的运行（默认是当前最优{current}）。"
    ))
}

fn compare(
    parent: u64,
    old: &Value,
    child: u64,
    new: &Value,
    kind: Option<&str>,
    child_f1: Option<Value>,
) -> Value {
    let delta = i128::from(child) - i128::from(parent);
    let faster = delta < 0 && delta * 100 <= -i128::from(parent);
    let metric = match kind {
        Some("contention") => Some(("contention_ns", false)),
        Some("link_hotspot") => Some(("hotspot_busy_ns", false)),
        Some("over_serialization") => Some(("over_serialization_ns", false)),
        Some("dataflow_excess") => Some(("dataflow_excess_ns", false)),
        Some("topology_idle") => Some(("used_link_ratio", true)),
        _ => None,
    };
    let change = metric
        .and_then(|(name, rise)| Some((name, old[name].as_f64()?, new[name].as_f64()?, rise)));
    let hit = change.is_some_and(|(_, old, new, rise)| {
        if rise {
            new - old + 1e-12 >= 0.05
        } else {
            new < old && old - new >= parent as f64 * 0.01
        }
    });
    let conclusion = if kind.is_none() {
        "explore"
    } else {
        match (faster, hit) {
            (true, true) => "hit",
            (true, false) => "faster_elsewhere",
            (false, true) => "shifted",
            (false, false) => "miss",
        }
    };
    let delta_percent = (parent > 0).then(|| 100.0 * delta as f64 / parent as f64);
    json!({
        "delta_ns": delta as i64, "delta_percent": delta_percent, "conclusion": conclusion,
        "target_metric": change.map(|(name, old, new, _)| json!({"name": name, "parent": old, "child": new, "delta": new - old})),
        "new_first_finding": (conclusion == "shifted").then_some(child_f1).flatten()
    })
}

pub(super) const VERIFY: Tool = Tool {
    name: "verify",
    execute: Session::verify,
};

impl Session {
    fn verify(&mut self, input: Value) -> Result<Value, String> {
        let request: Lookup = decode(&input)?;
        let run_id = request.run_id;
        let run = self.lookup(request)?;
        if run.result["data_race"] == true {
            return Err(format!("候选已有数据竞争。可用 analyze {{\"run_id\":{run_id},\"view\":\"races\"}} 查看冲突。"));
        }
        let id = run
            .candidate_id()
            .ok_or("verify expects the run_id of a candidate evaluation")?;
        let checked = collective::verify_candidate(id, &self.cache, self.model)?;
        if checked.data_check == "sampled_match"
            && run
                .makespan()
                .is_some_and(|score| self.best_score().is_none_or(|best| score < best))
        {
            self.best_run_id = Some(run_id);
            self.stagnant = 0;
        }
        Ok(self.record(VERIFY.name, json!({"run_id": run_id}), json!(checked)))
    }
}
