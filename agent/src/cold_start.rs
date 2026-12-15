//! Build the shared archive serially. Every design sees the preceding evaluations.
use crate::{Report, Search, client::ModelClient, prompt};
use serde_json::{Value, json};
use std::time::Instant;

const DESIGN_COUNT: usize = 5;

// Only allow known labels into logs. An invalid model reply may contain arbitrary text.
fn family(doc: &Value) -> &'static str {
    match doc["strategy"].as_str() {
        Some("direct") => "direct",
        Some("tree") => "tree",
        Some("reuse") => "reuse",
        Some("ring") => "ring",
        Some("two_shot") => "two_shot",
        _ if doc["format"] == "collective-ir/v2" => "custom_ir",
        _ => "invalid",
    }
}

pub(super) enum Outcome {
    Ready,
    Unavailable,
    TargetReached,
    BudgetExhausted,
}

#[derive(Default)]
pub(super) struct Designs {
    verified: Vec<Value>,
    rejected: Option<Value>,
}

impl Designs {
    pub(super) fn run(
        &mut self,
        session: &mut impl Search,
        model: &dyn ModelClient,
        target: Option<u64>,
        report: &mut Report,
    ) -> Result<Outcome, String> {
        tracing::info!(target: "covnnl::run", model = model.name(), designs = DESIGN_COUNT,
        verified = self.verified.len(), "冷启动开始");
        while self.verified.len() < DESIGN_COUNT {
            if report.calls.len() >= report.model_call_limit {
                tracing::warn!(target: "covnnl::run", verified = self.verified.len(),
                designs = DESIGN_COUNT, "调用预算已用完，冷启动未完成");
                return Ok(Outcome::BudgetExhausted);
            }
            let number = report.calls.len() + 1;
            let design = self.verified.len() + 1;
            let messages = prompt::cold_start(
                session.context(),
                &self.verified,
                self.rejected.as_ref(),
                DESIGN_COUNT,
            );
            let mut call = json!({
                "number": number, "phase":"cold_start", "design":design,
                "model":model.name(), "best_before_ns":session.archive().first().map(|p|p.makespan_ns),
                "input_tokens":null, "output_tokens":null, "cost_usd":null
            });
            if self.rejected.is_some() {
                tracing::info!(target: "covnnl::call", number, design, "请求重写初始 DSL");
            } else {
                tracing::info!(target: "covnnl::call", number, design, "请求初始 DSL");
            }
            let sent = Instant::now();
            let result = model.complete(&messages);
            let elapsed = sent.elapsed();
            report.model_wait += elapsed;
            let latency_ms = elapsed.as_millis() as u64;
            call["latency_ms"] = json!(latency_ms);
            let reply = match result {
                Ok(reply) => reply,
                Err(error) => {
                    tracing::warn!(target: "covnnl::call", number, latency_ms,
                    error = error.as_str(), "冷启动请求失败，停用该配置");
                    call["error"] = json!(error);
                    report.calls.push(call);
                    return Ok(Outcome::Unavailable);
                }
            };
            tracing::debug!(target: "covnnl::call", number, latency_ms,
            input_tokens = reply.usage["input_tokens"].as_u64(),
            output_tokens = reply.usage["output_tokens"].as_u64(),
            cost_usd = reply.usage["cost_usd"].as_f64(), "冷启动模型返回");
            if let Value::Object(usage) = reply.usage {
                call.as_object_mut().unwrap().extend(usage);
            }
            let origin = format!("cold_start:{number}");
            let (mut attempt, document) = match prompt::candidate(&reply.source) {
                Ok(source) => (
                    session.seed(source, &origin)?,
                    serde_json::from_str::<Value>(source).unwrap_or_default(),
                ),
                Err(detail) => (
                    json!({"origin":origin,"correct":false,"detail":detail}),
                    Value::Null,
                ),
            };
            let strategy = family(&document);
            let archive = session.archive();
            let best_ns = archive.first().map(|p| p.makespan_ns);
            let verified = attempt["cold_verified"] == true;
            let outcome = if !verified {
                "rejected"
            } else if archive
                .iter()
                .any(|p| p.origin == origin && p.candidate_id == attempt["candidate_id"])
            {
                "ranked"
            } else {
                "not_ranked"
            };
            // Feed back the design and measurements, never the entire provider response.
            let mut feedback = json!({
                "number": number, "design":design, "strategy":strategy, "outcome":outcome,
                "structure_id":attempt["structure_id"], "makespan_ns":attempt["makespan_ns"],
                "point":attempt["point"], "verified":verified,
                "detail":attempt["detail"].as_str().map(|s|s.chars().take(240).collect::<String>())
            });
            if attempt["structure_id"].is_string() {
                // Keep large explicit IRs from filling the next request's context.
                if reply.source.len() <= 4096 {
                    feedback["schedule"] = document;
                } else if let Some(stages) = document["stages"].as_object() {
                    feedback["stage_count"] = json!(stages.len());
                    feedback["stage_sample"] = stages
                        .values()
                        .take(8)
                        .map(|stage| {
                            json!({
                                "op": stage["op"], "chunks": stage["chunks"],
                                "transfers": stage["transfers"].as_array().map(Vec::len),
                                "events": stage["events"].as_array().map(Vec::len),
                            })
                        })
                        .collect();
                }
            }
            // Keep the accepted designs and only the most recent failed draft.
            if verified {
                self.verified.push(feedback);
                self.rejected = None;
            } else {
                self.rejected = Some(feedback);
            }
            tracing::info!(target: "covnnl::attempt", number, design, strategy, outcome, latency_ms,
            points = attempt["points_tested"].as_u64().unwrap_or(0),
            candidate_ns = attempt["makespan_ns"].as_u64(),
            verified = self.verified.len(), ranked = archive.len(), best_ns, "初始 DSL 评估");
            for key in ["number", "phase", "design"] {
                attempt[key] = call[key].clone();
            }
            attempt["proposal"] = Value::String(reply.source);
            attempt["outcome"] = json!(outcome);
            attempt["strategy"] = json!(strategy);
            report.attempts.push(attempt);
            call["best_ns"] = json!(best_ns);
            report.calls.push(call);
            if target.is_some_and(|limit| best_ns.is_some_and(|t| t <= limit)) {
                return Ok(Outcome::TargetReached);
            }
        }
        Ok(Outcome::Ready)
    }
}
