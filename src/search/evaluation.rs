//! Measure parameter points, reject duplicate proposals and verify the selected trial.

use super::{
    archive::{Pool, Receipt, Winner},
    parameters::{Boundaries, Point, Space},
    Session,
};
use crate::{
    collective::{Candidate, Evaluation, Verification},
    simulation::simulate_summary,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Local,
    ColdStart,
    Island,
}

/// Keep only the measured result and the inputs needed to reproduce it.
struct Trial {
    makespan_ns: u64,
    evaluation: Evaluation,
    point: Point,
    execution: String,
    boundaries: Boundaries,
}

impl Session {
    pub(super) fn record(
        &self,
        pool: &mut Pool,
        space: Space,
        source: &str,
        origin: &str,
        phase: Phase,
    ) -> (Value, bool) {
        let mut row = json!({"origin": origin, "structure_id": space.structure_id, "sketch_id": space.sketch_id,
            "source_sha256": format!("{:x}", Sha256::digest(source.as_bytes()))});
        // Every initial DSL needs its own verification, even on a warm archive.
        if phase == Phase::Island && pool.sketches.contains(&space.sketch_id) {
            row["rejected_duplicate"] = json!(true);
            row["detail"] = json!("调度和搜索空间已评估。可调整策略、分波大小或执行图。");
            return (row, false);
        }
        if phase != Phase::Local {
            row["domain_revision"] = json!(pool.structures.contains(&space.structure_id));
        }
        pool.structures.insert(space.structure_id.clone());
        pool.sketches.insert(space.sketch_id.clone());
        match self.measure(space, source, origin, pool, &mut row, phase == Phase::Local) {
            Ok(Some(winner)) => {
                let fresh = pool.add(Arc::new(winner));
                (row, fresh)
            }
            Ok(None) => (row, false),
            Err(detail) => {
                row["correct"] = json!(false);
                row["cold_verified"] = json!(false);
                row["detail"] = json!(detail);
                (row, false)
            }
        }
    }

    fn measure(
        &self,
        space: Space,
        source: &str,
        origin: &str,
        pool: &Pool,
        row: &mut Value,
        local: bool,
    ) -> Result<Option<Winner>, String> {
        let mut trials = Vec::new();
        let mut best: Option<Trial> = None;
        let fallback: [usize; 1] = [self.bound.task.ranks.len()];
        let chunks = self
            .bound
            .task
            .allowed_chunks_per_rank
            .as_deref()
            .unwrap_or(&fallback);
        let coverage = space.scan(chunks, self.options.budget, |point, boundaries| {
            let code = space.bind(source, &point)?;
            match self.score_draft(&code, &point, &self.cache) {
                Ok((ns, candidate)) => {
                    let evaluation = candidate.evaluation;
                    trials.push(json!({
                        "params": point.params, "chunks_per_rank": point.chunks,
                        "makespan_ns": ns, "plan_fingerprint": evaluation.plan_fingerprint,
                        "data_race": false, "verification": "not_run"
                    }));
                    if best.as_ref().is_none_or(|trial| ns < trial.makespan_ns) {
                        best = Some(Trial {
                            makespan_ns: ns,
                            evaluation,
                            point,
                            execution: code,
                            boundaries,
                        });
                    }
                }
                Err(error) => trials.push(json!({
                    "params": point.params, "chunks_per_rank": point.chunks, "error": error
                })),
            }
            Ok(())
        });
        row["points_tested"] = json!(trials.len());
        if !local {
            row["trials"] = json!(trials);
        }
        let coverage = coverage?;
        let failures = trials.iter().filter(|t| t.get("error").is_some()).count();
        let boundaries = best
            .as_ref()
            .map(|trial| trial.boundaries.clone())
            .unwrap_or_default();
        let exhaustive = coverage.evaluated == coverage.size;
        let profile = json!({
            "space_size": coverage.size, "budget": self.options.budget,
            "evaluated": coverage.evaluated, "exhaustive": exhaustive,
            "errors": failures, "simulated": trials.len() - failures,
            "at_domain_boundary": !boundaries.is_empty(), "domain_boundaries": boundaries,
            "strategy": if exhaustive { "grid" } else { "budgeted_grid" },
        });
        row["tuning"] = profile.clone();
        let Some(best) = best else {
            return Err(trials
                .first()
                .and_then(|t| t["error"].as_str())
                .unwrap_or("no legal verified parameter point")
                .to_owned());
        };
        let ns = best.makespan_ns;
        row["correct"] = json!(true);
        row["makespan_ns"] = json!(ns);
        row["plan_fingerprint"] = json!(best.evaluation.plan_fingerprint);
        row["ir_semantic_hash"] = json!(best.evaluation.ir_semantic_hash);
        if local
            && (pool.ranked.iter().any(|winner| {
                winner.makespan_ns <= ns
                    && (winner.structure_id == space.structure_id
                        || (winner.receipt.plan_fingerprint == best.evaluation.plan_fingerprint
                            && winner.receipt.ir_semantic_hash == best.evaluation.ir_semantic_hash))
            }) || pool.ranked.len() >= pool.limit
                && pool
                    .ranked
                    .last()
                    .is_some_and(|last| last.makespan_ns <= ns))
        {
            return Ok(None);
        }
        let receipt = best.verify(self, source, profile)?;
        row["cold_verified"] = json!(true);
        row["candidate_id"] = json!(receipt.candidate_id);
        row["point"] = json!(best.point);
        let winner = Winner {
            source: source.to_owned(),
            execution_source: best.execution,
            origin: origin.to_owned(),
            identity: self.store.identity.clone(),
            structure_id: space.structure_id,
            sketch_id: space.sketch_id,
            point: best.point,
            makespan_ns: ns,
            receipt,
        };
        row["promoted"] = json!(self.store.consider(&winner)?);
        if !local {
            row["receipt"] = json!(winner.receipt);
        }
        Ok(Some(winner))
    }

    fn score_draft(
        &self,
        source: &str,
        point: &Point,
        cache: &Path,
    ) -> Result<(u64, Candidate), String> {
        let candidate = self.bound.compile_source(
            "draft",
            Path::new("draft.json"),
            source,
            Some(point.chunks),
            cache,
        )?;
        let summary = simulate_summary(&candidate.network, &candidate.plan, self.options.model)?;
        Ok((summary.makespan_ns, candidate))
    }

    pub(super) fn restore(&self, best: &Winner) -> Result<(), String> {
        let (time, restored) =
            self.score_draft(&best.execution_source, &best.point, &self.cache)?;
        if restored.evaluation.candidate_id != best.receipt.candidate_id
            || restored.evaluation.plan_fingerprint != best.receipt.plan_fingerprint
            || restored.evaluation.ir_semantic_hash != best.receipt.ir_semantic_hash
            || time != best.makespan_ns
        {
            return Err("the saved winner did not reproduce in the requested cache".into());
        }
        restored.verify(self.options.model)?;
        Ok(())
    }
}

impl Trial {
    fn verify(&self, session: &Session, source: &str, profile: Value) -> Result<Receipt, String> {
        let cold = tempfile::Builder::new()
            .prefix("covnnl-cold-")
            .tempdir()
            .map_err(|e| e.to_string())?;
        let (time, checked) = session.score_draft(&self.execution, &self.point, cold.path())?;
        let ev = &checked.evaluation;
        if time != self.makespan_ns
            || ev.candidate_id != self.evaluation.candidate_id
            || ev.plan_fingerprint != self.evaluation.plan_fingerprint
            || ev.ir_semantic_hash != self.evaluation.ir_semantic_hash
            || ev.task_identity.as_deref() != Some(session.bound.identity.as_str())
        {
            return Err(
                "independent compilation changed the candidate's task, schedule, or timing".into(),
            );
        }
        let verification = checked.verify(session.options.model)?;
        let diagnosed = checked.analyze(session.options.model)?;
        let summary = serde_json::to_value(&diagnosed.summary).map_err(|e| e.to_string())?;
        let evidence = json!({
            "makespan_ns":self.makespan_ns, "findings": summary["findings"],
            "waterfall":summary["waterfall"], "critical_path":summary["critical_path"],
            "cross_node_traffic":summary["cross_node_traffic"], "tuning":profile,
        });
        self.receipt(
            &session.store.identity,
            source,
            checked.evaluation,
            verification,
            evidence,
        )
    }

    fn receipt(
        &self,
        identity: &str,
        source: &str,
        evaluation: Evaluation,
        proof: Verification,
        profile: Value,
    ) -> Result<Receipt, String> {
        if proof.data_check != "sampled_match"
            || proof.samples_checked == 0
            || proof.candidate_id != evaluation.candidate_id
            || self.point.chunks != evaluation.chunks_per_rank
        {
            return Err("candidate failed independent sampled verification".into());
        }
        Ok(Receipt {
            identity: identity.to_owned(),
            source_sha256: format!("{:x}", Sha256::digest(source.as_bytes())),
            execution_source_sha256: format!("{:x}", Sha256::digest(self.execution.as_bytes())),
            point: self.point.clone(),
            makespan_ns: self.makespan_ns,
            candidate_id: evaluation.candidate_id,
            plan_fingerprint: evaluation.plan_fingerprint,
            ir_semantic_hash: evaluation.ir_semantic_hash,
            task_identity: evaluation.task_identity,
            projection_key: evaluation.projection_key,
            data_check: proof.data_check.to_owned(),
            samples_checked: proof.samples_checked,
            elements_checked: proof.elements_checked,
            verification_method: proof.verification_method.unwrap_or_default().to_owned(),
            resource_verification: serde_json::to_value(proof.resource_verification)
                .map_err(|e| e.to_string())?,
            race_count: 0,
            profile,
        })
    }
}
