//! Record, retrieve and rank simulations and their validation results.
use super::{decode, session::Session, Tool};
use crate::{
    collective::{candidate_artifacts, diagnosis::number},
    tools::project_files::load_source,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fmt::Write;

pub(super) const RESULT: Tool = Tool {
    name: "result",
    execute: Session::result,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Lookup {
    pub(super) run_id: usize,
}

#[derive(Serialize)]
pub(super) struct Run {
    pub(super) kind: &'static str,
    pub(super) request: Value,
    #[serde(flatten)]
    pub(super) result: Value,
}

impl Run {
    pub(super) fn candidate_id(&self) -> Option<&str> {
        self.result
            .pointer("/evaluation/candidate_id")
            .and_then(Value::as_str)
    }

    pub(super) fn makespan(&self) -> Option<u64> {
        self.result["makespan_ns"].as_u64()
    }
}

impl Session {
    fn result(&mut self, input: Value) -> Result<Value, String> {
        Ok(self.lookup(decode(&input)?)?.result.clone())
    }

    pub(super) fn lookup(&self, request: Lookup) -> Result<&Run, String> {
        request
            .run_id
            .checked_sub(1)
            .and_then(|index| self.runs.get(index))
            .ok_or_else(|| format!("unknown run_id {}", request.run_id))
    }

    pub(super) fn record(
        &mut self,
        kind: &'static str,
        request: Value,
        mut result: Value,
    ) -> Value {
        result["run_id"] = json!(self.runs.len() + 1);
        let edit = match kind {
            "evaluate" if result["verification"]["data_check"] == "sampled_match" => {
                result["run_id"].as_u64()
            }
            "verify" if result["data_check"] == "sampled_match" => request["run_id"].as_u64(),
            _ => None,
        };
        self.runs.push(Run {
            kind,
            request,
            result: result.clone(),
        });
        if let Some(run_id) = edit {
            self.remember_verified_edit(run_id as usize);
        }
        if kind == "evaluate" {
            if let Some(old) = self
                .runs
                .iter_mut()
                .rev()
                .filter(|run| run.kind == "evaluate")
                .nth(16)
            {
                if let Some(diagnosis) = old.result["diagnosis"].as_object_mut() {
                    diagnosis.retain(|field, _| matches!(field.as_str(), "metrics" | "findings"));
                }
            }
        }
        result
    }
}

pub(super) const RUNS: Tool = Tool {
    name: "runs",
    execute: Session::leaderboard,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    limit: Option<usize>,
}

#[derive(Serialize)]
pub(super) struct VerifiedEdit {
    run_id: usize,
    finding: String,
    before_ns: u64,
    after_ns: u64,
    diff: String,
}

impl Session {
    fn remember_verified_edit(&mut self, run_id: usize) {
        let current = &self.runs[run_id - 1];
        if current.result["comparison"]["conclusion"] != "hit"
            || self.verified_edits.iter().any(|edit| edit.run_id == run_id)
        {
            return;
        }
        let Some(parent) = current.result["parent_run_id"].as_u64() else {
            return;
        };
        let previous = &self.runs[parent as usize - 1];
        let source = |run: &Run| {
            let (path, _) = candidate_artifacts(run.candidate_id()?, &self.cache).ok()?;
            load_source(&path).ok()
        };
        let Some((before, after)) = source(previous).zip(source(current)) else {
            return;
        };
        self.verified_edits.push_front(VerifiedEdit {
            run_id,
            finding: current.result["target"].as_str().unwrap_or_default().into(),
            before_ns: previous
                .makespan()
                .expect("verified edit has a scored parent"),
            after_ns: current.makespan().expect("verified edit has a score"),
            diff: unified_diff(&before, &after),
        });
        self.verified_edits.truncate(3);
    }

    fn leaderboard(&mut self, input: Value) -> Result<Value, String> {
        let spec: Input = decode(&input)?;
        let mut scores: Vec<_> = self
            .runs
            .iter()
            .filter_map(|run| run.makespan().map(|score| (score, run)))
            .collect();
        scores.sort_by_key(|(score, _)| *score);
        let total = scores.len();
        let edits = scores.iter().filter(|(_, run)| {
            matches!(run.result["target"].as_str(), Some(value) if value != "explore")
        }).count();
        let distinct_explorations = if self.task.is_some() {
            total - edits
        } else {
            0
        };
        let best = self.best_score().or_else(|| {
            self.task
                .is_none()
                .then(|| scores.first().map(|(score, _)| *score))
                .flatten()
        });
        let mut text = String::from(
            "运行 · 算法/计划 · 层次 · 块/卡 · 耗时 · 与最优的差距 · 参考倍数 · 第一发现 · 对照 · 验证\n",
        );
        let mut rows = Vec::new();
        for (score, run) in scores
            .into_iter()
            .take(spec.limit.unwrap_or(10).clamp(1, 50))
        {
            let value = &run.result;
            let info = &value["evaluation"];
            let level = info["level"].as_str().unwrap_or("—");
            let name = info["algorithm"]
                .as_str()
                .or_else(|| run.request["algorithm"].as_str())
                .or_else(|| run.request["plan"].as_str())
                .unwrap_or("手工计划");
            let check = if value["data_race"] == true {
                "data_race"
            } else {
                run.candidate_id()
                    .and_then(|id| self.verification_for(id))
                    .and_then(|check| check["data_check"].as_str())
                    .unwrap_or("not_run")
            };
            let first = value["diagnosis"]["findings"].get(0);
            let gap = best
                .filter(|&best| best > 0)
                .map(|best| 100.0 * (score as f64 / best as f64 - 1.0));
            let reference = value["bounds_ratio"].as_f64();
            let comparison = value["comparison"]["conclusion"].as_str().unwrap_or("—");
            let finding = first.map_or_else(
                || "—".to_owned(),
                |f| {
                    let kind = f["kind"].as_str().unwrap_or_default();
                    let saving = number(f["saving_ns"].as_u64().unwrap_or_default());
                    format!("{kind} ≤{saving} ns")
                },
            );
            let _ = writeln!(
                text,
                "#{} · {name} · {level} · {} · {} ns · {} · {} · {finding} · {comparison} · {check}",
                value["run_id"],
                info["chunks_per_rank"]
                    .as_u64()
                    .map_or_else(|| "—".into(), |n| n.to_string()),
                number(score),
                gap.map_or_else(|| "—".into(), |n| format!("{n:+.1}%")),
                reference.map_or_else(|| "—".into(), |n| format!("{n:.2}×"))
            );
            rows.push(json!({
                "run_id": value["run_id"], "algorithm": name, "chunks_per_rank": info["chunks_per_rank"],
                "level": info["level"],
                "makespan_ns": score, "gap_percent": gap, "bounds_ratio": reference,
                "first_finding": first.map(|f| json!({"kind": f["kind"], "saving_ns": f["saving_ns"]})),
                "conclusion": value["comparison"]["conclusion"], "data_check": check
            }));
        }
        if self.task.is_some() {
            let _ = writeln!(
                text,
                "探索 {distinct_explorations} 次 · 针对发现改进 {edits} 次"
            );
        }
        if !self.verified_edits.is_empty() {
            let _ = writeln!(text, "已验证改法");
        }
        for edit in &self.verified_edits {
            let _ = writeln!(
                text,
                "#{} · {} · {} → {} ns\n{}",
                edit.run_id,
                edit.finding,
                number(edit.before_ns),
                number(edit.after_ns),
                edit.diff
            );
        }
        Ok(
            json!({"runs": rows, "total": total, "explorations": distinct_explorations, "improvements": edits,
                   "verified_edits": self.verified_edits, "text": text.trim_end()}),
        )
    }
}

fn unified_diff(before: &str, after: &str) -> String {
    const CONTEXT: usize = 3;
    const LIMIT: usize = 40;
    let before: Vec<_> = before.lines().collect();
    let after: Vec<_> = after.lines().collect();
    if before == after {
        return "执行改动未改变源码。".into();
    }
    let head = before
        .iter()
        .zip(&after)
        .take_while(|(a, b)| a == b)
        .count();
    let tail = before[head..]
        .iter()
        .rev()
        .zip(after[head..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let left = &before[head..before.len() - tail];
    let right = &after[head..after.len() - tail];
    let start = head.saturating_sub(CONTEXT);
    let mut lines: Vec<_> = before[start..head]
        .iter()
        .map(|&line| (' ', line))
        .collect();
    lines.extend(changed_lines(left, right));
    lines.extend(
        after[after.len() - tail..]
            .iter()
            .take(CONTEXT)
            .map(|&line| (' ', line)),
    );
    let mut hunks = Vec::<std::ops::Range<usize>>::new();
    for (index, _) in lines
        .iter()
        .enumerate()
        .filter(|(_, (prefix, _))| *prefix != ' ')
    {
        let range = index.saturating_sub(CONTEXT)..(index + CONTEXT + 1).min(lines.len());
        match hunks.last_mut() {
            Some(last) if range.start <= last.end => last.end = range.end,
            _ => hunks.push(range),
        }
    }
    let mut output = vec!["--- parent.json".into(), "+++ candidate.json".into()];
    let mut cursor = 0;
    let (mut old, mut new) = (start, start);
    for hunk in hunks {
        let skipped = hunk.start - cursor;
        old += skipped;
        new += skipped;
        cursor = hunk.end;
        let body = &lines[hunk];
        let kept_old = body.iter().filter(|(prefix, _)| *prefix != '+').count();
        let kept_new = body.iter().filter(|(prefix, _)| *prefix != '-').count();
        let old_line = old + usize::from(kept_old != 0);
        let new_line = new + usize::from(kept_new != 0);
        output.push(format!(
            "@@ -{old_line},{kept_old} +{new_line},{kept_new} @@"
        ));
        output.extend(
            body.iter()
                .take(LIMIT.saturating_sub(output.len()) + 1)
                .map(|(prefix, line)| format!("{prefix}{line}")),
        );
        if output.len() > LIMIT {
            output.truncate(LIMIT - 1);
            output.push("… 差异超过 40 行".into());
            break;
        }
        old += kept_old;
        new += kept_new;
    }
    output.join("\n")
}

fn changed_lines<'a>(left: &[&'a str], right: &[&'a str]) -> Vec<(char, &'a str)> {
    let width = right.len() + 1;
    let cells = (left.len() + 1).saturating_mul(width);
    if cells > 1_000_000 {
        return left
            .iter()
            .map(|&line| ('-', line))
            .chain(right.iter().map(|&line| ('+', line)))
            .collect();
    }
    let mut lengths = vec![0; cells];
    for (i, &old) in left.iter().enumerate().rev() {
        for (j, &new) in right.iter().enumerate().rev() {
            let pos = i * width + j;
            lengths[pos] = if old == new {
                1 + lengths[pos + width + 1]
            } else {
                lengths[pos + width].max(lengths[pos + 1])
            };
        }
    }
    let mut lines = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < left.len() && j < right.len() {
        let pos = i * width + j;
        if left[i] == right[j] {
            lines.push((' ', left[i]));
            i += 1;
            j += 1;
        } else if lengths[pos + width] >= lengths[pos + 1] {
            lines.push(('-', left[i]));
            i += 1;
        } else {
            lines.push(('+', right[j]));
            j += 1;
        }
    }
    lines.extend(left[i..].iter().map(|&line| ('-', line)));
    lines.extend(right[j..].iter().map(|&line| ('+', line)));
    lines
}
