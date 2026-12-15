//! Compute search costs for whole runs, including unsuccessful attempts.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize, Serialize)]
pub(super) struct RunCost {
    pub run_id: String,
    pub identity: String,
    pub target_ns: Option<u64>,
    pub success: Option<bool>,
    pub calls: Vec<Value>,
    pub local_seconds: Option<f64>,
    pub local_cost_usd: Option<f64>,
    #[serde(default)]
    pub had_previous_winner: bool,
    #[serde(default)]
    pub reused_winner: bool,
}

fn sum(values: impl IntoIterator<Item = Option<f64>>) -> Option<f64> {
    values.into_iter().try_fold(0.0, |total, value| {
        let next = value?;
        (next.is_finite() && next >= 0.0 && (total + next).is_finite()).then_some(total + next)
    })
}

fn quantity(row: &Value, key: &str) -> Option<f64> {
    row[key]
        .as_f64()
        .or_else(|| row[key].as_str()?.parse().ok())
}

fn totals(rows: &[&RunCost]) -> Value {
    let calls: Vec<_> = rows.iter().flat_map(|r| &r.calls).collect();
    let model = sum(calls.iter().map(|r| quantity(r, "cost_usd")));
    let local = sum(rows.iter().map(|r| r.local_cost_usd));
    json!({
        "runs": rows.len(),
        "model_calls": calls.len(),
        "priced_calls": calls.iter().filter(|r| quantity(r, "cost_usd").is_some()).count(),
        "model_usd": model,
        "local_usd": local,
        "total_usd": sum([model, local]),
        "input_tokens": sum(calls.iter().map(|r| quantity(r, "input_tokens"))).map(|n| n as u64),
        "output_tokens": sum(calls.iter().map(|r| quantity(r, "output_tokens"))).map(|n| n as u64),
        "local_seconds": sum(rows.iter().map(|r| r.local_seconds)),
    })
}

fn summarize(rows: &[&RunCost], denominator: Option<usize>) -> Value {
    let mut result = totals(rows);
    let status = match denominator {
        _ if rows.is_empty() => "empty",
        None => "unknown_target",
        Some(0) => "no_successes",
        Some(_) if result["total_usd"].is_null() => "unknown_cost",
        Some(_) => "ok",
    };
    result["status"] = json!(status);
    result["failed_runs"] = totals(
        &rows
            .iter()
            .copied()
            .filter(|r| r.success == Some(false))
            .collect::<Vec<_>>(),
    );
    let ratio = |key| {
        denominator
            .filter(|&n| n > 0)
            .zip(result[key].as_f64())
            .map(|(n, value)| value / n as f64)
    };
    let total = ratio("total_usd");
    let model = ratio("model_usd");
    result["usd_per_success"] = json!(total);
    result["model_usd_per_success"] = json!(model);
    result
}

fn one_case(rows: &[&RunCost]) -> Value {
    let target = rows.first().and_then(|r| r.target_ns);
    let successes = target.map(|_| rows.iter().filter(|r| r.success == Some(true)).count());
    let mut result = summarize(rows, successes);
    result["target_ns"] = json!(target);
    result["identity"] = json!(rows.first().map(|r| &r.identity));
    result["successes"] = json!(successes);
    result
}

pub(super) fn single(run: &RunCost) -> Value {
    one_case(&[run])
}

pub(crate) fn portfolio(reports: Vec<Value>) -> Result<Value, String> {
    let records = reports
        .into_iter()
        .map(|report| -> Result<RunCost, String> {
            let record = if let Some(cost) = report.get("cost_record") {
                cost.clone()
            } else {
                report
            };
            let parsed: RunCost =
                serde_json::from_value(record).map_err(|e| format!("invalid cost record: {e}"))?;
            if parsed.identity.is_empty()
                || parsed.target_ns == Some(0)
                || parsed.target_ns.is_some() != parsed.success.is_some()
            {
                return Err(
                    "cost record requires a task identity and an acceptance result for each target"
                        .into(),
                );
            }
            Ok(parsed)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut ids = BTreeSet::new();
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for row in &records {
        if row.run_id.is_empty() || !ids.insert(&row.run_id) {
            return Err(format!("duplicate or empty run_id {:?}", row.run_id));
        }
        groups
            .entry((&row.identity, row.target_ns))
            .or_default()
            .push(row);
    }
    let grouped: Vec<_> = groups.values().map(|group| one_case(group)).collect();
    let known = grouped.iter().all(|row| row["status"] != "unknown_target");
    let successful = known.then(|| {
        grouped
            .iter()
            .filter(|row| row["successes"].as_u64().unwrap_or_default() > 0)
            .count()
    });
    let mut result = summarize(&records.iter().collect::<Vec<_>>(), successful);
    result["cases"] = json!(groups.len());
    result["successful_cases"] = json!(successful);
    result["successful_runs"] =
        json!(known.then(|| records.iter().filter(|r| r.success == Some(true)).count()));
    result["by_case"] = json!(grouped);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_charge_failed_attempts_and_count_each_task_once() {
        let row = |id, identity, success, usd| {
            json!({
                "run_id":id, "identity":identity, "target_ns":100, "success":success,
                "local_seconds":1.0, "local_cost_usd":usd, "calls":[],
            })
        };
        let first = row("a", "task-1", false, 0.25);
        assert!(portfolio(vec![first.clone(), first.clone()]).is_err());
        let report = portfolio(vec![
            first,
            row("b", "task-1", true, 0.75),
            row("c", "task-1", true, 0.5),
            row("d", "task-2", true, 0.5),
        ])
        .unwrap();
        assert_eq!(report["cases"], 2);
        assert_eq!(report["successful_runs"], 3);
        assert_eq!(report["successful_cases"], 2);
        assert_eq!(report["usd_per_success"], 1.0);
        assert_eq!(report["failed_runs"]["total_usd"], 0.25);
    }
}
