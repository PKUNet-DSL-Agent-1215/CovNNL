//! Keep the model input bounded and independent of client settings and raw replies.
use crate::Plan;
use serde_json::{Value, json};

const SYSTEM: &str = concat!(
    include_str!("../prompts/system.txt"),
    "\n",
    include_str!("../prompts/dsl.txt")
);
const COLD_START: &str = concat!(
    include_str!("../prompts/cold-start.txt"),
    "\n",
    include_str!("../prompts/dsl.txt")
);
const FEEDBACK: &[&str] = &[
    "origin",
    "correct",
    "makespan_ns",
    "points_tested",
    "cold_verified",
    "point",
    "detail",
];

pub(crate) fn limit(stalled: usize) -> usize {
    3 + stalled.saturating_sub(1).min(2)
}

fn task_input(context: &Value) -> Value {
    let mut data = json!({});
    for key in ["task", "profile", "topology", "task_spec", "target_ns"] {
        data[key] = context[key].clone();
    }
    data
}

pub(crate) fn cold_start(
    context: &Value,
    previous: &[Value],
    rejected: Option<&Value>,
    count: usize,
) -> Value {
    let mut data = task_input(context);
    data["submission"] = json!({"number":previous.len()+1, "total":count});
    data["previous_designs"] = json!(previous);
    if let Some(draft) = rejected {
        data["rejected_draft"] = draft.clone();
    }
    json!([
        {"role":"system", "content":COLD_START.trim()},
        {"role":"user", "content":data.to_string()}
    ])
}

pub(crate) fn messages(
    context: &Value,
    fallback: Option<&str>,
    plans: &[Plan],
    attempts: &[Value],
    limit: usize,
) -> (Value, Value) {
    let mut data = task_input(context);
    let mut references = Vec::new();
    let mut summaries = Vec::new();
    for plan in plans.iter().take(limit) {
        let mut entry = plan.profile.as_object().cloned().unwrap_or_default();
        entry.extend(json!(plan).as_object().unwrap().clone());
        entry.insert(
            "findings".into(),
            json!(
                plan.profile["findings"]
                    .as_array()
                    .map(|v| &v[..v.len().min(limit)])
                    .unwrap_or_default()
            ),
        );
        summaries.push(entry.clone());
        entry.insert("source".into(), json!(plan.source));
        references.push(entry);
    }
    if references.is_empty()
        && let Some(source) = fallback
    {
        data["unverified_starting_source"] = json!(source);
    }
    data["reference_plans"] = json!(references);
    data["recent_attempts"] = Value::Array(
        attempts[attempts.len().saturating_sub(4)..]
            .iter()
            .map(|row| {
                let mut summary = json!({});
                for &key in FEEDBACK {
                    if let Some(value) = row.get(key) {
                        summary[key] = value.clone();
                    }
                }
                summary
            })
            .collect(),
    );
    (
        json!([{"role":"system","content":SYSTEM.trim()},{"role":"user","content":data.to_string()}]),
        json!(summaries),
    )
}

/// Accept a single JSON code block or a bare document. The kernel validates the schema.
pub(crate) fn candidate(reply: &str) -> Result<&str, &'static str> {
    let mut blocks = reply.split("```");
    let plain = blocks.next().unwrap();
    let Some(block) = blocks.next() else {
        return Ok(plain.trim());
    };
    if blocks.next().is_none() || blocks.next().is_some() {
        return Err("需要一份完整的 JSON 调度");
    }
    Ok(block.trim().strip_prefix("json").unwrap_or(block).trim())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn feedback_excludes_raw_replies_and_private_settings() {
        let history = (0..6)
            .map(|i| json!({"origin":i,"proposal":"private"}))
            .collect::<Vec<_>>();
        let (messages, _) = messages(
            &json!({"private_setting":"private"}),
            Some("draft"),
            &[],
            &history,
            3,
        );
        assert!(!messages.to_string().contains("private"));
        let data: Value = serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(
            data["recent_attempts"],
            json!([{"origin":2},{"origin":3},{"origin":4},{"origin":5}])
        );
        assert_eq!(data["unverified_starting_source"], "draft");
        assert_eq!((0..6).map(limit).collect::<Vec<_>>(), [3, 3, 4, 5, 5, 5]);
    }
    #[test]
    fn ambiguous_documents_are_rejected() {
        let block = "```json\n{}\n```";
        assert_eq!(candidate(&format!("proposal\n{block}")).unwrap(), "{}");
        assert!(candidate(&format!("{block}\n{block}")).is_err());
        assert!(candidate("```json\n{}").is_err());
    }
}
