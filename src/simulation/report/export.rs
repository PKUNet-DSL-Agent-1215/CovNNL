//! Export a simulation report for Perfetto, DOT, or GraphML viewers.
use super::json as encoding;
use crate::simulation::{Activity, RunResult};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;

/// Serialize the execution DAG or the measured GPU intervals.
pub fn export(result: &RunResult, format: &str) -> Result<String, String> {
    let ops = result.activities();
    if ops.iter().any(|op| op.start_ns > op.finish_ns) {
        return Err("invalid event interval in result".into());
    }
    match format {
        "perfetto" => perfetto(ops),
        "dot" => Ok(dependency_dot(&ops)),
        "graphml" => dependency_graphml(&ops),
        "json" => encoding::report(result),
        _ => Err(format!("unknown export format: {format}")),
    }
}

fn perfetto(mut ops: Vec<Activity>) -> Result<String, String> {
    ops.sort_by_key(|t| t.start_ns);
    let mut tracks = BTreeMap::<usize, Vec<u64>>::new();
    let mut events = vec![];
    for op in ops {
        let endpoints = match op.bytes {
            Some(_) => vec![(op.src, "send"), (op.dst, "recv")],
            None => vec![(op.src, op.kind)],
        };
        for (rank, category) in endpoints {
            let ends = tracks.entry(rank).or_default();
            let tid = ends
                .iter()
                .position(|&end| end <= op.start_ns)
                .unwrap_or(ends.len());
            if tid == ends.len() {
                ends.push(0);
            }
            ends[tid] = op.finish_ns;
            let mut event = json!({"name":op.id,"cat":category,"pid":rank,"tid":tid,
                "ts":op.start_ns as f64/1000.0,
                "args":{"src":op.src,"dst":op.dst,"bytes":op.bytes,"queue_wait_ns":op.queue_wait_ns}});
            if op.start_ns == op.finish_ns {
                event["ph"] = json!("i");
                event["s"] = json!("t");
            } else {
                event["ph"] = json!("X");
                event["dur"] = json!((op.finish_ns - op.start_ns) as f64 / 1000.0);
            }
            events.push(event);
        }
    }
    for rank in tracks.keys() {
        events.push(json!({"ph":"M","name":"process_name","pid":rank,"tid":0,"args":{"name":format!("GPU {rank}")}}));
    }
    encoding::perfetto(&events)
}

fn dependency_dot(ops: &[Activity]) -> String {
    let mut output = String::from("digraph plan {\n  rankdir=LR;\n");
    for op in ops {
        let name = json!(op.id);
        let details = match op.bytes {
            Some(n) => format!("GPU {} → {}, {n} B", op.src, op.dst),
            None => format!("GPU {} · {}", op.src, op.kind),
        };
        let label = json!(format!("{}\n{details}", op.id));
        writeln!(output, "  {name} [label={label}];").unwrap();
        for parent in op.after {
            writeln!(output, "  {} -> {name};", json!(parent)).unwrap();
        }
    }
    output.push('}');
    output
}

fn dependency_graphml(ops: &[Activity]) -> Result<String, String> {
    let mut output = String::from(
        r#"<graphml xmlns="http://graphml.graphdrawing.org/xmlns"><key id="label" for="node" attr.name="label" attr.type="string"/><graph edgedefault="directed">"#,
    );
    let mut ids = HashMap::new();
    for (i, op) in ops.iter().enumerate() {
        let label = op
            .id
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;");
        ids.insert(op.id, i);
        write!(
            output,
            r#"<node id="n{i}"><data key="label">{label}</data></node>"#
        )
        .unwrap();
    }
    for (i, op) in ops.iter().enumerate() {
        for parent in op.after {
            let p = ids
                .get(parent.as_str())
                .ok_or("unknown dependency in result")?;
            write!(output, r#"<edge source="n{p}" target="n{i}"/>"#).unwrap();
        }
    }
    output.push_str("</graph></graphml>");
    Ok(output)
}
