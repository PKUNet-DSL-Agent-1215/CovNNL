//! Explain an observed packet schedule using its dependency and port receipts.
use super::{FlowList, NetworkRun};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Default, Serialize)]
struct TimeBreakdown {
    compute_ns: u64,
    other_local_ns: u64,
    issue_ns: u64,
    signal_delay_ns: u64,
    transfer_until_last_data_ns: u64,
    final_ack_tail_ns: u64,
    release_gap_ns: u64,
}

pub(super) fn analyze(list: &FlowList<'_>, run: &NetworkRun) -> Result<Value, String> {
    let n = list.tasks.len();
    if run.out_of_domain.is_some() || run.times.len() != n || run.observations.len() != n {
        return Err("a complete packet run with captured observations is required".into());
    }
    let mut ready = vec![0; n];
    let mut previous = vec![None; n];
    let mut ties = vec![0usize; n];
    for (id, task) in list.tasks.iter().enumerate() {
        let finish = run.times[id][1];
        for &next in &task.successors {
            if previous[next].is_none() || finish > ready[next] {
                ready[next] = finish;
                previous[next] = Some(id);
                ties[next] = 1;
            } else if finish == ready[next] {
                ties[next] += 1;
            }
        }
    }
    if run
        .times
        .iter()
        .zip(&ready)
        .any(|([start, end], ready)| ready > start || start > end || *end > run.makespan_ns)
    {
        return Err("packet timings violate the plan dependencies or makespan".into());
    }
    let mut terminals = run
        .times
        .iter()
        .enumerate()
        .filter_map(|(id, time)| (time[1] == run.makespan_ns).then_some(id));
    let terminal = terminals.next().ok_or("packet run has no terminal event")?;
    let terminal_ties = 1 + terminals.count();
    let mut path = Vec::new();
    let mut cursor = Some(terminal);
    let mut totals = TimeBreakdown::default();
    let mut used = BTreeMap::<[usize; 2], [usize; 2]>::new();
    while let Some(id) = cursor {
        if path.len() >= n {
            return Err("packet critical dependency chain contains a cycle".into());
        }
        let [start, end] = run.times[id];
        let task = &list.tasks[id];
        let observation = &run.observations[id];
        let meta = list.metadata.get(id);
        let op_type = meta.and_then(|entry| entry.op_type.as_deref());
        let name = meta.and_then(|entry| entry.name.as_deref());
        let gap = start - ready[id];
        totals.release_gap_ns += gap;
        let mut stage = json!({
            "id":list.id(id), "rank":task.route.src, "name":name,
            "dependency_ready_ns":ready[id], "start_ns":start, "finish_ns":end,
            "release_gap_ns":gap, "duration_ns":end-start, "latest_parent_count":ties[id],
        });
        if task.bytes > 0 {
            let route = observation
                .packet_route
                .as_ref()
                .ok_or("missing packet path")?;
            let data = observation
                .data_end_ns
                .ok_or("missing last data timestamp")?;
            if !(start..=end).contains(&data) {
                return Err("packet last data is outside the flow lifetime".into());
            }
            totals.transfer_until_last_data_ns += data - start;
            totals.final_ack_tail_ns += end - data;
            for (part, hops) in [&route.forward, &route.acknowledgement]
                .into_iter()
                .enumerate()
            {
                for edge in hops.windows(2) {
                    used.entry([edge[0], edge[1]]).or_default()[part] += 1;
                }
            }
            stage["kind"] = json!("transfer");
            stage["bytes"] = json!(task.bytes);
            stage["data_end_ns"] = json!(data);
            stage["final_ack_tail_ns"] = json!(end - data);
            stage["route"] = json!(route);
            stage["peak_queue_link"] = json!(observation.bottleneck_link);
            stage["peak_queue_bytes"] = json!(observation.queue_depth);
            stage["transport"] = json!(observation.congestion);
        } else if op_type == Some("compute") {
            totals.compute_ns += end - start;
            stage["kind"] = json!("compute");
            if let Some((compute, hbm)) = meta.and_then(|m| m.compute_floor_ns.zip(m.hbm_floor_ns))
            {
                let roofline = compute.max(hbm);
                let overlap = (end - start)
                    .checked_sub(roofline)
                    .ok_or("observed compute is shorter than its roofline duration")?;
                stage["roofline"] = json!({
                    "compute_floor_ns":compute, "hbm_floor_ns":hbm,
                    "modeled_sm_overlap_ns":overlap,
                    "flops":meta.and_then(|m| m.flops), "hbm_bytes":meta.and_then(|m| m.hbm_bytes),
                });
            }
        } else if op_type == Some("issue") {
            totals.issue_ns += end - start;
            stage["kind"] = json!("issue");
        } else if op_type == Some("signal_delay") {
            totals.signal_delay_ns += end - start;
            stage["kind"] = json!("signal_delay");
        } else {
            totals.other_local_ns += end - start;
            stage["kind"] = json!("local");
        }
        path.push(stage);
        cursor = previous[id];
    }
    path.reverse();
    if totals.compute_ns
        + totals.other_local_ns
        + totals.issue_ns
        + totals.signal_delay_ns
        + totals.transfer_until_last_data_ns
        + totals.final_ack_tail_ns
        + totals.release_gap_ns
        != run.makespan_ns
    {
        return Err("packet critical dependency chain does not account for the makespan".into());
    }
    let packet = run
        .packet
        .as_ref()
        .ok_or("missing packet control accounting")?;
    let mut xoff = 0;
    let mut xon = 0;
    let mut max_paused = 0;
    let mut links = Vec::with_capacity(run.packet_links.len());
    for link in &run.packet_links {
        let s = &link.stats;
        if s.busy_ns > run.makespan_ns || s.paused_ns > run.makespan_ns {
            return Err("packet port time exceeds the program duration".into());
        }
        xoff += s.xoff;
        xon += s.xon;
        max_paused = max_paused.max(s.paused_ns);
        let [forward, ack] = used.remove(&link.link).unwrap_or_default();
        links.push(json!({
            "port":link, "critical_forward_flows":forward, "critical_ack_flows":ack,
            "busy_fraction":(run.makespan_ns>0).then(|| s.busy_ns as f64 / run.makespan_ns as f64),
            "mean_egress_wait_ns":(s.queued_frames>0 && s.queue_wait_frame_ns<u64::MAX)
                .then(|| s.queue_wait_frame_ns as f64 / s.queued_frames as f64),
        }));
    }
    if !used.is_empty()
        || (xoff, xon, max_paused) != (packet.xoff, packet.xon, packet.max_paused_ns)
    {
        return Err("packet route or PFC totals differ from the per-link observations".into());
    }
    Ok(json!({
        "schema_version":1, "plan_id":list.plan_id, "makespan_ns":run.makespan_ns,
        "critical_path_kind":"latest_dependency_in_observed_schedule",
        "terminal_candidates":terminal_ties, "critical_path_time":totals,
        "critical_path":path, "links":links,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::{
        backend::{simulate_packet_with_bottlenecks, PacketOptions},
        Network, Plan,
    };

    #[test]
    fn shared_port_reconciles_wire_time_queue_ack_and_dependencies() {
        let links = [[0, 3], [3, 0], [1, 3], [3, 1], [2, 3], [3, 2]].map(|[src, dst]| {
            json!({"src":src,"dst":dst,"latency":10,"bandwidth":1e9/(1u64<<30) as f64})
        });
        let network: Network = serde_json::from_value(json!({
            "devices":["GPU","GPU","GPU","Switch"],"links":links,
        }))
        .unwrap();
        let plan: Plan = serde_json::from_value(json!({
            "transfers":[{"id":"a","src":0,"dst":2,"bytes":100,"after":["launch"]},
                         {"id":"b","src":1,"dst":2,"bytes":100,"after":["launch"]}],
            "events":[{"id":"launch","rank":0,"kind":"wait","duration_ns":37},
                      {"id":"consume","rank":2,"kind":"wait","after":["a","b"],"duration_ns":19},
                      {"id":"independent","rank":1,"kind":"wait","duration_ns":400}],
        }))
        .unwrap();
        let run =
            simulate_packet_with_bottlenecks(&network, &plan, &PacketOptions::default(), None)
                .unwrap();
        let mut receipt = json!({});
        run.packet_receipt(&mut receipt);
        let report = &receipt["bottlenecks"];
        let shared = report["links"]
            .as_array()
            .unwrap()
            .iter()
            .find(|link| link["port"]["link"] == json!([3, 2]))
            .unwrap();
        assert_eq!(report["critical_path"][0]["id"], "launch");
        assert_eq!(report["critical_path"][2]["id"], "consume");
        assert_eq!(report["critical_path_time"]["other_local_ns"], 56);
        // Two 148-byte frames serialize back-to-back at one byte per ns.
        assert_eq!(shared["port"]["data_wire_bytes"], 296);
        assert_eq!(shared["port"]["busy_ns"], 296);
        assert_eq!(shared["port"]["queued_frames"], 2);
        assert_eq!(shared["port"]["queue_wait_frame_ns"], 148);
        assert_eq!(
            report["critical_path_time"]["transfer_until_last_data_ns"],
            464
        );
        assert_eq!(report["critical_path_time"]["final_ack_tail_ns"], 140);
        assert_eq!(report["makespan_ns"], 660);
    }
}
