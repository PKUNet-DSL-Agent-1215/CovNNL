//! Prepare a plan, run ASTRA once, and collect the requested result.
pub mod analysis;
mod astra;
pub mod backend;
mod events;
mod plan;
mod report;
pub mod topology;

use self::{
    events::{Collector, EventKind, EventRecord, TraceWriter},
    plan::prepare,
};
use serde::{Deserialize, Serialize};
use std::io::Write;

pub use self::{
    events::Hop,
    plan::{presets, presets::SimulationRequest, LocalEvent, LocalKind, Plan, Transfer},
    report::{
        export, json, CriticalSegment, EventTrace, LinkMetrics, RankMetrics, RunResult, RunSummary,
        TransferTrace,
    },
    topology::Network,
};
pub(crate) use self::{
    plan::{validated_rank_count, PreparedPlan},
    report::{Activity, CrossNodeTraffic},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Model {
    #[default]
    CongestionAware,
    CongestionUnaware,
}

/// Run one complete plan and return the full report.
pub fn simulate(network: &Network, plan: &Plan, model: Model) -> Result<RunResult, String> {
    run_with_report(network, plan, model, None)
}

/// Evaluate a candidate on the same engine without retaining hop histories.
pub fn simulate_summary(
    network: &Network,
    plan: &Plan,
    model: Model,
) -> Result<RunSummary, String> {
    observe_summary(network, plan, model, |_| {})
}

/// Also encode native event batches in parallel and write them in order as JSON Lines.
pub fn simulate_with_trace(
    network: &Network,
    plan: &Plan,
    model: Model,
    trace: &mut dyn Write,
) -> Result<RunResult, String> {
    run_with_report(network, plan, model, Some(trace))
}

fn run_with_report(
    network: &Network,
    plan: &Plan,
    model: Model,
    writer: Option<&mut dyn Write>,
) -> Result<RunResult, String> {
    let prepared = prepare(network, plan, model)?;
    let tasks = &prepared.tasks;
    let mut collector = Collector::new(tasks);
    let makespan_ns = match writer {
        Some(writer) => std::thread::scope(|scope| {
            let mut trace = TraceWriter::new(scope, plan, writer);
            astra::run(network, model, tasks, &mut |batch| match batch {
                Some(records) => {
                    trace.reserve(records.len());
                    collector.batch(records, |record, hops| trace.record(record, hops))?;
                    trace.submit()
                }
                None => trace.finish(),
            })
        }),
        None => astra::run(network, model, tasks, &mut |batch| {
            batch.map_or(Ok(()), |records| collector.batch(records, |_, _| {}))
        }),
    }?;
    report::build_report(network, plan, model, prepared, makespan_ns, collector)
}

fn observe_summary(
    network: &Network,
    plan: &Plan,
    model: Model,
    mut observe: impl FnMut(&[EventRecord]),
) -> Result<RunSummary, String> {
    let PreparedPlan {
        tasks,
        rank_count,
        payload_bytes,
        ..
    } = prepare(network, plan, model)?;
    let mut completed = 0;
    let makespan_ns = astra::run(network, model, &tasks, &mut |batch| {
        if let Some(batch) = batch {
            completed += batch
                .iter()
                .filter(|r| matches!(r.kind, EventKind::TaskFinish))
                .count();
            observe(batch);
        }
        Ok(())
    })?;
    if completed != tasks.len() {
        return Err("missing native task completion".into());
    }
    Ok(RunSummary {
        model,
        rank_count,
        makespan_ns,
        payload_bytes,
        transfer_count: plan.transfers.len(),
        cross_node_traffic: report::CrossNodeTraffic::measure(network, plan, payload_bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::{simulate, Model, Network, Plan, RunResult};
    use crate::{export::export, presets::build_allreduce};

    pub(super) fn ring() -> Network {
        serde_yaml_ng::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/work/project/demo/topologies/ring4.yml"
        )))
        .unwrap()
    }
    pub(super) fn broadcast() -> Plan {
        serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/work/project/demo/plans/broadcast.json"
        )))
        .unwrap()
    }
    pub(super) fn verify_path(r: &RunResult) {
        let mut now = 0;
        for s in &r.critical_path {
            assert_eq!(s.start_ns, now);
            assert!(s.end_ns > s.start_ns);
            now = s.end_ns;
        }
        assert_eq!(now, r.makespan_ns);
    }

    #[test]
    fn contended_native_link_releases_before_arrival() {
        let r = simulate(&ring(), &broadcast(), Model::CongestionAware).unwrap();
        assert_eq!((r.makespan_ns, r.payload_bytes), (3059, 3072));
        let h = &r.transfers[1].hops.as_ref().unwrap()[0];
        assert_eq!(
            (
                h.src,
                h.dst,
                h.enqueue_ns,
                h.start_ns,
                h.tx_end_ns,
                h.arrival_ns
            ),
            (0, 1, 0, 953, 1906, 2006)
        );
        assert_eq!(r.transfers[1].queue_wait_ns, Some(953));
        let link = &r.links.as_ref().unwrap()[0];
        assert_eq!(
            (link.bytes, link.busy_ns, link.queue_wait_ns),
            (2048, 1906, 953)
        );
        assert_eq!(r.critical_path[0].id, "to-1");
        assert_eq!(r.critical_path[0].end_ns, 953);
        verify_path(&r);
        assert_eq!(r.ranks[0].active_ns, 3059);
        let trace: serde_json::Value =
            serde_json::from_str(&export(&r, "perfetto").unwrap()).unwrap();
        assert_eq!(trace["traceEvents"][0]["dur"], 1.053);
        assert_eq!(trace["traceEvents"][0]["ph"], "X");
    }

    #[test]
    fn isolated_concurrent_evaluations() {
        let joins: Vec<_> = (0..6)
            .map(|_| {
                std::thread::spawn(|| {
                    let plan = build_allreduce("tree", 4, 4096).unwrap();
                    let r = simulate(&ring(), &plan, Model::CongestionAware).unwrap();
                    verify_path(&r);
                    r.makespan_ns
                })
            })
            .collect();
        let times: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
        assert!(times.windows(2).all(|p| p[0] == p[1]));
    }

    #[test]
    fn local_compute_sync_and_wait_share_the_network_clock() {
        let p: Plan = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/work/project/demo/plans/overlap.json"
        )))
        .unwrap();
        let r = simulate(&ring(), &p, Model::CongestionAware).unwrap();
        assert_eq!(r.makespan_ns, 2356);
        assert_eq!(r.events[0].finish_ns, 200);
        assert_eq!(r.transfers[0].start_ns, 200);
        assert_eq!((r.events[1].start_ns, r.events[1].finish_ns), (1253, 1303));
        assert_eq!(r.events[2].finish_ns, r.transfers[2].start_ns);
        assert_eq!(r.critical_path[0].id, "prepare");
        verify_path(&r);
        let chrome: serde_json::Value =
            serde_json::from_str(&export(&r, "perfetto").unwrap()).unwrap();
        let sync = chrome["traceEvents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == "barrier")
            .unwrap();
        assert_eq!(sync["ph"], "i");
        assert_eq!(sync["ts"], 1.303);
        assert!(export(&r, "dot")
            .unwrap()
            .contains("\"wait\" -> \"barrier\""));
        assert_eq!(export(&r, "graphml").unwrap().matches("<node ").count(), 6);
    }
}
