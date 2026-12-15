//! Simulation results and the calculations behind their performance metrics.
pub mod export;
pub mod json;

use super::{
    events::{Collector, Hop},
    plan::{LocalEvent, Plan, PreparedPlan, Transfer},
    Model, Network,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Serialize, Deserialize)]
pub struct TransferTrace {
    #[serde(flatten)]
    pub transfer: Transfer,
    pub dimension: Option<usize>,
    pub start_ns: u64,
    pub finish_ns: u64,
    pub duration_ns: u64,
    pub queue_wait_ns: Option<u64>,
    pub hops: Option<Vec<Hop>>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct EventTrace {
    #[serde(flatten)]
    pub event: LocalEvent,
    pub start_ns: u64,
    pub finish_ns: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LinkMetrics {
    pub src: usize,
    pub dst: usize,
    pub bytes: u64,
    pub busy_ns: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_queue_depth: Option<usize>,
    pub utilization: Option<f64>,
    pub queue_wait_ns: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inter_node: Option<bool>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct RankMetrics {
    pub rank: usize,
    pub active_ns: u64,
    pub idle_ns: u64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct CriticalSegment {
    pub id: String,
    pub src: usize,
    pub dst: usize,
    pub start_ns: u64,
    pub end_ns: u64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct RunSummary {
    pub model: Model,
    pub rank_count: usize,
    pub makespan_ns: u64,
    pub payload_bytes: u64,
    pub transfer_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_node_traffic: Option<CrossNodeTraffic>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct CrossNodeTraffic {
    pub bytes: u64,
    pub share: f64,
}

impl CrossNodeTraffic {
    pub(crate) fn measure(network: &Network, plan: &Plan, total: u64) -> Option<Self> {
        let Network::Fabric(fabric) = network else {
            return None;
        };
        fabric.device_nodes.as_ref()?;
        let bytes = plan
            .transfers
            .iter()
            .filter(|flow| {
                let a = fabric.device_for_rank(flow.src);
                let b = fabric.device_for_rank(flow.dst);
                fabric.device_node(a) != fabric.device_node(b)
            })
            .map(|flow| flow.bytes)
            .sum();
        Some(Self {
            bytes,
            share: if total == 0 {
                0.0
            } else {
                bytes as f64 / total as f64
            },
        })
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub struct RunResult {
    pub model: Model,
    pub network: Network,
    pub rank_count: usize,
    pub makespan_ns: u64,
    pub payload_bytes: u64,
    pub transfers: Vec<TransferTrace>,
    #[serde(default)]
    pub events: Vec<EventTrace>,
    pub links: Option<Vec<LinkMetrics>>,
    pub ranks: Vec<RankMetrics>,
    pub critical_path: Vec<CriticalSegment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_node_traffic: Option<CrossNodeTraffic>,
}

impl From<&RunResult> for RunSummary {
    fn from(result: &RunResult) -> Self {
        Self {
            model: result.model,
            rank_count: result.rank_count,
            makespan_ns: result.makespan_ns,
            payload_bytes: result.payload_bytes,
            transfer_count: result.transfers.len(),
            cross_node_traffic: result.cross_node_traffic,
        }
    }
}

pub(super) fn build_report(
    network: &Network,
    plan: &Plan,
    model: Model,
    prepared: PreparedPlan,
    makespan_ns: u64,
    collector: Collector,
) -> Result<RunResult, String> {
    let PreparedPlan {
        tasks,
        rank_count,
        payload_bytes,
        ..
    } = prepared;
    let Collector {
        timings,
        queue_peaks,
    } = collector;
    let aware = model == Model::CongestionAware;
    let mut transfers = Vec::with_capacity(plan.transfers.len());
    let mut events = Vec::with_capacity(plan.events.len());
    for (i, timing) in timings.into_iter().enumerate() {
        let finish = timing.finish.ok_or("missing native task completion")?;
        if let Some(transfer) = plan.transfers.get(i) {
            let route = &tasks[i].route;
            if timing.hops.len() != route.hop_count {
                return Err("missing native link trace".into());
            }
            transfers.push(TransferTrace {
                transfer: transfer.clone(),
                dimension: route.dimension,
                start_ns: timing.start,
                finish_ns: finish,
                duration_ns: finish - timing.start,
                queue_wait_ns: aware.then(|| timing.hops.iter().map(|hop| hop.queue_wait_ns).sum()),
                hops: aware.then_some(timing.hops),
            });
        } else {
            events.push(EventTrace {
                event: plan.events[i - plan.transfers.len()].clone(),
                start_ns: timing.start,
                finish_ns: finish,
            });
        }
    }
    let mut result = RunResult {
        model,
        network: network.clone(),
        rank_count,
        makespan_ns,
        payload_bytes,
        transfers,
        events,
        links: None,
        ranks: vec![],
        critical_path: vec![],
        cross_node_traffic: CrossNodeTraffic::measure(network, plan, payload_bytes),
    };
    summarize(&mut result, &queue_peaks)?;
    Ok(result)
}

/// Borrowed view of the common DAG for performance analysis and file export.
pub(crate) struct Activity<'a> {
    pub id: &'a str,
    pub after: &'a [String],
    pub src: usize,
    pub dst: usize,
    pub kind: &'static str,
    pub bytes: Option<u64>,
    pub hops: Option<&'a [Hop]>,
    pub start_ns: u64,
    pub finish_ns: u64,
    pub queue_wait_ns: Option<u64>,
}
impl RunResult {
    pub(crate) fn activities(&self) -> Vec<Activity<'_>> {
        self.transfers
            .iter()
            .map(|t| Activity {
                id: &t.transfer.id,
                after: &t.transfer.after,
                src: t.transfer.src,
                dst: t.transfer.dst,
                kind: "transfer",
                bytes: Some(t.transfer.bytes),
                hops: t.hops.as_deref(),
                start_ns: t.start_ns,
                finish_ns: t.finish_ns,
                queue_wait_ns: t.queue_wait_ns,
            })
            .chain(self.events.iter().map(|e| Activity {
                id: &e.event.id,
                after: &e.event.after,
                src: e.event.rank,
                dst: e.event.rank,
                kind: e.event.kind.name(),
                bytes: None,
                hops: None,
                start_ns: e.start_ns,
                finish_ns: e.finish_ns,
                queue_wait_ns: None,
            }))
            .collect()
    }
}

type LinkReleases = HashMap<(usize, usize, u64), (usize, usize)>;

// Trace the event that actually released a dependency or an occupied link.
// A blocking predecessor contributes up to link release, which can precede arrival.
fn critical_path(
    ops: &[Activity<'_>],
    releases: &LinkReleases,
) -> Result<Vec<CriticalSegment>, String> {
    let indices: HashMap<_, _> = ops.iter().enumerate().map(|(i, o)| (o.id, i)).collect();
    let mut index = ops
        .iter()
        .enumerate()
        .max_by_key(|(_, t)| t.finish_ns)
        .unwrap()
        .0;
    let mut end = ops[index].finish_ns;
    let mut count = ops[index].hops.map_or(0, |h| h.len());
    let mut path = vec![];
    loop {
        let op = &ops[index];
        let (src, dst, start) = if let Some(hops) = &op.hops {
            count -= 1;
            let h = &hops[count];
            (h.src, h.dst, h.start_ns)
        } else {
            (op.src, op.dst, op.start_ns)
        };
        if end > start {
            path.push(CriticalSegment {
                id: op.id.to_owned(),
                src,
                dst,
                start_ns: start,
                end_ns: end,
            });
        }
        end = start;
        if let Some(hops) = &op.hops {
            if hops[count].queue_wait_ns > 0 {
                let &(prior, hop) = releases
                    .get(&(src, dst, start))
                    .ok_or("missing link release in trace")?;
                index = prior;
                count = hop + 1;
                continue;
            }
            if count > 0 {
                continue;
            }
        }
        if op.after.is_empty() {
            break;
        }
        index = op
            .after
            .iter()
            .map(|id| indices[id.as_str()])
            .find(|&i| ops[i].finish_ns == end)
            .ok_or("missing dependency completion in trace")?;
        count = ops[index].hops.map_or(0, |h| h.len());
    }
    path.reverse();
    Ok(path)
}

fn summarize(
    result: &mut RunResult,
    queue_peaks: &BTreeMap<(usize, usize), usize>,
) -> Result<(), String> {
    let span = result.makespan_ns;
    let mut links = BTreeMap::new();
    let mut intervals: BTreeMap<usize, Vec<(u64, u64)>> = BTreeMap::new();
    let mut releases = LinkReleases::new();
    for (i, op) in result.transfers.iter().enumerate() {
        for rank in [op.transfer.src, op.transfer.dst] {
            intervals
                .entry(rank)
                .or_default()
                .push((op.start_ns, op.finish_ns));
        }
        for (j, hop) in op.hops.iter().flatten().enumerate() {
            let (src, dst) = (hop.src, hop.dst);
            let link = links.entry((src, dst)).or_insert_with(|| LinkMetrics {
                src,
                dst,
                bytes: 0,
                busy_ns: 0,
                peak_queue_depth: Some(*queue_peaks.get(&(src, dst)).unwrap_or(&0)),
                queue_wait_ns: 0,
                utilization: None,
                inter_node: match &result.network {
                    Network::Fabric(fabric) if fabric.device_nodes.is_some() => {
                        let a = fabric.device_node(src);
                        Some(a.is_none() || a != fabric.device_node(dst))
                    }
                    _ => None,
                },
            });
            link.bytes += op.transfer.bytes;
            link.busy_ns += hop.tx_end_ns - hop.start_ns;
            link.queue_wait_ns = link
                .queue_wait_ns
                .checked_add(hop.queue_wait_ns)
                .ok_or("cumulative link wait overflow")?;
            if hop.tx_end_ns > hop.start_ns {
                releases.insert((src, dst, hop.tx_end_ns), (i, j));
            }
        }
    }
    for e in &result.events {
        intervals
            .entry(e.event.rank)
            .or_default()
            .push((e.start_ns, e.finish_ns));
    }
    if result.model == Model::CongestionAware {
        result.links = Some(
            links
                .into_values()
                .map(|mut l| {
                    l.utilization = (span > 0).then(|| l.busy_ns as f64 / span as f64);
                    l
                })
                .collect(),
        );
    }
    for (rank, mut windows) in intervals {
        windows.sort_unstable();
        let (mut active, mut last) = (0, 0);
        for (a, b) in windows {
            if b > last {
                active += b - a.max(last);
                last = b;
            }
        }
        result.ranks.push(RankMetrics {
            rank,
            active_ns: active,
            idle_ns: span - active,
        });
    }
    result.critical_path = critical_path(&result.activities(), &releases)?;
    Ok(())
}
