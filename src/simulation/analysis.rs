//! Diagnose timing and link usage from a complete simulation report.
use super::{
    plan::prepare, simulate_summary, topology::Topology, CriticalSegment, Hop, LinkMetrics,
    LocalEvent, LocalKind, Model, Network, Plan, RunResult,
};
use serde::{Deserialize, Serialize, Serializer};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, HashMap, HashSet},
};

#[derive(Default, Serialize)]
pub struct PathBreakdown {
    pub propagation_ns: u64,
    pub serialization_ns: u64,
    pub queueing_ns: u64,
    pub local_ns: u64,
    pub transfer_ns: u64,
    pub segments: usize,
    pub transfers: usize,
    pub by_threadblock: Vec<(String, usize)>,
    pub threadblock_steps: usize,
    pub cross_rank_steps: usize,
    pub link_releases: usize,
}

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct SegmentTime {
    pub propagation_ns: u64,
    pub serialization_ns: u64,
    pub queueing_ns: u64,
    pub local_ns: u64,
    pub transfer_ns: u64,
}

impl std::ops::AddAssign for SegmentTime {
    fn add_assign(&mut self, rhs: Self) {
        self.propagation_ns += rhs.propagation_ns;
        self.serialization_ns += rhs.serialization_ns;
        self.queueing_ns += rhs.queueing_ns;
        self.local_ns += rhs.local_ns;
        self.transfer_ns += rhs.transfer_ns;
    }
}

enum SegmentSource<'a> {
    Local,
    Transfer,
    Hop(&'a Hop),
}

fn segment_times(result: &RunResult) -> Result<Vec<SegmentTime>, String> {
    let transfers: HashMap<_, _> = result
        .transfers
        .iter()
        .map(|t| (t.transfer.id.as_str(), t))
        .collect();
    let origin = |seg: &CriticalSegment| {
        let Some(transfer) = transfers.get(seg.id.as_str()) else {
            return Ok(SegmentSource::Local);
        };
        let Some(hops) = &transfer.hops else {
            return Ok(SegmentSource::Transfer);
        };
        hops.iter()
            .find(|h| h.src == seg.src && h.dst == seg.dst && h.start_ns == seg.start_ns)
            .map(SegmentSource::Hop)
            .ok_or_else(|| format!("critical segment {} has no matching hop", seg.id))
    };
    let path = &result.critical_path;
    let sources = path.iter().map(origin).collect::<Result<Vec<_>, _>>()?;
    let mut times = Vec::with_capacity(path.len());
    for (i, (seg, source)) in path.iter().zip(&sources).enumerate() {
        let elapsed = seg
            .end_ns
            .checked_sub(seg.start_ns)
            .ok_or_else(|| format!("critical segment {} ends before it starts", seg.id))?;
        let mut time = SegmentTime::default();
        match source {
            SegmentSource::Local => time.local_ns = elapsed,
            SegmentSource::Transfer => time.transfer_ns = elapsed,
            SegmentSource::Hop(hop) => {
                let blocked_next = path.get(i + 1).is_some_and(|next| {
                    next.id != seg.id
                        && next.start_ns == seg.end_ns
                        && matches!(&sources[i + 1], SegmentSource::Hop(h) if h.queue_wait_ns > 0)
                });
                if blocked_next {
                    time.queueing_ns = elapsed;
                } else {
                    time.serialization_ns =
                        seg.end_ns.min(hop.tx_end_ns).saturating_sub(seg.start_ns);
                    time.propagation_ns = elapsed - time.serialization_ns;
                }
            }
        }
        times.push(time);
    }
    Ok(times)
}

pub fn classify_critical_path(result: &RunResult) -> Result<PathBreakdown, String> {
    summarize_path(result, &segment_times(result)?)
}

fn summarize_path(result: &RunResult, times: &[SegmentTime]) -> Result<PathBreakdown, String> {
    let mut path = PathBreakdown {
        segments: times.len(),
        ..PathBreakdown::default()
    };
    let mut transfer_ids = HashSet::new();
    let mut counts = BTreeMap::new();
    for (i, (seg, time)) in result.critical_path.iter().zip(times).enumerate() {
        path.propagation_ns += time.propagation_ns;
        path.serialization_ns += time.serialization_ns;
        path.queueing_ns += time.queueing_ns;
        path.local_ns += time.local_ns;
        path.transfer_ns += time.transfer_ns;
        if time.local_ns == 0 {
            transfer_ids.insert(seg.id.as_str());
        }
        if let Some(prefix) = threadblock_prefix(&seg.id) {
            *counts.entry(prefix).or_insert(0) += 1;
        }
        if let Some(next) = result
            .critical_path
            .get(i + 1)
            .filter(|next| next.id != seg.id)
        {
            if time.queueing_ns > 0 {
                path.link_releases += 1;
            } else if let (Some(a), Some(b)) =
                (threadblock_prefix(&seg.id), threadblock_prefix(&next.id))
            {
                path.threadblock_steps += usize::from(a == b);
                path.cross_rank_steps += usize::from(a.split('/').next() != b.split('/').next());
            }
        }
    }
    let total = path.propagation_ns
        + path.serialization_ns
        + path.queueing_ns
        + path.local_ns
        + path.transfer_ns;
    if total != result.makespan_ns {
        return Err(format!(
            "critical path accounts for {total} ns, expected {} ns",
            result.makespan_ns
        ));
    }
    path.transfers = transfer_ids.len();
    path.by_threadblock = counts
        .into_iter()
        .map(|(prefix, n)| (prefix.to_owned(), n))
        .collect();
    path.by_threadblock.sort_by_key(|(_, n)| Reverse(*n));
    Ok(path)
}

pub(crate) fn threadblock_prefix(id: &str) -> Option<&str> {
    let (prefix, index) = id.rsplit_once('/')?;
    let (rank, block) = prefix.split_once('/')?;
    rank.strip_prefix('r')?.parse::<usize>().ok()?;
    block.strip_prefix("tb")?.parse::<usize>().ok()?;
    index.split('#').next()?.parse::<usize>().ok()?;
    Some(&id[..prefix.len() + 1])
}

#[derive(Serialize)]
pub struct Chain {
    pub prefix: String,
    pub transfers: usize,
    pub idle_ns: u64,
    pub queue_wait_ns: u64,
    pub wait_stall_ns: u64,
    pub finish_ns: u64,
}

pub fn threadblock_chains(result: &RunResult) -> Result<Vec<Chain>, String> {
    let schedule = no_contention_schedule(&result.network, &plan_from_report(result))?;
    Ok(chains(result, &schedule.duration))
}

fn chains(result: &RunResult, duration: &[u64]) -> Vec<Chain> {
    let activities = result.activities();
    let group = |id: &str, rank| {
        threadblock_prefix(id).map_or_else(|| format!("rank{rank}"), str::to_owned)
    };
    let prefixes: HashMap<_, _> = activities
        .iter()
        .map(|op| (op.id, (group(op.id, op.src), op.finish_ns)))
        .collect();
    let mut chains = BTreeMap::new();
    for (op, &idle) in activities.iter().zip(duration) {
        let prefix = &prefixes[op.id].0;
        let chain = chains.entry(prefix).or_insert_with(|| Chain {
            prefix: prefix.clone(),
            transfers: 0,
            idle_ns: 0,
            queue_wait_ns: 0,
            wait_stall_ns: 0,
            finish_ns: 0,
        });
        chain.finish_ns = chain.finish_ns.max(op.finish_ns);
        if op.bytes.is_some() {
            chain.transfers += 1;
            chain.idle_ns += idle;
            chain.queue_wait_ns += op.queue_wait_ns.unwrap_or_default();
        } else if op.kind == "wait" {
            let prior_finish = op
                .after
                .iter()
                .filter_map(|id| prefixes.get(id.as_str()))
                .filter(|(prior, _)| prior == prefix)
                .map(|(_, finish)| *finish)
                .max()
                .unwrap_or_default();
            chain.wait_stall_ns += op.start_ns.saturating_sub(prior_finish);
        }
    }
    let mut chains: Vec<_> = chains.into_values().collect();
    chains.sort_by_key(|chain| Reverse(chain.finish_ns));
    chains
}

#[derive(Serialize)]
pub struct LinkSummary {
    pub available: usize,
    pub used: usize,
    pub busiest: Option<LinkMetrics>,
    pub total_busy_ns: u64,
    pub mean_busy_ns: u64,
    pub unused_count: usize,
    pub unused: Vec<(usize, usize)>,
    pub timeline_percent: [u64; 10],
}

pub fn link_summary(result: &RunResult) -> Option<LinkSummary> {
    let links = result.links.as_ref()?;
    let available = match &result.network {
        Network::Dimensions(d) => match d.topology.as_slice() {
            [Topology::FullyConnected] => result.rank_count * (result.rank_count - 1),
            [Topology::Ring] if result.rank_count == 2 => 2,
            [Topology::Ring | Topology::Switch] => 2 * result.rank_count,
            _ => return None,
        },
        Network::Fabric(fabric) => fabric.links.len(),
    };
    let used: HashSet<_> = links.iter().map(|link| (link.src, link.dst)).collect();
    let unused = match &result.network {
        Network::Dimensions(d) if d.topology == [Topology::FullyConnected] => (0..result
            .rank_count)
            .flat_map(|src| (0..result.rank_count).map(move |dst| (src, dst)))
            .filter(|(src, dst)| src != dst && !used.contains(&(*src, *dst)))
            .take(20)
            .collect(),
        Network::Fabric(fabric) => fabric
            .links
            .iter()
            .map(|edge| (edge.src, edge.dst))
            .filter(|edge| !used.contains(edge))
            .take(20)
            .collect(),
        _ => vec![],
    };
    let total_busy_ns = links.iter().map(|link| link.busy_ns).sum::<u64>();
    Some(LinkSummary {
        available,
        used: used.len(),
        busiest: links
            .iter()
            .min_by_key(|link| (Reverse(link.busy_ns), link.src, link.dst))
            .cloned(),
        total_busy_ns,
        mean_busy_ns: total_busy_ns
            .checked_div(available as u64)
            .unwrap_or_default(),
        unused_count: available.saturating_sub(used.len()),
        unused,
        timeline_percent: link_timeline(result, available),
    })
}

fn link_timeline(result: &RunResult, available: usize) -> [u64; 10] {
    if result.makespan_ns == 0 || available == 0 {
        return [0; 10];
    }
    let width = result.makespan_ns as f64 / 10.0;
    let mut busy = [0.0; 10];
    for hop in result
        .transfers
        .iter()
        .flat_map(|t| t.hops.iter().flatten())
    {
        for (i, total) in busy.iter_mut().enumerate() {
            let start = (hop.start_ns as f64).max(i as f64 * width);
            let end = (hop.tx_end_ns as f64).min((i + 1) as f64 * width);
            *total += (end - start).max(0.0);
        }
    }
    busy.map(|ns| (100.0 * ns / (available as f64 * width)).round() as u64)
}

pub(crate) struct NoContention {
    pub prepared: super::PreparedPlan,
    pub duration: Vec<u64>,
    pub start: Vec<u64>,
    pub predecessor: Vec<Option<usize>>,
    pub topological_index: Vec<usize>,
    pub last: usize,
    pub makespan_ns: u64,
}

pub(crate) fn no_contention_schedule(
    network: &Network,
    plan: &Plan,
) -> Result<NoContention, String> {
    // Only the analytical model has routes for multidimensional networks.
    let model = match network {
        Network::Dimensions(d) if d.topology.len() > 1 => Model::CongestionUnaware,
        _ => Model::CongestionAware,
    };
    let prepared = prepare(network, plan, model)?;
    let size = prepared.tasks.len();
    let mut start = vec![0; size];
    let mut predecessor = vec![None; size];
    let mut topological_index = vec![0; size];
    let mut makespan_ns = 0;
    let mut last = 0;
    for (index, &i) in prepared.order.iter().enumerate() {
        topological_index[i] = index;
        let task = &prepared.tasks[i];
        let finish = start[i] + task.route.duration_bound;
        if (finish, Reverse(i)) > (makespan_ns, Reverse(last)) {
            makespan_ns = finish;
            last = i;
        }
        for &next in &task.successors {
            if finish > start[next]
                || (finish == start[next] && predecessor[next].is_none_or(|prior| i < prior))
            {
                start[next] = finish;
                predecessor[next] = Some(i);
            }
        }
    }
    let duration = prepared
        .tasks
        .iter()
        .map(|t| t.route.duration_bound)
        .collect();
    Ok(NoContention {
        prepared,
        duration,
        start,
        predecessor,
        topological_index,
        last,
        makespan_ns,
    })
}

pub fn no_contention_makespan(network: &Network, plan: &Plan) -> Result<u64, String> {
    Ok(no_contention_schedule(network, plan)?.makespan_ns)
}

pub fn plan_from_report(result: &RunResult) -> Plan {
    Plan {
        transfers: result
            .transfers
            .iter()
            .map(|t| t.transfer.clone())
            .collect(),
        events: result.events.iter().map(|e| e.event.clone()).collect(),
    }
}

pub fn scale_network(
    network: &Network,
    latency_scale: f64,
    bandwidth_scale: f64,
) -> Result<Network, String> {
    if !latency_scale.is_finite() || latency_scale < 0.0 {
        return Err("latency_scale must be finite and >= 0".into());
    }
    if !bandwidth_scale.is_finite() || bandwidth_scale <= 0.0 {
        return Err("bandwidth_scale must be finite and > 0".into());
    }
    let mut scaled = network.clone();
    match &mut scaled {
        Network::Dimensions(d) => {
            d.latency.iter_mut().for_each(|ns| *ns *= latency_scale);
            d.bandwidth.iter_mut().for_each(|bw| *bw *= bandwidth_scale);
        }
        Network::Fabric(f) => {
            for edge in &mut f.links {
                edge.latency *= latency_scale;
                edge.bandwidth *= bandwidth_scale;
            }
        }
    }
    Ok(scaled)
}

pub fn with_sync_latency(plan: &Plan, ns: u64) -> Plan {
    let mut modified = plan.clone();
    if ns == 0 {
        return modified;
    }
    let signals: HashMap<_, _> = plan
        .events
        .iter()
        .filter(|event| matches!(event.kind, LocalKind::Sync))
        .map(|event| (event.id.as_str(), event.rank))
        .collect();
    let existing: HashMap<_, _> = plan
        .events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| {
            if !matches!(event.kind, LocalKind::SignalDelay) {
                return None;
            }
            let (signal, wait) = event.id.rsplit_once('~')?;
            (event.after == [signal] && signals.get(signal).is_some_and(|&rank| rank != event.rank))
                .then_some((event.id.as_str(), (index, wait)))
        })
        .collect();
    let mut delays = Vec::new();
    let mut extend = Vec::new();
    for wait in modified
        .events
        .iter_mut()
        .filter(|event| matches!(event.kind, LocalKind::Wait))
    {
        for parent in &mut wait.after {
            if signals
                .get(parent.as_str())
                .is_some_and(|&rank| rank != wait.rank)
            {
                let id = format!("{parent}~{}", wait.id);
                delays.push(LocalEvent {
                    id: id.clone(),
                    kind: LocalKind::SignalDelay,
                    rank: wait.rank,
                    duration_ns: ns,
                    after: vec![std::mem::replace(parent, id)],
                });
            } else if let Some(&(index, expected_wait)) = existing.get(parent.as_str()) {
                if wait.id == expected_wait {
                    extend.push(index);
                }
            }
        }
    }
    for index in extend {
        let event = &mut modified.events[index];
        event.duration_ns = event.duration_ns.saturating_add(ns);
    }
    modified.events.extend(delays);
    modified
}

pub fn whatif(
    network: &Network,
    plan: &Plan,
    model: Model,
    latency_scale: f64,
    bandwidth_scale: f64,
    sync_latency_ns: u64,
) -> Result<u64, String> {
    let network = scale_network(network, latency_scale, bandwidth_scale)?;
    if sync_latency_ns == 0 {
        return Ok(simulate_summary(&network, plan, model)?.makespan_ns);
    }
    let plan = with_sync_latency(plan, sync_latency_ns);
    Ok(simulate_summary(&network, &plan, model)?.makespan_ns)
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct WhatIf {
    pub latency_scale: f64,
    pub bandwidth_scale: f64,
    pub sync_latency_ns: u64,
}

impl Default for WhatIf {
    fn default() -> Self {
        Self {
            latency_scale: 1.0,
            bandwidth_scale: 1.0,
            sync_latency_ns: 0,
        }
    }
}

impl WhatIf {
    pub fn run(self, network: &Network, plan: &Plan, model: Model) -> Result<u64, String> {
        whatif(
            network,
            plan,
            model,
            self.latency_scale,
            self.bandwidth_scale,
            self.sync_latency_ns,
        )
    }
}

#[derive(Serialize)]
pub struct Sensitivity {
    pub latency_zero_ns: u64,
    pub bandwidth_x2_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port_issue_x2_ns: Option<u64>,
}

pub fn sensitivity(network: &Network, plan: &Plan, model: Model) -> Result<Sensitivity, String> {
    let port_issue_x2_ns = network
        .op_costs()
        .port_channel
        .filter(|_| {
            plan.events
                .iter()
                .any(|event| matches!(event.kind, LocalKind::Issue))
        })
        .map(|cost| {
            let mut slower = plan.clone();
            for event in slower
                .events
                .iter_mut()
                .filter(|event| matches!(event.kind, LocalKind::Issue))
            {
                event.duration_ns = (2.0 * cost.issue_ns).round() as u64;
            }
            super::simulate_summary(network, &slower, model).map(|score| score.makespan_ns)
        })
        .transpose()?;
    Ok(Sensitivity {
        latency_zero_ns: whatif(network, plan, model, 0.0, 1.0, 0)?,
        bandwidth_x2_ns: whatif(network, plan, model, 1.0, 2.0, 0)?,
        port_issue_x2_ns,
    })
}

#[derive(Serialize)]
pub struct Analysis {
    pub makespan_ns: u64,
    pub no_contention_ns: u64,
    pub critical_path: PathBreakdown,
    #[serde(serialize_with = "chain_summary")]
    pub chains: Vec<Chain>,
    pub links: Option<LinkSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cross_node_traffic: Option<super::report::CrossNodeTraffic>,
    #[serde(skip)]
    pub(crate) segment_times: Vec<SegmentTime>,
}

fn chain_summary<S: Serializer>(chains: &[Chain], serializer: S) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct Summary<'a> {
        count: usize,
        top: &'a [Chain],
    }
    Summary {
        count: chains.len(),
        top: &chains[..chains.len().min(10)],
    }
    .serialize(serializer)
}

pub fn analyze(result: &RunResult, plan: &Plan) -> Result<Analysis, String> {
    let schedule = no_contention_schedule(&result.network, plan)?;
    analyze_scheduled(result, &schedule)
}

pub(crate) fn analyze_scheduled(
    result: &RunResult,
    schedule: &NoContention,
) -> Result<Analysis, String> {
    let segment_times = segment_times(result)?;
    Ok(Analysis {
        makespan_ns: result.makespan_ns,
        no_contention_ns: schedule.makespan_ns,
        critical_path: summarize_path(result, &segment_times)?,
        chains: chains(result, &schedule.duration),
        links: link_summary(result),
        cross_node_traffic: result.cross_node_traffic,
        segment_times,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::simulate;

    fn fixtures(name: &str) -> (Network, Plan) {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("work/project/demo");
        let network = std::fs::read(root.join("topologies/ring4.yml")).unwrap();
        let plan = std::fs::read(root.join("plans").join(format!("{name}.json"))).unwrap();
        (
            serde_yaml_ng::from_slice(&network).unwrap(),
            serde_json::from_slice(&plan).unwrap(),
        )
    }

    #[test]
    fn broadcast_separates_queueing_from_network_cost() {
        let (network, plan) = fixtures("broadcast");
        let report = simulate(&network, &plan, Model::CongestionAware).unwrap();
        let path = classify_critical_path(&report).unwrap();
        assert_eq!(
            (
                path.propagation_ns,
                path.serialization_ns,
                path.queueing_ns,
                path.local_ns
            ),
            (200, 1906, 953, 0),
        );
        assert_eq!(no_contention_makespan(&network, &plan).unwrap(), 2106);
        let links = link_summary(&report).unwrap();
        assert_eq!((links.available, links.used), (8, 3));
        let busiest = links.busiest.unwrap();
        assert_eq!((busiest.src, busiest.dst, busiest.busy_ns), (0, 1, 1906));
    }

    #[test]
    fn overlap_keeps_local_duration_on_the_path() {
        let (network, plan) = fixtures("overlap");
        let report = simulate(&network, &plan, Model::CongestionAware).unwrap();
        let analysis = analyze(&report, &plan).unwrap();
        let path = analysis.critical_path;
        assert_eq!(
            (
                path.propagation_ns,
                path.serialization_ns,
                path.queueing_ns,
                path.local_ns
            ),
            (200, 1906, 0, 250),
        );
        assert_eq!(analysis.no_contention_ns, 2356);
    }

    #[test]
    fn analytical_report_has_transfer_time_without_links() {
        let (network, plan) = fixtures("broadcast");
        let report = simulate(&network, &plan, Model::CongestionUnaware).unwrap();
        let analysis = analyze(&report, &plan).unwrap();
        let path = analysis.critical_path;
        assert_eq!(path.transfer_ns + path.local_ns, report.makespan_ns);
        assert!(analysis.links.is_none());
    }

    #[test]
    fn counterfactuals_change_only_the_requested_costs() {
        let (network, broadcast) = fixtures("broadcast");
        let model = Model::CongestionAware;
        let changes = sensitivity(&network, &broadcast, model).unwrap();
        assert_eq!(
            (changes.latency_zero_ns, changes.bandwidth_x2_ns),
            (2859, 1628)
        );
        let (_, overlap) = fixtures("overlap");
        assert_eq!(
            simulate_summary(&network, &with_sync_latency(&overlap, 0), model)
                .unwrap()
                .makespan_ns,
            2356
        );
        assert!(scale_network(&network, -1.0, 1.0).is_err());
        assert!(scale_network(&network, 1.0, 0.0).is_err());
    }
}
