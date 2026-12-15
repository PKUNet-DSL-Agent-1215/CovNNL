//! Shared inputs and observations for network backends.
mod bottleneck;
mod flow;
mod packet;
mod trace;

use self::{
    flow::Flow,
    packet::{DomainIssue, Packet, PacketDiagnostics},
};
use super::{
    astra,
    events::EventKind,
    plan::prepare,
    topology::{Device, Edge, Fabric, Topology},
    Model, Network, Plan,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{borrow::Cow, path::Path, str::FromStr};

pub use self::{
    flow::{Congestion, EcnProxy, FlowProfile},
    packet::PacketOptions,
    trace::write_trace,
};
pub use super::plan::{ExecutionTask, Route};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Fidelity {
    Longest,
    Flow,
    Packet,
    Fifo,
}

impl FromStr for Fidelity {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        match name {
            "longest" => Ok(Self::Longest),
            "flow" => Ok(Self::Flow),
            "packet" => Ok(Self::Packet),
            "fifo" => Ok(Self::Fifo),
            _ => Err(format!("unknown network backend: {name}")),
        }
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TaskMetadata {
    pub id: Option<String>,
    pub name: Option<String>,
    pub algorithm: Option<String>,
    pub chunk_id: Option<usize>,
    pub channel: Option<usize>,
    pub protocol: Option<String>,
    pub op_type: Option<String>,
    pub flops: Option<u64>,
    pub compute_floor_ns: Option<u64>,
    pub hbm_floor_ns: Option<u64>,
    pub hbm_bytes: Option<u64>,
}

/// A routed, expanded DAG. Indices are stable across backends, including replay.
pub struct FlowList<'a> {
    pub tasks: &'a [ExecutionTask],
    pub metadata: &'a [TaskMetadata],
    pub plan_id: &'a str,
}

impl FlowList<'_> {
    pub fn id(&self, index: usize) -> Cow<'_, str> {
        self.metadata
            .get(index)
            .and_then(|entry| entry.id.as_deref())
            .map_or_else(|| Cow::Owned(index.to_string()), Cow::Borrowed)
    }

    fn dependencies(&self) -> Vec<Vec<usize>> {
        let mut parents = vec![vec![]; self.tasks.len()];
        for (parent, task) in self.tasks.iter().enumerate() {
            for &child in &task.successors {
                parents[child].push(parent);
            }
        }
        parents
    }
}

#[derive(Clone, Copy, Default)]
pub struct Capture {
    pub trace: bool,
    pub stages: bool,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct Exposure {
    pub s5_byte_share: f64,
    pub s6_stages: usize,
    pub ecmp_spread_ns: u64,
    pub ecmp_median_ns: u64,
    pub ecmp_samples_ns: Vec<u64>,
    pub peak_active_flows: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<RecoveryExposure>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct RecoveryExposure {
    pub estimated_queue_bytes: u64,
    pub eligible_flows: usize,
}

#[derive(Debug, Default)]
pub struct Observation {
    pub model_branch: String,
    pub bottleneck_link: Option<[usize; 2]>,
    pub queue_depth: Option<u64>,
    pub congestion: Option<serde_json::Value>,
    pub ideal_ns: Option<u64>,
    pub acknowledgement_ns: Option<u64>,
    packet_route: Option<packet::PacketRoute>,
    data_end_ns: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct Stage {
    pub start_ns: u64,
    pub end_ns: u64,
    pub fan_in: usize,
    pub utilization: f64,
    pub reasons: Vec<StageReason>,
    pub estimated_queue_bytes: Option<u64>,
    pub flows: Vec<StageFlow>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StageReason {
    FanInOutsideFit,
    UtilizationOutsideFit,
    PfcRisk,
    CongestionOutsideFit,
    RecoveryUnavailable,
}

#[derive(Debug, Serialize)]
pub struct StageFlow {
    pub id: String,
    pub src: i32,
    pub dst: i32,
    pub bytes_remaining: f64,
    pub route: Vec<usize>,
}

#[derive(Debug)]
pub struct NetworkRun {
    pub makespan_ns: u64,
    pub times: Vec<[u64; 2]>,
    pub exposure: Exposure,
    pub observations: Vec<Observation>,
    pub stages: Vec<Stage>,
    pub out_of_domain: Option<DomainIssue>,
    pub packet: Option<PacketDiagnostics>,
    packet_links: Vec<packet::PacketLink>,
    bottlenecks: Option<serde_json::Value>,
}

impl NetworkRun {
    fn empty(size: usize, capture: Capture) -> Self {
        Self {
            makespan_ns: 0,
            times: vec![[0, 0]; size],
            exposure: Exposure::default(),
            observations: if capture.trace {
                (0..size).map(|_| Observation::default()).collect()
            } else {
                Vec::new()
            },
            stages: Vec::new(),
            out_of_domain: None,
            packet: None,
            packet_links: Vec::new(),
            bottlenecks: None,
        }
    }

    pub fn packet_receipt(&self, output: &mut serde_json::Value) {
        output["status"] = serde_json::json!(if self.out_of_domain.is_none() {
            "confirmed"
        } else {
            "unconfirmed"
        });
        output["out_of_domain"] = serde_json::json!(self.out_of_domain);
        output["packet"] = serde_json::json!(self.packet);
        if let Some(report) = &self.bottlenecks {
            output["bottlenecks"] = report.clone();
        }
        if self.out_of_domain.is_some() {
            output["makespan_ns"] = serde_json::Value::Null;
        }
    }

    pub fn packet_bottlenecks(&self, list: &FlowList<'_>) -> Result<serde_json::Value, String> {
        if self.out_of_domain.is_some() {
            Ok(serde_json::Value::Null)
        } else {
            bottleneck::analyze(list, self)
        }
    }
}

pub trait NetworkBackend {
    fn run(&self, list: &FlowList<'_>, capture: Capture) -> Result<NetworkRun, String>;
}

pub fn backend<'a>(
    fidelity: Fidelity,
    network: &'a Network,
    list: &FlowList<'_>,
    profile: &FlowProfile,
) -> Result<Box<dyn NetworkBackend + 'a>, String> {
    backend_with_packet(fidelity, network, list, profile, &PacketOptions::default())
}

pub fn backend_with_packet<'a>(
    fidelity: Fidelity,
    network: &'a Network,
    list: &FlowList<'_>,
    profile: &FlowProfile,
    packet: &PacketOptions,
) -> Result<Box<dyn NetworkBackend + 'a>, String> {
    match fidelity {
        Fidelity::Fifo => Ok(Box::new(Fifo { network })),
        Fidelity::Flow | Fidelity::Longest => {
            Ok(Box::new(Flow::new(network, list, profile, fidelity)?))
        }
        Fidelity::Packet => Ok(Box::new(Packet::new(network, packet.clone()))),
    }
}

struct Fifo<'a> {
    network: &'a Network,
}

impl NetworkBackend for Fifo<'_> {
    fn run(&self, list: &FlowList<'_>, capture: Capture) -> Result<NetworkRun, String> {
        let mut run = NetworkRun::empty(list.tasks.len(), capture);
        let mut done = 0;
        let mut peak_queues = vec![0; run.observations.len()];
        run.makespan_ns = astra::run(
            self.network,
            Model::CongestionAware,
            list.tasks,
            &mut |batch| {
                for event in batch.unwrap_or_default() {
                    match event.kind {
                        EventKind::TaskStart => run.times[event.task][0] = event.time_ns,
                        EventKind::TaskFinish => {
                            run.times[event.task][1] = event.time_ns;
                            done += 1;
                        }
                        EventKind::LinkRequest | EventKind::Enqueue if capture.trace => {
                            let depth = event.queue_depth as u64;
                            if depth >= peak_queues[event.task] {
                                peak_queues[event.task] = depth;
                                run.observations[event.task].bottleneck_link =
                                    Some([event.src as usize, event.dst as usize]);
                            }
                        }
                        _ => {}
                    }
                }
                Ok(())
            },
        )?;
        if done != list.tasks.len() {
            return Err("native run did not finish".into());
        }
        for (index, observation) in run.observations.iter_mut().enumerate() {
            let task = &list.tasks[index];
            observation.model_branch = if task.bytes == 0 { "local" } else { "fifo" }.into();
            if task.bytes > 0 {
                observation.ideal_ns =
                    (task.route.duration_bound > 0).then_some(task.route.duration_bound);
                observation.queue_depth = observation.bottleneck_link.map(|_| peak_queues[index]);
            }
        }
        Ok(run)
    }
}

/// Materialize single-dimensional routes for backends that model individual links.
fn fabric(network: &Network) -> Result<Cow<'_, Fabric>, String> {
    let dims = match network {
        Network::Fabric(fabric) => return Ok(Cow::Borrowed(fabric)),
        Network::Dimensions(dims) => dims,
    };
    let ([kind], [ranks], [bandwidth], [latency]) = (
        dims.topology.as_slice(),
        dims.npus_count.as_slice(),
        dims.bandwidth.as_slice(),
        dims.latency.as_slice(),
    ) else {
        return Err("this backend requires one dimension or an explicit fabric".into());
    };
    if *ranks < 2 || *ranks >= i32::MAX as usize {
        return Err("npus_count must be >= 2 and fit native device IDs".into());
    }
    let mut devices = vec![Device::Gpu; *ranks];
    let mut links = vec![];
    let mut add = |src, dst| {
        links.push(Edge {
            src,
            dst,
            bandwidth: *bandwidth,
            latency: *latency,
            kind: None,
            endpoint: None,
            legacy_endpoint: dims.endpoint.first().copied(),
        });
    };
    match kind {
        Topology::Ring => {
            for src in 0..*ranks {
                let prev = (src + ranks - 1) % ranks;
                let next = (src + 1) % ranks;
                add(src, next);
                if prev != next {
                    add(src, prev);
                }
            }
        }
        Topology::Switch => {
            devices.push(Device::Switch);
            for src in 0..*ranks {
                add(src, *ranks);
                add(*ranks, src);
            }
        }
        Topology::FullyConnected => {
            for src in 0..*ranks {
                for dst in 0..*ranks {
                    if src != dst {
                        add(src, dst);
                    }
                }
            }
        }
    }
    Ok(Cow::Owned(Fabric {
        devices,
        links,
        rank_devices: None,
        device_nodes: None,
        nodes: None,
        op_costs: dims.op_costs,
    }))
}

pub fn simulate_network(
    network: &Network,
    plan: &Plan,
    fidelity: Fidelity,
    profile: &FlowProfile,
    trace: Option<&Path>,
) -> Result<NetworkRun, String> {
    simulate_network_with_packet(
        network,
        plan,
        fidelity,
        profile,
        &PacketOptions::default(),
        trace,
    )
}

pub fn simulate_network_with_packet(
    network: &Network,
    plan: &Plan,
    fidelity: Fidelity,
    profile: &FlowProfile,
    packet: &PacketOptions,
    trace: Option<&Path>,
) -> Result<NetworkRun, String> {
    simulate_network_captured(network, plan, fidelity, profile, packet, (trace, false))
}

pub fn simulate_packet_with_bottlenecks(
    network: &Network,
    plan: &Plan,
    packet: &PacketOptions,
    trace: Option<&Path>,
) -> Result<NetworkRun, String> {
    simulate_network_captured(
        network,
        plan,
        Fidelity::Packet,
        &FlowProfile::default(),
        packet,
        (trace, true),
    )
}

fn simulate_network_captured(
    network: &Network,
    plan: &Plan,
    fidelity: Fidelity,
    profile: &FlowProfile,
    packet: &PacketOptions,
    (trace, bottlenecks): (Option<&Path>, bool),
) -> Result<NetworkRun, String> {
    let explicit;
    let network = if fidelity != Fidelity::Fifo && matches!(network, Network::Dimensions(_)) {
        explicit = Network::Fabric(fabric(network)?.into_owned());
        &explicit
    } else {
        network
    };
    let prepared = prepare(network, plan, Model::CongestionAware)?;
    let data = serde_json::to_vec(plan).map_err(|err| err.to_string())?;
    let plan_id = format!("{:x}", Sha256::digest(data));
    let mut metadata = Vec::with_capacity(prepared.tasks.len());
    for transfer in &plan.transfers {
        metadata.push(TaskMetadata {
            id: Some(transfer.id.clone()),
            ..TaskMetadata::default()
        });
    }
    for event in &plan.events {
        metadata.push(TaskMetadata {
            id: Some(event.id.clone()),
            op_type: Some(event.kind.name().into()),
            ..TaskMetadata::default()
        });
    }
    let list = FlowList {
        tasks: &prepared.tasks,
        metadata: &metadata,
        plan_id: &plan_id,
    };
    let model = backend_with_packet(fidelity, network, &list, profile, packet)?;
    let mut output = model.run(
        &list,
        Capture {
            trace: trace.is_some() || bottlenecks,
            stages: false,
        },
    )?;
    if bottlenecks {
        output.bottlenecks = Some(output.packet_bottlenecks(&list)?);
    }
    if let Some(path) = trace.filter(|_| output.out_of_domain.is_none()) {
        write_trace(path, fidelity, &list, &output)?;
    }
    Ok(output)
}

fn to_yaml_profile<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, String> {
    use serde_yaml_ng::Value;
    fn values(value: Value) -> Value {
        if let Value::Mapping(mut map) = value {
            if let Some(entry) = map.remove("value") {
                return values(entry);
            }
            return Value::Mapping(
                map.into_iter()
                    .map(|(key, item)| (key, values(item)))
                    .collect(),
            );
        }
        value
    }

    let load = || -> Result<T, Box<dyn std::error::Error>> {
        let mut root: Value = serde_yaml_ng::from_slice(&std::fs::read(path)?)?;
        let profile = match root.as_mapping_mut().and_then(|map| map.remove("flow")) {
            Some(profile) => values(profile),
            None => root,
        };
        Ok(serde_yaml_ng::from_value(profile)?)
    };
    load().map_err(|err| format!("{}: {err}", path.display()))
}

pub fn write_stages(path: &Path, run: &NetworkRun, plan_id: &str) -> Result<(), String> {
    crate::tools::output_files::write_atomic(path, true, |writer| {
        serde_json::to_writer(
            &mut *writer,
            &serde_json::json!({
                "plan_id": plan_id,
                "stages": run.stages,
                "exposure": run.exposure,
            }),
        )?;
        writer.write_all(b"\n")?;
        Ok(())
    })
    .map_err(|err| err.to_string())
}
