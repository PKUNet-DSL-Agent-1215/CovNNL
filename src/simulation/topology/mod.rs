//! Physical topology and normalized link parameters.
mod hardware;

pub(crate) use hardware::generate;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(i32)]
pub enum Topology {
    Ring = 0,
    Switch = 1,
    FullyConnected = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Device {
    #[serde(rename = "GPU")]
    Gpu,
    #[serde(rename = "NIC")]
    Nic,
    NVSwitch,
    Switch,
    PcieSwitch,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PathKind {
    Hccs,
    Pix,
    Phb,
    Sys,
    Roce,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub alpha_us: f64,
    pub beta_ps_per_byte: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<PathKind>,
}

impl Endpoint {
    pub(super) fn validate(self) -> Result<(), &'static str> {
        alpha_beta_to_link(self.alpha_us, self.beta_ps_per_byte).map(|_| ())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct OpCosts {
    pub signal_ns: f64,
    pub port_channel: Option<PortCosts>,
    pub ll_byte_factor: f64,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PortCosts {
    pub issue_ns: f64,
}

impl Default for OpCosts {
    fn default() -> Self {
        Self {
            signal_ns: 0.0,
            port_channel: None,
            ll_byte_factor: 2.0,
        }
    }
}

impl OpCosts {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    fn validate(self) -> Result<Self, String> {
        let issue = self.port_channel.map_or(0.0, |port| port.issue_ns);
        for (name, value, minimum) in [
            ("signal_ns", self.signal_ns, 0.0),
            ("port_channel.issue_ns", issue, 0.0),
            ("ll_byte_factor", self.ll_byte_factor, 1.0),
        ] {
            if !value.is_finite() || value < minimum {
                return Err(format!(
                    "op_costs.{name} must be finite and at least {minimum}"
                ));
            }
        }
        Ok(self)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "NetworkInput")]
pub struct Dimensions {
    pub topology: Vec<Topology>,
    pub npus_count: Vec<usize>,
    pub bandwidth: Vec<f64>,
    pub latency: Vec<f64>,
    #[serde(skip)]
    pub(super) endpoint: Vec<Endpoint>,
    #[serde(skip_serializing_if = "OpCosts::is_default")]
    pub op_costs: OpCosts,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "EdgeInput")]
pub struct Edge {
    pub src: usize,
    pub dst: usize,
    pub bandwidth: f64,
    pub latency: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<PathKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<Endpoint>,
    #[serde(skip)]
    pub(super) legacy_endpoint: Option<Endpoint>,
}

impl Edge {
    pub(super) fn path_kind(&self) -> Option<PathKind> {
        self.kind
            .or(self.endpoint.and_then(|endpoint| endpoint.kind))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeMeta {
    pub id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ranks: Option<Vec<usize>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fabric {
    pub devices: Vec<Device>,
    pub links: Vec<Edge>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank_devices: Option<Vec<usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_nodes: Option<Vec<Option<u32>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodes: Option<Vec<NodeMeta>>,
    #[serde(default, skip_serializing_if = "OpCosts::is_default")]
    pub op_costs: OpCosts,
}

impl Fabric {
    pub(super) fn rank_count(&self) -> usize {
        self.rank_devices.as_ref().map_or_else(
            || {
                self.devices
                    .iter()
                    .filter(|&&kind| kind == Device::Gpu)
                    .count()
            },
            Vec::len,
        )
    }

    pub(crate) fn device_for_rank(&self, rank: usize) -> usize {
        self.rank_devices
            .as_ref()
            .map_or(rank, |devices| devices[rank])
    }

    pub(crate) fn device_node(&self, device: usize) -> Option<u32> {
        self.device_nodes.as_ref()?.get(device).copied().flatten()
    }

    fn validate(&self) -> Result<(), String> {
        let gpus: Vec<_> = self
            .devices
            .iter()
            .enumerate()
            .filter_map(|(i, kind)| (*kind == Device::Gpu).then_some(i))
            .collect();
        if gpus.is_empty() {
            return Err("devices: expected GPU devices".into());
        }
        if let Some(ranks) = &self.rank_devices {
            let mut sorted = ranks.clone();
            sorted.sort_unstable();
            if sorted != gpus {
                return Err("rank_devices must list each GPU device once in rank order".into());
            }
        } else if gpus.iter().copied().ne(0..gpus.len()) {
            return Err("rank_devices is required when GPUs have nonconsecutive device IDs".into());
        }
        let Some(owners) = &self.device_nodes else {
            return if self.nodes.is_none() {
                Ok(())
            } else {
                Err("nodes requires device_nodes".into())
            };
        };
        if owners.len() != self.devices.len()
            || self
                .devices
                .iter()
                .zip(owners)
                .any(|(kind, node)| matches!(kind, Device::Gpu | Device::Nic) && node.is_none())
        {
            return Err(
                "device_nodes needs one entry per device and a node ID for each GPU and NIC".into(),
            );
        }
        let mut members = BTreeMap::<_, Vec<_>>::new();
        for rank in 0..gpus.len() {
            members
                .entry(owners[self.device_for_rank(rank)].unwrap())
                .or_default()
                .push(rank);
        }
        let found: BTreeSet<_> = owners.iter().copied().flatten().collect();
        if found.iter().copied().ne(members.keys().copied()) {
            return Err("each node in device_nodes must own at least one GPU rank".into());
        }
        if let Some(nodes) = &self.nodes {
            let declared: BTreeSet<_> = nodes.iter().map(|node| node.id).collect();
            if declared.len() != nodes.len() || declared != found {
                return Err("nodes must declare each device_nodes ID exactly once".into());
            }
            for node in nodes {
                if let Some(ranks) = &node.ranks {
                    let mut listed = ranks.clone();
                    listed.sort_unstable();
                    if listed != members[&node.id] {
                        return Err(format!(
                            "nodes.{}.ranks disagrees with rank_devices",
                            node.id
                        ));
                    }
                }
            }
        } else if found.iter().copied().ne(0..found.len() as u32) {
            return Err(
                "device_nodes IDs must start at zero or be declared explicitly in nodes".into(),
            );
        }
        for link in &self.links {
            let (a, b) = (link.src, link.dst);
            if a >= owners.len() || b >= owners.len() || a == b {
                return Err(format!("invalid link {a}->{b}"));
            }
            let local = owners[a].is_some() && owners[a] == owners[b];
            let kind = link.path_kind();
            let valid = if local {
                matches!(
                    kind,
                    Some(PathKind::Hccs | PathKind::Pix | PathKind::Phb | PathKind::Sys)
                )
            } else {
                matches!(kind, Some(PathKind::Roce | PathKind::Sys))
            };
            if !valid {
                return Err(format!(
                    "link {a}->{b}: expected a local HCCS/PIX/PHB/SYS or cross-node RoCE/SYS kind"
                ));
            }
            if !local
                && [a, b]
                    .iter()
                    .any(|&device| owners[device].is_some() && self.devices[device] != Device::Nic)
            {
                return Err(format!(
                    "link {a}->{b}: links leaving a node must go through its NIC"
                ));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged, try_from = "NetworkInput")]
pub enum Network {
    Dimensions(Dimensions),
    Fabric(Fabric),
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) enum EndpointSources {
    Dimensions(Vec<Endpoint>),
    Fabric(Vec<(usize, Endpoint)>),
}

impl Network {
    pub fn op_costs(&self) -> &OpCosts {
        match self {
            Self::Dimensions(network) => &network.op_costs,
            Self::Fabric(network) => &network.op_costs,
        }
    }

    pub(crate) fn rank_count(&self) -> Result<usize, String> {
        match self {
            Self::Dimensions(d) => d
                .npus_count
                .iter()
                .try_fold(1usize, |n, &count| n.checked_mul(count))
                .ok_or_else(|| "rank count overflow".into()),
            Self::Fabric(f) => Ok(f.rank_count()),
        }
    }

    pub(crate) fn endpoint_sources(&self) -> Option<EndpointSources> {
        match self {
            Self::Dimensions(d) => {
                (!d.endpoint.is_empty()).then(|| EndpointSources::Dimensions(d.endpoint.clone()))
            }
            Self::Fabric(f) => {
                let edges: Vec<_> = f
                    .links
                    .iter()
                    .enumerate()
                    .filter_map(|(i, edge)| edge.legacy_endpoint.map(|cost| (i, cost)))
                    .collect();
                (!edges.is_empty()).then_some(EndpointSources::Fabric(edges))
            }
        }
    }

    pub(crate) fn restore_endpoint_sources(
        &mut self,
        sources: EndpointSources,
    ) -> Result<(), String> {
        match (self, sources) {
            (Self::Dimensions(d), EndpointSources::Dimensions(costs))
                if costs.len() == d.topology.len() =>
            {
                for cost in &costs {
                    cost.validate()?;
                }
                d.endpoint = costs;
            }
            (Self::Fabric(f), EndpointSources::Fabric(costs)) => {
                for (i, cost) in costs {
                    cost.validate()?;
                    let edge = f.links.get_mut(i).ok_or("invalid cached endpoint link")?;
                    edge.legacy_endpoint = Some(cost);
                }
            }
            _ => return Err("cached endpoint costs disagree with topology".into()),
        }
        Ok(())
    }
}

// A missing field selects a syntax. A present field must contain the declared type.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NetworkInput {
    #[serde(default, deserialize_with = "present")]
    topology: Option<Vec<Topology>>,
    #[serde(default, deserialize_with = "present")]
    npus_count: Option<Vec<usize>>,
    #[serde(default, deserialize_with = "present")]
    bandwidth: Option<Vec<f64>>,
    #[serde(default, deserialize_with = "present")]
    latency: Option<Vec<f64>>,
    #[serde(default, deserialize_with = "present")]
    alpha_us: Option<Vec<f64>>,
    #[serde(default, deserialize_with = "present")]
    beta_ps_per_byte: Option<Vec<f64>>,
    #[serde(default, deserialize_with = "present")]
    devices: Option<Vec<Device>>,
    #[serde(default, deserialize_with = "present")]
    links: Option<Vec<Edge>>,
    #[serde(default, deserialize_with = "present")]
    rank_devices: Option<Vec<usize>>,
    #[serde(default, deserialize_with = "present")]
    device_nodes: Option<Vec<Option<u32>>>,
    #[serde(default, deserialize_with = "present")]
    nodes: Option<Vec<NodeMeta>>,
    #[serde(default)]
    op_costs: OpCosts,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EdgeInput {
    src: usize,
    dst: usize,
    #[serde(default, deserialize_with = "present")]
    bandwidth: Option<f64>,
    #[serde(default, deserialize_with = "present")]
    latency: Option<f64>,
    #[serde(default, deserialize_with = "present")]
    alpha_us: Option<f64>,
    #[serde(default, deserialize_with = "present")]
    beta_ps_per_byte: Option<f64>,
    #[serde(default, deserialize_with = "present")]
    endpoint: Option<Endpoint>,
    #[serde(default, deserialize_with = "present")]
    kind: Option<PathKind>,
}

enum LinkParameters<T> {
    BandwidthLatency(T, T),
    AlphaBeta(T, T),
}

impl<T> LinkParameters<T> {
    fn select(
        bandwidth: Option<T>,
        latency: Option<T>,
        alpha_us: Option<T>,
        beta_ps_per_byte: Option<T>,
    ) -> Result<Self, &'static str> {
        match (bandwidth, latency, alpha_us, beta_ps_per_byte) {
            (Some(bandwidth), Some(latency), None, None) => {
                Ok(Self::BandwidthLatency(bandwidth, latency))
            }
            (None, None, Some(alpha_us), Some(beta_ps_per_byte)) => {
                Ok(Self::AlphaBeta(alpha_us, beta_ps_per_byte))
            }
            _ => Err("provide exactly one parameter pair: bandwidth and latency, or alpha_us and beta_ps_per_byte"),
        }
    }
}

impl TryFrom<NetworkInput> for Network {
    type Error = String;

    fn try_from(input: NetworkInput) -> Result<Self, Self::Error> {
        match input {
            NetworkInput {
                devices: None,
                links: None,
                ..
            } => Dimensions::try_from(input).map(Self::Dimensions),
            NetworkInput {
                devices,
                links,
                topology: None,
                npus_count: None,
                bandwidth: None,
                latency: None,
                alpha_us: None,
                beta_ps_per_byte: None,
                rank_devices,
                device_nodes,
                nodes,
                op_costs,
            } => {
                let fabric = Fabric {
                    devices: devices.ok_or("missing field `devices`")?,
                    links: links.ok_or("missing field `links`")?,
                    rank_devices,
                    device_nodes,
                    nodes,
                    op_costs: op_costs.validate()?,
                };
                fabric.validate()?;
                Ok(Self::Fabric(fabric))
            }
            _ => Err("provide either a dimensional topology or an explicit device graph".into()),
        }
    }
}

impl TryFrom<NetworkInput> for Dimensions {
    type Error = String;

    fn try_from(input: NetworkInput) -> Result<Self, Self::Error> {
        let NetworkInput {
            topology,
            npus_count,
            bandwidth,
            latency,
            alpha_us,
            beta_ps_per_byte,
            devices: None,
            links: None,
            rank_devices: None,
            device_nodes: None,
            nodes: None,
            op_costs,
        } = input
        else {
            return Err("expected a dimensional topology".into());
        };
        let topology = topology.ok_or("missing field `topology`")?;
        let npus_count = npus_count.ok_or("missing field `npus_count`")?;
        let mut endpoint = Vec::new();
        let (bandwidth, latency) =
            match LinkParameters::select(bandwidth, latency, alpha_us, beta_ps_per_byte)? {
                LinkParameters::BandwidthLatency(bandwidth, latency) => (bandwidth, latency),
                LinkParameters::AlphaBeta(mut latency, mut bandwidth) => {
                    if [latency.len(), bandwidth.len()] != [topology.len(); 2] {
                        return Err(
                            "expected one alpha_us and beta_ps_per_byte per topology dimension"
                                .into(),
                        );
                    }
                    for (dimension, (alpha, beta)) in
                        latency.iter_mut().zip(&mut bandwidth).enumerate()
                    {
                        let (rate, delay) = alpha_beta_to_link(*alpha, *beta)
                            .map_err(|error| format!("dimension {dimension}: {error}"))?;
                        endpoint.push(Endpoint {
                            alpha_us: *alpha,
                            beta_ps_per_byte: *beta,
                            kind: None,
                        });
                        *alpha = delay;
                        *beta = rate;
                    }
                    (bandwidth, latency)
                }
            };
        Ok(Self {
            topology,
            npus_count,
            bandwidth,
            latency,
            endpoint,
            op_costs: op_costs.validate()?,
        })
    }
}

impl TryFrom<EdgeInput> for Edge {
    type Error = String;

    fn try_from(input: EdgeInput) -> Result<Self, Self::Error> {
        let EdgeInput {
            src,
            dst,
            bandwidth,
            latency,
            alpha_us,
            beta_ps_per_byte,
            endpoint,
            kind,
        } = input;
        if let Some(endpoint) = endpoint {
            endpoint.validate()?;
            if kind.is_some() && endpoint.kind.is_some() && kind != endpoint.kind {
                return Err(format!(
                    "link {src}->{dst}: kind disagrees with endpoint.kind"
                ));
            }
        }
        let legacy_endpoint = alpha_us
            .zip(beta_ps_per_byte)
            .map(|(alpha_us, beta_ps_per_byte)| Endpoint {
                alpha_us,
                beta_ps_per_byte,
                kind: None,
            });
        if legacy_endpoint.is_some() && endpoint.is_some() {
            return Err(format!("link {src} -> {dst}: supply endpoint costs once"));
        }
        let (bandwidth, latency) =
            LinkParameters::select(bandwidth, latency, alpha_us, beta_ps_per_byte)
                .and_then(|parameters| match parameters {
                    LinkParameters::BandwidthLatency(bandwidth, latency) => {
                        Ok((bandwidth, latency))
                    }
                    LinkParameters::AlphaBeta(alpha, beta) => alpha_beta_to_link(alpha, beta),
                })
                .map_err(|error| format!("link {src} -> {dst}: {error}"))?;
        Ok(Self {
            src,
            dst,
            bandwidth,
            latency,
            kind,
            endpoint,
            legacy_endpoint,
        })
    }
}

const BYTES_PER_GIB: f64 = (1u64 << 30) as f64;

// Same conversion as upstream bw_GBps_to_Bpns. Used to guard the native
// integer clock before submission; reported times come from the event log.
pub(crate) fn bytes_per_ns(bw: f64) -> f64 {
    bw * BYTES_PER_GIB / 1_000_000_000.0
}
pub(crate) fn link_parameters(bw: f64, lat: f64) -> Result<(), String> {
    if !bw.is_finite()
        || bw <= 0.0
        || !bytes_per_ns(bw).is_finite()
        || !lat.is_finite()
        || lat < 0.0
    {
        return Err("expected finite bandwidth > 0 and finite latency >= 0".into());
    }
    Ok(())
}

fn alpha_beta_to_link(alpha_us: f64, beta_ps_per_byte: f64) -> Result<(f64, f64), &'static str> {
    if !alpha_us.is_finite() || alpha_us < 0.0 {
        return Err("alpha_us must be finite and nonnegative");
    }
    if !beta_ps_per_byte.is_finite() || beta_ps_per_byte <= 0.0 {
        return Err("beta_ps_per_byte must be finite and positive");
    }
    let latency = alpha_us * 1_000.0;
    let bandwidth = (1_000_000_000_000.0 / BYTES_PER_GIB) / beta_ps_per_byte;
    link_parameters(bandwidth, latency)
        .map_err(|_| "alpha_us or beta_ps_per_byte exceeds the supported link parameter range")?;
    Ok((bandwidth, latency))
}

#[cfg(test)]
mod tests {
    use super::Network;
    use crate::{
        simulation::{simulate, Model, Plan},
        SimulationRequest,
    };
    use serde_json::json;

    #[test]
    fn alpha_beta_fabric_matches_a_single_hccl_transfer() {
        let network: Network = serde_yaml_ng::from_str(
            r#"
    devices: [GPU, GPU]
    links:
      - {src: 0, dst: 1, alpha_us: 18.392, beta_ps_per_byte: 49.297}
      - {src: 1, dst: 0, latency: 18392, bandwidth: 18.892074}
    "#,
        )
        .unwrap();
        let plan: Plan = serde_json::from_value(json!({
            "transfers": [{"id":"hccs","src":0,"dst":1,"bytes":1048576}]
        }))
        .unwrap();
        let result = simulate(&network, &plan, Model::CongestionAware).unwrap();
        let hop = &result.transfers[0].hops.as_ref().unwrap()[0];
        assert_eq!((hop.tx_end_ns, hop.arrival_ns), (51691, 70083));

        let normalized = serde_json::to_value(&result.network).unwrap();
        let link = &normalized["links"][0];
        assert_eq!(link["latency"], 18392.0);
        assert!((link["bandwidth"].as_f64().unwrap() - 18.892074).abs() < 1e-6);
        assert!(link.get("alpha_us").is_none());
    }

    #[test]
    fn alpha_beta_dimensions_work_in_a_json_evaluation() {
        let request: SimulationRequest = serde_json::from_value(json!({
            "network": {
                "topology": ["Ring", "Switch"],
                "npus_count": [2, 2],
                "alpha_us": [0.1, 0.3],
                "beta_ps_per_byte": [1000, 100]
            },
            "model": "congestion_unaware",
            "plan": {"transfers": [
                {"id":"receive","src":0,"dst":1,"bytes":1024},
                {"id":"forward","src":1,"dst":3,"bytes":1024,"after":["receive"]}
            ]}
        }))
        .unwrap();
        let result = request.simulate().unwrap();
        assert_eq!(result.transfers[0].finish_ns, 1124);
        assert_eq!(result.makespan_ns, 1826);
    }

    #[test]
    fn alpha_beta_requires_valid_complete_parameter_pairs() {
        for (edge, expected) in [
            (
                json!({"src":0,"dst":1,"alpha_us":18.392}),
                "exactly one parameter pair",
            ),
            (
                json!({"src":0,"dst":1,"alpha_us":18.392,"beta_ps_per_byte":49.297,"latency":18392}),
                "exactly one parameter pair",
            ),
            (
                json!({"src":0,"dst":1,"alpha_us":-1,"beta_ps_per_byte":49.297}),
                "alpha_us must be finite and nonnegative",
            ),
            (
                json!({"src":0,"dst":1,"alpha_us":18.392,"beta_ps_per_byte":0}),
                "beta_ps_per_byte must be finite and positive",
            ),
        ] {
            let error = serde_json::from_value::<Network>(json!({
                "devices": ["GPU", "GPU"], "links": [edge]
            }))
            .unwrap_err()
            .to_string();
            assert!(
                error.contains("link 0 -> 1") && error.contains(expected),
                "{error}"
            );
        }
        let error = serde_json::from_value::<Network>(json!({
            "topology":["Ring","Ring"],"npus_count":[2,2],"alpha_us":[1],"beta_ps_per_byte":[50,60]
        }))
        .unwrap_err()
        .to_string();
        assert!(error.contains("per topology dimension"), "{error}");
    }
}
