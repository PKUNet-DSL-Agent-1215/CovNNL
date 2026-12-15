//! Cut-through transport with endpoint admission and event-driven max-min sharing.
use super::{
    fabric, to_yaml_profile, Capture, Fidelity, FlowList, NetworkBackend, NetworkRun,
    RecoveryExposure, Stage, StageFlow, StageReason,
};
use crate::simulation::{
    topology::{bytes_per_ns, link_parameters, Device, Endpoint, PathKind},
    Network,
};
use serde::{Deserialize, Serialize};
use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, VecDeque},
    path::Path,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FlowProfile {
    pub link_efficiency: f64,
    pub efficiency_devices: Vec<Device>,
    pub ecmp_salt: Option<u64>,
    pub ecmp_salts: [u64; 3],
    pub endpoint_engines: Option<usize>,
    pub ack_bytes: Option<u64>,
    pub congestion: Option<Congestion>,
}

impl Default for FlowProfile {
    fn default() -> Self {
        Self {
            link_efficiency: 1.0,
            efficiency_devices: vec![],
            ecmp_salt: None,
            ecmp_salts: [1, 2, 3],
            endpoint_engines: None,
            ack_bytes: None,
            congestion: None,
        }
    }
}

impl FlowProfile {
    pub fn load(path: &Path) -> Result<Self, String> {
        to_yaml_profile(path)
    }

    fn check(&self) -> Result<(), String> {
        if !fraction(self.link_efficiency) {
            return Err("link_efficiency must be in (0, 1]".into());
        }
        if self.endpoint_engines == Some(0) {
            return Err("endpoint_engines must be positive or null".into());
        }
        if self.ack_bytes == Some(0) {
            return Err("ack_bytes must be positive or null".into());
        }
        let [a, b, c] = self.ecmp_salts;
        if a == b || a == c || b == c {
            return Err("ecmp_salts must be distinct".into());
        }
        if let Some(c) = &self.congestion {
            if !c.recovery_ns.is_finite()
                || c.recovery_ns < 0.0
                || !c.incast_coefficient.is_finite()
                || c.incast_coefficient < 0.0
                || !fraction(c.steady_efficiency)
                || !fraction(c.max_utilization)
                || c.max_fan_in == 0
            {
                return Err("invalid flow congestion profile".into());
            }
            if let Some(ecn) = &c.ecn {
                if self.ack_bytes.is_none() {
                    return Err("the ECN proxy requires a round-trip ACK profile".into());
                }
                if ecn.packet_payload_bytes == 0
                    || ecn.switch_buffer_bytes == 0
                    || ecn.max_fan_in_without_recovery < c.max_fan_in
                    || ecn.kmin_bytes_by_bps.is_empty()
                    || ecn
                        .kmin_bytes_by_bps
                        .iter()
                        .any(|(&rate, &bytes)| rate == 0 || bytes == 0)
                {
                    return Err("invalid ECN queue proxy profile".into());
                }
            }
            if let Some(scope) = &c.receiver_incast {
                if c.ecn.is_none()
                    || scope.port_rate_bps == 0
                    || scope.min_bytes == 0
                    || scope.min_bytes > scope.max_bytes
                {
                    return Err(
                        "receiver incast coverage requires an ECN proxy and valid ranges".into(),
                    );
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Congestion {
    pub recovery_ns: f64,
    pub incast_coefficient: f64,
    pub steady_efficiency: f64,
    pub steady_min_bytes: u64,
    pub devices: Vec<Device>,
    pub max_fan_in: usize,
    pub max_utilization: f64,
    pub ecn: Option<EcnProxy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receiver_incast: Option<ReceiverIncast>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiverIncast {
    pub port_rate_bps: u64,
    pub min_bytes: u64,
    pub max_bytes: u64,
}

/// Physical queue thresholds and the short-flow coverage independently of R.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EcnProxy {
    pub packet_payload_bytes: u64,
    pub data_header_bytes: u64,
    pub kmin_bytes_by_bps: BTreeMap<u64, u64>,
    pub switch_buffer_bytes: u64,
    pub max_fan_in_without_recovery: usize,
}

impl EcnProxy {
    fn kmin(&self, nominal_capacity: f64) -> f64 {
        let bps = (nominal_capacity * 8e9).round() as u64;
        *self
            .kmin_bytes_by_bps
            .iter()
            .min_by_key(|(&rate, _)| (rate.abs_diff(bps), rate))
            .expect("ECN threshold table is validated")
            .1 as f64
    }

    fn wire_ratio(&self) -> f64 {
        1.0 + self.data_header_bytes as f64 / self.packet_payload_bytes as f64
    }
}

impl Default for Congestion {
    fn default() -> Self {
        Self {
            recovery_ns: 0.0,
            incast_coefficient: 0.0,
            steady_efficiency: 1.0,
            steady_min_bytes: 0,
            devices: vec![],
            max_fan_in: 4,
            max_utilization: 0.5,
            ecn: None,
            receiver_incast: None,
        }
    }
}

fn fraction(value: f64) -> bool {
    0.0 < value && value <= 1.0
}

#[derive(Clone, Copy, Debug)]
struct Link {
    ends: [usize; 2],
    nominal_capacity: f64,
    capacity: f64,
    propagation_ns: f64,
    endpoint: Option<Endpoint>,
    congestible: bool,
    ethernet: bool,
    ecn_threshold: Option<f64>,
}

#[derive(Default)]
struct PathModel {
    links: Vec<usize>,
    nodes: Vec<usize>,
    alpha_ns: f64,
    propagation_ns: f64,
    ack_ns: Option<f64>,
    feedback_rtt_ns: f64,
    flight_window_bytes: f64,
    cap: f64,
    ideal_ns: f64,
    small: bool,
    steady: bool,
    recovery_link: Option<usize>,
    ethernet: bool,
    kind: Option<PathKind>,
    lane: usize,
}

struct Routing {
    paths: Vec<PathModel>,
    salt: u64,
}

pub(super) struct Flow {
    links: Vec<Link>,
    routes: Vec<Routing>,
    engine_count: usize,
    lane_count: usize,
    ranks: usize,
    shared_buffers: Vec<f64>,
    nic_capacity: f64,
    congestion: Congestion,
    fidelity: Fidelity,
}

fn mix(mut value: u64) -> u64 {
    // SplitMix64 finalizer gives a stable hash across platforms.
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

struct Router<'a> {
    devices: &'a [Device],
    forward: Vec<Vec<usize>>,
    reverse: Vec<Vec<usize>>,
    distances: HashMap<(usize, bool), Vec<usize>>,
}

impl Router<'_> {
    fn has_gpu_relay(&self, path: &[usize]) -> bool {
        path[1..path.len() - 1]
            .iter()
            .any(|&hop| self.devices[hop] == Device::Gpu)
    }

    fn shortest_route(
        &mut self,
        src: usize,
        dst: usize,
        gpu_relays: bool,
        ordinal: usize,
        salt: u64,
    ) -> Option<Vec<usize>> {
        let distance = self.distances.entry((dst, gpu_relays)).or_insert_with(|| {
            let mut distance = vec![usize::MAX; self.devices.len()];
            distance[dst] = 0;
            let mut ready = VecDeque::from([dst]);
            while let Some(node) = ready.pop_front() {
                if node != dst && !gpu_relays && self.devices[node] == Device::Gpu {
                    continue;
                }
                for &prev in &self.reverse[node] {
                    if distance[prev] == usize::MAX {
                        distance[prev] = distance[node] + 1;
                        ready.push_back(prev);
                    }
                }
            }
            distance
        });
        if distance[src] == usize::MAX {
            return None;
        }
        let key = mix(salt ^ mix((src as u64) << 32 | dst as u64) ^ mix(ordinal as u64));
        let mut route = vec![src];
        let mut hop = src;
        while hop != dst {
            let choices = self.forward[hop].iter().copied().filter(|&next| {
                (next == dst || gpu_relays || self.devices[next] != Device::Gpu)
                    && distance[next].checked_add(1) == Some(distance[hop])
            });
            let hash = mix(key ^ mix(hop as u64));
            hop = choices
                .clone()
                .nth((hash % choices.count() as u64) as usize)
                .unwrap();
            route.push(hop);
        }
        Some(route)
    }
}

impl Flow {
    pub(super) fn new(
        network: &Network,
        list: &FlowList<'_>,
        profile: &FlowProfile,
        fidelity: Fidelity,
    ) -> Result<Self, String> {
        profile.check()?;
        let fabric = fabric(network)?;
        let devices = &fabric.devices;
        let congestion = profile.congestion.clone().unwrap_or_default();
        let ecn = congestion.ecn.as_ref();
        let mut router = Router {
            devices,
            forward: vec![vec![]; devices.len()],
            reverse: vec![vec![]; devices.len()],
            distances: HashMap::new(),
        };
        let matches = |classes: &[Device], a, b| {
            classes.is_empty() || classes.contains(&devices[a]) || classes.contains(&devices[b])
        };
        let mut edges = HashMap::new();
        let mut links = Vec::with_capacity(fabric.links.len());
        let mut shared_buffers = ecn.map_or_else(Vec::new, |ecn| {
            vec![ecn.switch_buffer_bytes as f64; devices.len()]
        });
        let mut nic_capacity = f64::INFINITY;
        for edge in &fabric.links {
            let (a, b) = (edge.src, edge.dst);
            link_parameters(edge.bandwidth, edge.latency)?;
            if a >= devices.len()
                || b >= devices.len()
                || a == b
                || edges.insert((a, b), links.len()).is_some()
            {
                return Err("invalid or duplicate flow-level link".into());
            }
            router.forward[a].push(b);
            router.reverse[b].push(a);
            let efficiency = if matches(&profile.efficiency_devices, a, b) {
                profile.link_efficiency
            } else {
                1.0
            };
            let nominal_capacity = bytes_per_ns(edge.bandwidth);
            let capacity = nominal_capacity * efficiency;
            if capacity <= 0.0 {
                return Err("effective link capacity is too small".into());
            }
            let propagation_ns = if edge.legacy_endpoint.is_none() {
                edge.latency
            } else {
                0.0
            };
            let congestible = profile
                .congestion
                .as_ref()
                .is_some_and(|c| matches(&c.devices, a, b));
            let ecn_threshold = ecn
                .filter(|_| congestible && devices[a] != Device::Gpu)
                .map(|ecn| ecn.kmin(nominal_capacity));
            if ecn.is_some() {
                if devices[a] == Device::Gpu {
                    nic_capacity = nic_capacity.min(nominal_capacity);
                } else {
                    // One reserve and three link BDPs of headroom per switch port.
                    shared_buffers[a] =
                        (shared_buffers[a] - 4096.0 - 3.0 * nominal_capacity * propagation_ns)
                            .max(0.0);
                }
            }
            links.push(Link {
                ends: [a, b],
                nominal_capacity,
                capacity,
                propagation_ns,
                endpoint: edge.endpoint.or(edge.legacy_endpoint),
                congestible,
                ethernet: matches(&[Device::Nic, Device::Switch], a, b),
                ecn_threshold,
            });
        }
        for targets in &mut router.forward {
            targets.sort_unstable();
        }
        let mut lanes = HashMap::new();
        let mut ordinals = HashMap::new();
        let mut identities = Vec::with_capacity(list.tasks.len());
        for (i, task) in list.tasks.iter().enumerate() {
            if task.bytes == 0 {
                identities.push((0, 0));
                continue;
            }
            let pair = (task.route.src, task.route.dst);
            let channel = list.metadata.get(i).and_then(|meta| meta.channel);
            let next_lane = lanes.len();
            let lane = *lanes.entry((pair, channel)).or_insert(next_lane);
            let sequence = ordinals.entry(pair).or_insert(0);
            identities.push((lane, *sequence));
            *sequence += 1;
        }
        let salts: Vec<_> = match (fidelity, profile.ecmp_salt) {
            (_, Some(salt)) => vec![salt],
            (Fidelity::Longest, _) => vec![profile.ecmp_salts[0]],
            _ => profile.ecmp_salts.into(),
        };
        let mut routes = Vec::new();
        for salt in salts {
            let mut paths = Vec::with_capacity(list.tasks.len());
            for (task, &(lane, ordinal)) in list.tasks.iter().zip(&identities) {
                if task.bytes == 0 {
                    paths.push(PathModel::default());
                    continue;
                }
                let nodes: Vec<_> = task.route.path.iter().map(|&node| node as usize).collect();
                if nodes.len() < 2 || nodes.iter().any(|&node| node >= devices.len()) {
                    return Err("flow-level backend requires a valid explicit route".into());
                }
                let (src, dst) = (nodes[0], nodes[nodes.len() - 1]);
                let gpu_relays = router.has_gpu_relay(&nodes);
                let nodes = router
                    .shortest_route(src, dst, gpu_relays, ordinal, salt)
                    .filter(|route| route.len() == nodes.len())
                    .unwrap_or(nodes);
                let mut model = PathModel {
                    lane,
                    cap: f64::INFINITY,
                    ..PathModel::default()
                };
                let mut endpoint_cap = f64::INFINITY;
                for pair in nodes.windows(2) {
                    let link_id = *edges.get(&(pair[0], pair[1])).ok_or("unknown route link")?;
                    let link = links[link_id];
                    model.links.push(link_id);
                    model.cap = model.cap.min(link.capacity);
                    model.propagation_ns += link.propagation_ns;
                    model.ethernet |= link.ethernet;
                    if let Some(endpoint) = link.endpoint {
                        let alpha = endpoint.alpha_us * 1_000.0;
                        if model.kind.is_none() || alpha >= model.alpha_ns {
                            model.kind = endpoint.kind.or(model.kind);
                        }
                        model.alpha_ns = model.alpha_ns.max(alpha);
                        endpoint_cap = endpoint_cap.min(1_000.0 / endpoint.beta_ps_per_byte);
                    }
                }
                model.nodes = nodes;
                if let Some(scope) = congestion.receiver_incast.as_ref() {
                    let first_hop = devices[model.nodes[1]];
                    if model.nodes.len() >= 5
                        && first_hop == Device::Nic
                        && (scope.min_bytes..=scope.max_bytes).contains(&task.bytes)
                    {
                        let edge = model.links[model.links.len() - 2];
                        let link = links[edge];
                        let [upstream, nic] = link.ends;
                        if devices[upstream] == Device::Switch
                            && devices[nic] == Device::Nic
                            && devices[dst] == Device::Gpu
                            && (link.nominal_capacity * 8e9).round() as u64 == scope.port_rate_bps
                        {
                            model.recovery_link = Some(edge);
                        }
                    }
                }
                model.cap = model.cap.min(endpoint_cap);
                if let Some(bytes) = profile.ack_bytes {
                    let reverse = router
                        .shortest_route(dst, src, gpu_relays, ordinal, salt)
                        .ok_or_else(|| {
                            format!("flow {src}->{dst} has no reverse path for its ACK")
                        })?;
                    let mut reverse_propagation = 0.0;
                    let mut serialization = 0.0;
                    for edge in reverse.windows(2) {
                        let link = links[edges[&(edge[0], edge[1])]];
                        reverse_propagation += link.propagation_ns;
                        // The packet backend uses the nominal bit rate and whole-ns ticks.
                        serialization += (bytes as f64 / link.nominal_capacity).floor();
                    }
                    model.ack_ns = Some(reverse_propagation + serialization);
                    if let Some(ecn) = ecn {
                        let mut forward_first_packet = model.propagation_ns;
                        let mut bottleneck = endpoint_cap;
                        for &id in &model.links {
                            let capacity = links[id].nominal_capacity;
                            forward_first_packet +=
                                (ecn.packet_payload_bytes as f64 / capacity).floor();
                            bottleneck = bottleneck.min(capacity);
                        }
                        model.feedback_rtt_ns = forward_first_packet + reverse_propagation;
                        model.flight_window_bytes = bottleneck * model.feedback_rtt_ns;
                    }
                }
                model.ideal_ns = model.alpha_ns
                    + model.propagation_ns
                    + task.bytes as f64 / model.cap
                    + model.ack_ns.unwrap_or(0.0);
                model.small =
                    endpoint_cap.is_finite() && (task.bytes as f64) < model.alpha_ns * endpoint_cap;
                model.steady = !model.small && task.bytes >= congestion.steady_min_bytes;
                tick(model.ideal_ns)?;
                paths.push(model);
            }
            routes.push(Routing { paths, salt });
        }
        Ok(Self {
            links,
            routes,
            congestion,
            fidelity,
            ranks: devices.len(),
            shared_buffers,
            nic_capacity,
            engine_count: profile.endpoint_engines.unwrap_or(usize::MAX),
            lane_count: lanes.len(),
        })
    }

    fn longest(&self, list: &FlowList<'_>, capture: Capture) -> Result<NetworkRun, String> {
        let mut run = NetworkRun::empty(list.tasks.len(), capture);
        let paths = &self.routes[0].paths;
        let mut pending: Vec<_> = list.tasks.iter().map(|t| t.predecessors).collect();
        let mut ready: Vec<_> = (0..pending.len()).filter(|&op| pending[op] == 0).collect();
        let mut finish = vec![0.0f64; pending.len()];
        let mut done = 0;
        while let Some(id) = ready.pop() {
            let start = finish[id];
            let task = &list.tasks[id];
            let duration = if task.bytes > 0 {
                paths[id].ideal_ns
            } else {
                task.route.duration_bound as f64
            };
            let end = start + duration;
            let rounded = tick(end)?;
            run.times[id] = [tick(start)?, rounded];
            run.makespan_ns = run.makespan_ns.max(rounded);
            if let Some(row) = run.observations.get_mut(id) {
                row.model_branch = "longest".into();
                row.ideal_ns = Some(tick(duration)?);
                row.acknowledgement_ns = paths[id].ack_ns.map(tick).transpose()?;
            }
            for &next in &task.successors {
                finish[next] = finish[next].max(end);
                pending[next] -= 1;
                if pending[next] == 0 {
                    ready.push(next);
                }
            }
            done += 1;
        }
        if done != list.tasks.len() {
            return Err("flow list contains a dependency cycle".into());
        }
        Ok(run)
    }
}

impl NetworkBackend for Flow {
    fn run(&self, list: &FlowList<'_>, capture: Capture) -> Result<NetworkRun, String> {
        if self.fidelity == Fidelity::Longest {
            return self.longest(list, capture);
        }
        if let [route] = self.routes.as_slice() {
            let mut selected = Simulation::new(self, list, route, capture).run()?;
            selected.exposure.ecmp_median_ns = selected.makespan_ns;
            selected.exposure.ecmp_samples_ns = vec![selected.makespan_ns];
            return Ok(selected);
        }
        let mut samples = Vec::with_capacity(self.routes.len());
        for route in &self.routes {
            let times = Simulation::new(self, list, route, Capture::default()).run()?;
            samples.push((times.makespan_ns, route.salt, times, route));
        }
        samples.sort_by_key(|r| (r.0, r.1));
        let spans: Vec<_> = samples.iter().map(|row| row.0).collect();
        let (_, _, mut selected, route) = samples.swap_remove(samples.len() / 2);
        if capture.trace || capture.stages {
            selected = Simulation::new(self, list, route, capture).run()?;
        }
        selected.exposure.ecmp_spread_ns = spans[spans.len() - 1] - spans[0];
        selected.exposure.ecmp_median_ns = selected.makespan_ns;
        selected.exposure.ecmp_samples_ns = spans;
        Ok(selected)
    }
}

fn tick(now: f64) -> Result<u64, String> {
    if (0.0..9_007_199_254_740_992.0).contains(&now) {
        Ok(now.round() as u64)
    } else {
        Err("flow time exceeds exact nanosecond clock range".into())
    }
}

#[derive(Clone, Copy, PartialEq)]
struct Time(f64);

impl Eq for Time {}
impl PartialOrd for Time {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Time {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Event {
    End(usize),
    EndpointReady(usize),
}

#[derive(Default)]
struct FlowState {
    remaining: f64,
    rate: f64,
    shared_ns: f64,
    fitted_shared_ns: f64,
    shared_fan_in: usize,
    peak_fan_in: usize,
    fitted_fan_in: usize,
    bottleneck: Option<(f64, usize)>,
    stage: Option<usize>,
    recovery_ns: f64,
    throttled: bool,
    outside_fit: bool,
    in_fit: bool,
    estimated_queue_bytes: f64,
}

#[derive(Default)]
struct LinkState {
    active: BTreeSet<usize>,
    residual: f64,
    sharing: usize,
    recovery_eligible: bool,
    estimated_queue_bytes: f64,
}

#[derive(Default)]
struct QueueEstimate {
    bytes: f64,
    ingress_backlog: f64,
    ingress_count: usize,
    pfc_risk: bool,
}

struct Simulation<'a> {
    flow: &'a Flow,
    list: &'a FlowList<'a>,
    routing: &'a Routing,
    capture: Capture,
    output: NetworkRun,
    pending: Vec<usize>,
    events: BinaryHeap<Reverse<(Time, Event)>>,
    ready: BTreeSet<usize>,
    active: BTreeSet<usize>,
    free: Vec<usize>,
    lane_busy: Vec<bool>,
    waiting: Vec<VecDeque<usize>>,
    admission: BTreeSet<usize>,
    dirty: BTreeSet<usize>,
    state: Vec<FlowState>,
    links: Vec<LinkState>,
    now: f64,
    done: usize,
}

impl<'a> Simulation<'a> {
    fn new(flow: &'a Flow, list: &'a FlowList<'a>, routing: &'a Routing, capture: Capture) -> Self {
        let pending: Vec<_> = list.tasks.iter().map(|task| task.predecessors).collect();
        let mut output = NetworkRun::empty(pending.len(), capture);
        if flow.congestion.ecn.is_some() {
            output.exposure.recovery = Some(RecoveryExposure::default());
        }
        Self {
            flow,
            list,
            routing,
            capture,
            output,
            events: BinaryHeap::new(),
            ready: (0..pending.len()).filter(|&i| pending[i] == 0).collect(),
            active: BTreeSet::new(),
            free: vec![flow.engine_count; flow.ranks],
            lane_busy: vec![false; flow.lane_count],
            waiting: vec![VecDeque::new(); flow.ranks],
            admission: BTreeSet::new(),
            dirty: BTreeSet::new(),
            state: pending.iter().map(|_| FlowState::default()).collect(),
            links: flow.links.iter().map(|_| LinkState::default()).collect(),
            pending,
            now: 0.0,
            done: 0,
        }
    }

    fn schedule(&mut self, time: f64, event: Event) -> Result<(), String> {
        tick(time)?;
        self.events.push(Reverse((Time(time), event)));
        Ok(())
    }

    fn enter_wire(&mut self, id: usize) {
        self.active.insert(id);
        self.state[id].remaining = self.list.tasks[id].bytes as f64;
        for &link in &self.routing.paths[id].links {
            self.links[link].active.insert(id);
            self.dirty.insert(link);
        }
    }

    fn batch(&mut self) -> Result<(), String> {
        while self
            .events
            .peek()
            .is_some_and(|Reverse((time, _))| time.0 <= self.now)
            || !self.ready.is_empty()
        {
            while let Some(Reverse((time, event))) = self.events.peek().copied() {
                if time.0 > self.now {
                    break;
                }
                self.events.pop();
                match event {
                    Event::End(id) => {
                        self.output.times[id][1] = tick(self.now)?;
                        self.done += 1;
                        for &child in &self.list.tasks[id].successors {
                            self.pending[child] -= 1;
                            if self.pending[child] == 0 {
                                self.ready.insert(child);
                            }
                        }
                    }
                    Event::EndpointReady(id) => {
                        let src = self.list.tasks[id].route.src as usize;
                        self.free[src] += 1;
                        self.lane_busy[self.routing.paths[id].lane] = false;
                        self.admission.insert(src);
                        self.enter_wire(id);
                    }
                }
            }
            while let Some(id) = self.ready.pop_first() {
                self.output.times[id][0] = tick(self.now)?;
                let task = &self.list.tasks[id];
                let path = &self.routing.paths[id];
                if task.bytes == 0 {
                    self.schedule(self.now + task.route.duration_bound as f64, Event::End(id))?;
                } else if path.alpha_ns == 0.0 {
                    self.enter_wire(id);
                } else {
                    let src = task.route.src as usize;
                    self.waiting[src].push_back(id);
                    self.admission.insert(src);
                }
            }
        }
        while let Some(src) = self.admission.pop_first() {
            let mut position = 0;
            while self.free[src] > 0 && position < self.waiting[src].len() {
                let id = self.waiting[src][position];
                let path = &self.routing.paths[id];
                if self.lane_busy[path.lane] {
                    position += 1;
                    continue;
                }
                self.waiting[src].remove(position);
                self.free[src] -= 1;
                self.lane_busy[path.lane] = true;
                self.schedule(self.now + path.alpha_ns, Event::EndpointReady(id))?;
            }
        }
        Ok(())
    }

    fn redistribute(&mut self) {
        if self.dirty.is_empty() {
            return;
        }
        let mut visited_links = vec![false; self.links.len()];
        let mut visited_flows = vec![false; self.state.len()];
        while let Some(seed) = self.dirty.pop_first() {
            if visited_links[seed] || self.links[seed].active.is_empty() {
                continue;
            }
            let mut part_links = vec![seed];
            let mut part_flows = Vec::new();
            let mut next_link = 0;
            visited_links[seed] = true;
            while let Some(&link) = part_links.get(next_link) {
                for &flow in &self.links[link].active {
                    if visited_flows[flow] {
                        continue;
                    }
                    visited_flows[flow] = true;
                    part_flows.push(flow);
                    for &neighbor in &self.routing.paths[flow].links {
                        if !visited_links[neighbor] {
                            visited_links[neighbor] = true;
                            part_links.push(neighbor);
                        }
                    }
                }
                next_link += 1;
            }
            self.allocate(&part_flows, &part_links);
            self.observe_component(&part_flows, &part_links);
        }
    }

    fn allocate(&mut self, flows: &[usize], links: &[usize]) {
        for &id in links {
            self.links[id].residual = self.flow.links[id].capacity;
            self.links[id].sharing = self.links[id].active.len();
        }
        let mut open = flows.to_vec();
        let paths = &self.routing.paths;
        while !open.is_empty() {
            let link_cap = |id: usize| {
                let link = &self.links[id];
                link.residual / link.sharing as f64
            };
            let level = links
                .iter()
                .copied()
                .filter(|&link| self.links[link].sharing > 0)
                .map(link_cap)
                .chain(open.iter().map(|&id| paths[id].cap))
                .fold(f64::INFINITY, f64::min);
            let limit = level * (1.0 + 1e-12);
            let mut frozen = Vec::new();
            open.retain(|&id| {
                if paths[id].cap <= limit
                    || paths[id].links.iter().any(|&link| link_cap(link) <= limit)
                {
                    frozen.push(id);
                    false
                } else {
                    true
                }
            });
            for id in frozen {
                self.state[id].rate = level.min(paths[id].cap);
                for &link in &paths[id].links {
                    self.links[link].residual =
                        (self.links[link].residual - self.state[id].rate).max(0.0);
                    self.links[link].sharing -= 1;
                }
            }
        }
    }

    fn estimate_queue(&self, id: usize, ecn: &EcnProxy) -> QueueEstimate {
        let link = self.flow.links[id];
        let mut offers = 0.0;
        let mut contributors = 0;
        let mut first_feedback = f64::INFINITY;
        let mut by_ingress = BTreeMap::<usize, f64>::new();
        for &flow in &self.links[id].active {
            let path = &self.routing.paths[flow];
            let window = path.flight_window_bytes;
            // Recovery needs backlog beyond the initial unthrottled flight.
            // Use at most one additional BDP per sender in the burst estimate.
            let offer = (self.state[flow].remaining - window).clamp(0.0, window);
            if offer == 0.0 {
                continue;
            }
            contributors += 1;
            offers += offer;
            first_feedback = first_feedback.min(path.feedback_rtt_ns);
            if let Some(&ingress) = path
                .links
                .iter()
                .position(|&hop| hop == id)
                .and_then(|hop| hop.checked_sub(1))
                .and_then(|hop| path.links.get(hop))
            {
                *by_ingress.entry(ingress).or_default() += offer;
            }
        }
        if contributors < 2 {
            return QueueEstimate::default();
        }
        let queue = (offers * ecn.wire_ratio() - link.nominal_capacity * first_feedback).max(0.0);
        // Flows arriving over the same ingress have already shared that wire.
        // Bound their combined burst before testing the ingress pause threshold.
        for (&ingress, offer) in &mut by_ingress {
            *offer = (*offer * ecn.wire_ratio())
                .min(self.flow.links[ingress].nominal_capacity * first_feedback);
        }
        let admitted: f64 = by_ingress.values().sum();
        let ingress_count = by_ingress.len();
        let ingress_backlog = (admitted - link.nominal_capacity * first_feedback).max(0.0);
        let free = (self.flow.shared_buffers[link.ends[0]] - ingress_backlog).max(0.0);
        let pfc = ingress_backlog > 0.0
            && by_ingress.into_iter().any(|(ingress, offer)| {
                // The pinned switch uses 1/8 of the free shared pool, with a
                // larger share at ports faster than the host NIC.
                let speed_ratio =
                    self.flow.links[ingress].nominal_capacity / self.flow.nic_capacity;
                let shift = (3.0 - speed_ratio.log2().ceil().max(0.0)).max(0.0) as i32;
                let ingress_queue = ingress_backlog * offer / admitted;
                ingress_queue > 4096.0 + free / 2.0_f64.powi(shift)
            });
        QueueEstimate {
            bytes: queue,
            ingress_backlog,
            ingress_count,
            pfc_risk: pfc,
        }
    }

    fn common_receiver_link(&self, id: usize) -> Option<usize> {
        let mut active = self.links[id].active.iter();
        let &first = active.next()?;
        let receiver = self.routing.paths[first].recovery_link?;
        let task = &self.list.tasks[first].route;
        let mut distinct_source = false;
        for &flow in active {
            let route = &self.list.tasks[flow].route;
            if route.dst != task.dst || self.routing.paths[flow].recovery_link != Some(receiver) {
                return None;
            }
            distinct_source |= route.src != task.src;
        }
        distinct_source.then_some(receiver)
    }

    fn observe_component(&mut self, flows: &[usize], links: &[usize]) {
        let congestion = &self.flow.congestion;
        let mut peak_fan_in = 0;
        let mut recovery_fan_in = 0;
        let mut queue_peak: f64 = 0.0;
        let mut pfc_risk = false;
        let mut utilization: f64 = 0.0;
        let mut congestion_outside = false;
        let mut congested_upstream_receivers = Vec::new();
        let mut recovery_unavailable = false;
        for &id in links {
            let link = self.flow.links[id];
            let fan_in = self.links[id].active.len();
            let shared = link.congestible && fan_in > 1;
            let queue = match (&congestion.ecn, link.ecn_threshold) {
                (Some(ecn), Some(_)) if shared => self.estimate_queue(id, ecn),
                _ => QueueEstimate::default(),
            };
            let ecn_exposed = link
                .ecn_threshold
                .is_some_and(|threshold| queue.bytes > threshold);
            let load = 1.0 - self.links[id].residual / link.capacity;
            let recovery_eligible = if congestion.receiver_incast.is_some() {
                let saturated = load >= 1.0 - 1e-12;
                let receiver = (saturated && ecn_exposed && queue.ingress_count > 1)
                    .then(|| self.common_receiver_link(id))
                    .flatten();
                let physical_backlog = saturated
                    && queue.ingress_count > 1
                    && link
                        .ecn_threshold
                        .is_some_and(|threshold| queue.ingress_backlog > threshold);
                if physical_backlog {
                    match receiver {
                        Some(downstream) if downstream != id => {
                            congested_upstream_receivers.push(downstream);
                        }
                        None => congestion_outside = true,
                        _ => {}
                    }
                }
                let eligible = receiver == Some(id);
                recovery_unavailable |= eligible && congestion.recovery_ns == 0.0;
                eligible
            } else {
                shared && (congestion.ecn.is_none() || ecn_exposed)
            };
            let state = &mut self.links[id];
            state.estimated_queue_bytes = queue.bytes;
            state.recovery_eligible = recovery_eligible;
            if ecn_exposed {
                recovery_fan_in = recovery_fan_in.max(fan_in);
            }
            if shared {
                peak_fan_in = peak_fan_in.max(fan_in);
                utilization = utilization.max(load);
            }
            queue_peak = queue_peak.max(queue.bytes);
            pfc_risk |= queue.pfc_risk;
        }
        congestion_outside |= congested_upstream_receivers
            .iter()
            .any(|&link| !self.links[link].recovery_eligible);
        if let Some(exposure) = self.output.exposure.recovery.as_mut() {
            exposure.estimated_queue_bytes = exposure
                .estimated_queue_bytes
                .max(queue_peak.round() as u64);
        }
        let fan_in_outside = if let Some(ecn) = &congestion.ecn {
            recovery_fan_in > congestion.max_fan_in || peak_fan_in > ecn.max_fan_in_without_recovery
        } else {
            peak_fan_in > congestion.max_fan_in
        };
        let utilization_outside = utilization > congestion.max_utilization;
        let outside_fit = fan_in_outside
            || utilization_outside
            || pfc_risk
            || congestion_outside
            || recovery_unavailable;
        let mut stage = None;
        if outside_fit {
            self.output.exposure.s6_stages += 1;
            if self.capture.stages {
                stage = Some(self.output.stages.len());
                self.output.stages.push(Stage {
                    start_ns: self.now.round() as u64,
                    end_ns: self.now.round() as u64,
                    fan_in: peak_fan_in,
                    utilization,
                    reasons: [
                        (fan_in_outside, StageReason::FanInOutsideFit),
                        (utilization_outside, StageReason::UtilizationOutsideFit),
                        (pfc_risk, StageReason::PfcRisk),
                        (congestion_outside, StageReason::CongestionOutsideFit),
                        (recovery_unavailable, StageReason::RecoveryUnavailable),
                    ]
                    .into_iter()
                    .filter_map(|(hit, reason)| hit.then_some(reason))
                    .collect(),
                    estimated_queue_bytes: congestion
                        .ecn
                        .as_ref()
                        .map(|_| queue_peak.round() as u64),
                    flows: flows
                        .iter()
                        .map(|&id| StageFlow {
                            id: self.list.id(id).into_owned(),
                            src: self.list.tasks[id].route.src,
                            dst: self.list.tasks[id].route.dst,
                            bytes_remaining: self.state[id].remaining,
                            route: self.routing.paths[id].nodes.clone(),
                        })
                        .collect(),
                });
            }
        }
        let paths = &self.routing.paths;
        for &id in flows {
            let state = &mut self.state[id];
            let path = &paths[id];
            state.stage = stage;
            state.outside_fit |= outside_fit;
            state.in_fit = !outside_fit
                && path
                    .links
                    .iter()
                    .any(|&link| self.links[link].recovery_eligible);
            state.shared_fan_in = if peak_fan_in > 1 {
                path.links
                    .iter()
                    .copied()
                    .filter(|&link| self.flow.links[link].congestible)
                    .map(|link| self.links[link].active.len())
                    .max()
                    .unwrap_or(0)
            } else {
                0
            };
            if state.shared_fan_in > 1 && state.in_fit && path.steady {
                state.rate *= congestion.steady_efficiency;
            }
            if self.capture.trace {
                for &link in &path.links {
                    let capacity = self.flow.links[link].capacity;
                    let load = 1.0 - self.links[link].residual / capacity;
                    if state.bottleneck.is_none_or(|(current, _)| load > current) {
                        state.bottleneck = Some((load, link));
                    }
                    state.estimated_queue_bytes = state
                        .estimated_queue_bytes
                        .max(self.links[link].estimated_queue_bytes);
                }
            }
        }
    }

    fn advance(&mut self, next: f64) -> Result<(), String> {
        let elapsed = next - self.now;
        self.now = next;
        let mut finished = Vec::new();
        for &id in &self.active {
            let flow = &mut self.state[id];
            // Compare in time rather than discarding a fixed fraction of the payload.
            let due = flow.remaining / flow.rate;
            flow.remaining -= elapsed * flow.rate;
            if flow.shared_fan_in > 1 && elapsed > 0.0 {
                flow.shared_ns += elapsed;
                flow.peak_fan_in = flow.peak_fan_in.max(flow.shared_fan_in);
                if flow.in_fit {
                    flow.fitted_shared_ns += elapsed;
                    flow.fitted_fan_in = flow.fitted_fan_in.max(flow.shared_fan_in);
                    flow.throttled |= self.routing.paths[id].steady;
                }
            }
            if let Some(stage) = flow.stage {
                self.output.stages[stage].end_ns = tick(next)?;
            }
            if due <= elapsed + (next.abs() * f64::EPSILON).max(1e-9) {
                finished.push(id);
            }
        }
        for id in finished {
            self.active.remove(&id);
            let path = &self.routing.paths[id];
            for &link in &path.links {
                self.links[link].active.remove(&id);
                self.dirty.insert(link);
            }
            let flow = &mut self.state[id];
            let c = &self.flow.congestion;
            if flow.fitted_fan_in > 1 {
                let recovery = c.recovery_ns
                    * (1.0 + c.incast_coefficient * (flow.fitted_fan_in as f64).log2());
                flow.recovery_ns = flow.fitted_shared_ns.min(recovery);
            }
            let completion =
                next + path.propagation_ns + flow.recovery_ns + path.ack_ns.unwrap_or(0.0);
            self.schedule(completion, Event::End(id))?;
        }
        Ok(())
    }

    fn run(mut self) -> Result<NetworkRun, String> {
        while self.done < self.list.tasks.len() {
            self.batch()?;
            self.redistribute();
            self.output.exposure.peak_active_flows = self
                .output
                .exposure
                .peak_active_flows
                .max(self.active.len());
            let wire = self
                .active
                .iter()
                .map(|&id| {
                    let flow = &self.state[id];
                    self.now + flow.remaining / flow.rate
                })
                .fold(f64::INFINITY, f64::min);
            let scheduled = self
                .events
                .peek()
                .map_or(f64::INFINITY, |Reverse((time, _))| time.0);
            let next = wire.min(scheduled);
            if !next.is_finite() {
                if self.done != self.list.tasks.len() {
                    return Err("flow-level plan did not finish".into());
                }
                break;
            }
            self.advance(next)?;
        }
        self.output.makespan_ns = tick(self.now)?;
        let mut total = 0.0;
        let mut shared = 0.0;
        for (id, task) in self.list.tasks.iter().enumerate() {
            if task.bytes == 0 {
                if let Some(row) = self.output.observations.get_mut(id) {
                    row.model_branch = "local".into();
                }
                continue;
            }
            let state = &self.state[id];
            let path = &self.routing.paths[id];
            total += task.bytes as f64;
            if state.peak_fan_in > 1 {
                shared += task.bytes as f64;
            }
            if state.fitted_shared_ns > 0.0 {
                if let Some(exposure) = self.output.exposure.recovery.as_mut() {
                    exposure.eligible_flows += 1;
                }
            }
            let Some(row) = self.output.observations.get_mut(id) else {
                continue;
            };
            let branch = if path.small {
                "S1"
            } else if state.outside_fit && state.peak_fan_in > 1 {
                "S6"
            } else if state.peak_fan_in > 1 {
                "S5"
            } else {
                match path.kind {
                    Some(PathKind::Hccs) => "S2",
                    Some(PathKind::Pix | PathKind::Phb | PathKind::Sys) => "S3",
                    Some(PathKind::Roce) => "S4",
                    None if path.ethernet => "S4",
                    None if path.alpha_ns > 0.0 => "alpha_beta",
                    None => "flow",
                }
            };
            row.model_branch = branch.into();
            row.ideal_ns = Some(tick(path.ideal_ns)?);
            row.acknowledgement_ns = path.ack_ns.map(tick).transpose()?;
            row.bottleneck_link = state.bottleneck.map(|(_, link)| self.flow.links[link].ends);
            if state.peak_fan_in > 1 {
                row.congestion = Some(serde_json::json!({
                    "source": "modeled",
                    "fan_in": state.peak_fan_in,
                    "shared_ns": state.shared_ns,
                    "recovery_budget_ns": state.fitted_shared_ns,
                    "recovery_ns": state.recovery_ns,
                    "estimated_queue_bytes": self.flow.congestion.ecn.as_ref().map(|_| state.estimated_queue_bytes.round() as u64),
                    "eta": if state.throttled { self.flow.congestion.steady_efficiency } else { 1.0 },
                    "outside_fit": state.outside_fit,
                }));
            }
        }
        self.output.exposure.s5_byte_share = if total > 0.0 { shared / total } else { 0.0 };
        Ok(self.output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        simulation::backend::{backend, simulate_network, ExecutionTask, Route, TaskMetadata},
        Plan,
    };
    use serde_json::json;

    fn network(ranks: usize, edges: &[(usize, usize, f64)], alpha: bool) -> Network {
        let mut devices = vec!["GPU"; ranks];
        let count = edges.iter().flat_map(|&(a, b, _)| [a, b]).max().unwrap() + 1;
        devices.resize(count, "Switch");
        let links: Vec<_> = edges
            .iter()
            .map(|&(src, dst, latency)| {
                let mut link =
                    json!({"src":src,"dst":dst,"bandwidth":1e9 / 2f64.powi(30),"latency":latency});
                if alpha {
                    link["endpoint"] = json!({"alpha_us":1,"beta_ps_per_byte":1000,"kind":"hccs"});
                }
                link
            })
            .collect();
        serde_json::from_value(json!({"devices":devices,"links":links})).unwrap()
    }

    fn run(net: &Network, transfers: &[(usize, usize, u64)], profile: &FlowProfile) -> NetworkRun {
        let plan: Plan = serde_json::from_value(json!({"transfers": transfers.iter().enumerate()
            .map(|(id, &(src,dst,bytes))| json!({"id":id.to_string(),"src":src,"dst":dst,"bytes":bytes}))
            .collect::<Vec<_>>() })).unwrap();
        simulate_network(net, &plan, Fidelity::Flow, profile, None).unwrap()
    }

    #[test]
    fn closed_form_single_flow_and_four_hop_cut_through() {
        let single = network(2, &[(0, 1, 11.0)], false);
        let chain = network(
            2,
            &[(0, 2, 10.0), (2, 3, 20.0), (3, 4, 30.0), (4, 1, 40.0)],
            false,
        );
        let profile = FlowProfile::default();
        assert_eq!(run(&single, &[(0, 1, 1000)], &profile).makespan_ns, 1011);
        assert_eq!(run(&chain, &[(0, 1, 1000)], &profile).makespan_ns, 1100);
    }

    #[test]
    fn acknowledgement_uses_directed_reverse_path_and_delays_dependencies() {
        let mut net = network(2, &[(0, 1, 10.0), (1, 2, 17.0), (2, 0, 29.0)], false);
        let Network::Fabric(fabric) = &mut net else {
            unreachable!()
        };
        fabric.links[1].bandwidth *= 2.0;
        let plan: Plan = serde_json::from_value(json!({
            "transfers": [{"id":"data","src":0,"dst":1,"bytes":100}],
            "events": [{"id":"use","rank":1,"kind":"compute","duration_ns":3,"after":["data"]}]
        }))
        .unwrap();
        let profile = FlowProfile {
            ack_bytes: Some(60),
            ..FlowProfile::default()
        };
        for fidelity in [Fidelity::Flow, Fidelity::Longest] {
            let output = simulate_network(&net, &plan, fidelity, &profile, None).unwrap();
            assert_eq!(output.times, [[0, 246], [246, 249]]);
        }
        let one_way = network(2, &[(0, 1, 10.0)], false);
        let error = simulate_network(&one_way, &plan, Fidelity::Flow, &profile, None).unwrap_err();
        assert!(error.contains("no reverse path for its ACK"));
    }

    #[test]
    fn closed_form_sharing_redistributes_on_finish() {
        let net = network(3, &[(0, 3, 5.0), (1, 3, 5.0), (3, 2, 5.0)], false);
        let result = run(&net, &[(0, 2, 100), (1, 2, 200)], &FlowProfile::default());
        assert_eq!(result.times, [[0, 210], [0, 310]]);
    }

    #[test]
    fn closed_form_endpoint_alpha_uses_the_sender_and_releases_before_wire_end() {
        let net = network(3, &[(0, 1, 0.0), (0, 2, 0.0)], true);
        let profile = FlowProfile {
            endpoint_engines: Some(1),
            ..FlowProfile::default()
        };
        let result = run(&net, &[(0, 1, 1500), (0, 2, 100), (0, 2, 100)], &profile);
        assert_eq!(result.times, [[0, 2500], [0, 2100], [0, 3100]]);
    }

    #[test]
    fn recovery_is_capped_and_short_flows_avoid_steady_throttle() {
        let net = network(2, &[(0, 1, 0.0)], false);
        let mut profile = FlowProfile {
            congestion: Some(Congestion {
                recovery_ns: 500.0,
                steady_efficiency: 0.5,
                max_utilization: 1.0,
                ..Congestion::default()
            }),
            ..FlowProfile::default()
        };
        let transfers = [(0, 1, 100), (0, 1, 100)];
        let result = run(&net, &transfers, &profile);
        assert_eq!(result.times, [[0, 800], [0, 800]]);
        assert_eq!(result.exposure.s5_byte_share, 1.0);
        assert_eq!(result.exposure.s6_stages, 0);
        profile.congestion.as_mut().unwrap().steady_min_bytes = 101;
        assert_eq!(run(&net, &transfers, &profile).makespan_ns, 400);
        profile.congestion.as_mut().unwrap().max_utilization = 0.5;
        let outside = run(&net, &transfers, &profile);
        assert_eq!(outside.makespan_ns, 200);
        assert_eq!(outside.exposure.s6_stages, 1);
    }

    #[test]
    fn ecn_proxy_uses_persistent_flight_and_coverage_without_completion_feedback() {
        let net = network(
            3,
            &[
                (0, 3, 10.0),
                (1, 3, 10.0),
                (3, 2, 10.0),
                (2, 3, 10.0),
                (3, 0, 10.0),
                (3, 1, 10.0),
            ],
            false,
        );
        let mut profile = FlowProfile {
            ack_bytes: Some(10),
            congestion: Some(Congestion {
                recovery_ns: 75.0,
                max_fan_in: 2,
                max_utilization: 1.0,
                ecn: Some(EcnProxy {
                    packet_payload_bytes: 10,
                    data_header_bytes: 0,
                    kmin_bytes_by_bps: BTreeMap::from([(8_000_000_000, 50)]),
                    switch_buffer_bytes: 32 * 2u64.pow(20),
                    max_fan_in_without_recovery: 2,
                }),
                ..Congestion::default()
            }),
            ..FlowProfile::default()
        };
        let short = run(&net, &[(0, 2, 40), (1, 2, 40)], &profile);
        assert_eq!(short.makespan_ns, 140);
        assert_eq!(short.exposure.recovery.unwrap().eligible_flows, 0);
        let long = run(&net, &[(0, 2, 200), (1, 2, 200)], &profile);
        assert_eq!(long.makespan_ns, 535);
        assert_eq!(long.exposure.recovery.unwrap().eligible_flows, 2);
        profile.congestion.as_mut().unwrap().max_fan_in = 1;
        let outside = run(&net, &[(0, 2, 200), (1, 2, 200)], &profile);
        assert_eq!(outside.makespan_ns, 460);
        assert_eq!(outside.exposure.s6_stages, 1);
        assert_eq!(
            run(&net, &[(0, 2, 40), (1, 2, 40)], &profile)
                .exposure
                .s6_stages,
            0
        );
    }

    #[test]
    fn receiver_scope_limits_recovery_and_refines_exposed_uncovered_links() {
        let edges: Vec<_> = [
            (0, 4),
            (1, 5),
            (4, 7),
            (5, 7),
            (7, 6),
            (6, 2),
            (0, 8),
            (1, 8),
            (8, 3),
        ]
        .into_iter()
        .flat_map(|(src, dst)| [(src, dst, 5.0), (dst, src, 5.0)])
        .collect();
        let mut net = network(4, &edges, false);
        let Network::Fabric(fabric) = &mut net else {
            unreachable!();
        };
        fabric.devices[4..7].fill(Device::Nic);
        fabric.devices[8] = Device::NVSwitch;
        let mut profile = FlowProfile {
            ack_bytes: Some(10),
            congestion: Some(Congestion {
                recovery_ns: 75.0,
                max_utilization: 1.0,
                ecn: Some(EcnProxy {
                    packet_payload_bytes: 10,
                    data_header_bytes: 0,
                    kmin_bytes_by_bps: BTreeMap::from([(8_000_000_000, 20)]),
                    switch_buffer_bytes: 32 * 2u64.pow(20),
                    max_fan_in_without_recovery: 8,
                }),
                receiver_incast: Some(ReceiverIncast {
                    port_rate_bps: 8_000_000_000,
                    min_bytes: 40,
                    max_bytes: 1_000,
                }),
                ..Congestion::default()
            }),
            ..FlowProfile::default()
        };
        let cross = [(0, 2, 200), (1, 2, 200)];
        let covered = run(&net, &cross, &profile);
        assert_eq!(covered.makespan_ns, 555);
        assert_eq!(covered.exposure.s6_stages, 0);
        assert_eq!(covered.exposure.recovery.unwrap().eligible_flows, 2);
        let short = run(&net, &[(0, 2, 40), (1, 2, 40)], &profile);
        assert_eq!(short.exposure.s6_stages, 0);
        assert_eq!(short.exposure.recovery.unwrap().eligible_flows, 0);
        let striped = run(&net, &[(0, 3, 200), (0, 3, 200)], &profile);
        assert_eq!(striped.exposure.s6_stages, 0);
        assert_eq!(striped.exposure.recovery.unwrap().eligible_flows, 0);
        let local_incast = run(&net, &[(0, 3, 200), (1, 3, 200)], &profile);
        assert_eq!(local_incast.makespan_ns, 440);
        assert_eq!(local_incast.exposure.s6_stages, 1);
        assert_eq!(local_incast.exposure.recovery.unwrap().eligible_flows, 0);
        profile.congestion.as_mut().unwrap().recovery_ns = 0.0;
        let ack = run(&net, &cross, &profile);
        assert_eq!(ack.makespan_ns, 480);
        assert_eq!(ack.exposure.s6_stages, 1);
    }

    #[test]
    fn ecmp_skips_unreachable_branches_and_preserves_longer_routes() {
        let fabric = network(
            2,
            &[
                (0, 2, 0.0),
                (2, 1, 0.0),
                (0, 3, 7.0),
                (3, 4, 7.0),
                (4, 1, 7.0),
                (0, 5, 9.0),
            ],
            false,
        );
        let tasks = [ExecutionTask {
            route: Route {
                src: 0,
                dst: 1,
                path: vec![0, 3, 4, 1],
                duration_bound: 0,
                dimension: None,
                hop_count: 3,
            },
            bytes: 100,
            predecessors: 0,
            successors: vec![],
        }];
        let list = FlowList {
            tasks: &tasks,
            metadata: &[TaskMetadata::default()],
            plan_id: "test",
        };
        let model = backend(Fidelity::Flow, &fabric, &list, &FlowProfile::default()).unwrap();
        assert_eq!(
            model.run(&list, Capture::default()).unwrap().times,
            [[0, 121]]
        );
    }
}
