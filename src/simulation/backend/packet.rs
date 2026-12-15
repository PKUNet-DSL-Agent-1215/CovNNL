//! In-process packet transport for the aligned profile.
use super::{fabric, Capture, FlowList, NetworkBackend, NetworkRun};
use crate::simulation::{
    topology::{Device, Endpoint, Fabric, PathKind},
    Network,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::Path,
    thread,
    time::Instant,
};

const NO_TICK: u64 = u64::MAX;
const RESERVE: u64 = 4096;
const HOST_ECMP_SEED: u32 = 0x8bad_f00d;
const PACKET_HOP_CUTOFF: u128 = 1_000_000;
// At this size a full packet run still costs much less than the per-program
// budget. Keep small, densely interacting traffic exact.
const ADAPTIVE_EXACT_HOPS: u128 = 4_000_000;
const PACKET_BATCH: u32 = 32;
const PACKET_ADAPTIVE: u32 = 256;
const PACKET_WALL_BUDGET_MS: u64 = 8_000;
const MAX_PACKET_WALL_BUDGET_MS: u64 = 30_000;
const GIB_BITS: f64 = 8.0 * (1u64 << 30) as f64;
const NS_BITS: u128 = 8_000_000_000;

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Granularity {
    #[default]
    Auto,
    Exact,
    Batch,
    Adaptive,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Alignment {
    #[default]
    Ns3Aligned,
    #[serde(rename = "target_910b2c")]
    Target910b2c,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PacketOptions {
    profile: Alignment,
    buffer_mib: u64,
    pfc: bool,
    dcqcn: bool,
    granularity: Granularity,
    recovery_ns: u64,
    rate_ai_bps: u64,
    fast_recovery_steps: u32,
    wall_budget_ms: u64,
    ecmp_salts: [u64; 3],
    #[serde(skip)]
    started: Option<Instant>,
}

impl Default for PacketOptions {
    fn default() -> Self {
        Self {
            profile: Alignment::Ns3Aligned,
            buffer_mib: 32,
            pfc: true,
            dcqcn: true,
            granularity: Granularity::Auto,
            recovery_ns: 900_000,
            rate_ai_bps: 50_000_000,
            fast_recovery_steps: 1,
            wall_budget_ms: PACKET_WALL_BUDGET_MS,
            ecmp_salts: [1, 2, 3],
            started: None,
        }
    }
}

impl PacketOptions {
    pub fn for_program(mut self, started: Instant) -> Self {
        self.started = Some(started);
        self
    }

    pub fn load(path: &Path) -> Result<Self, String> {
        #[derive(Deserialize)]
        struct Profile {
            packet: PacketOptions,
        }
        let input = std::fs::read(path).map_err(|err| format!("{}: {err}", path.display()))?;
        let profile: Profile = serde_yaml_ng::from_slice(&input)
            .map_err(|err| format!("{}: {err}", path.display()))?;
        Ok(profile.packet)
    }

    fn config(&self, capture: Capture) -> Config {
        Config {
            payload: 1000,
            data_header: 48,
            ack_bytes: 60,
            alpha_period: 1000,
            decrease_period: 4000,
            recovery_period: self.recovery_ns,
            ai: self.rate_ai_bps,
            hai: 100_000_000,
            minimum: 100_000_000,
            wall_ms: self.wall_budget_ms,
            gain: 1.0 / 256.0,
            first_cnp: 1.0,
            fast_steps: self.fast_recovery_steps,
            flags: 1
                | 2
                | 4
                | (u32::from(self.dcqcn) << 4)
                | (u32::from(capture.trace) << 6)
                | (u32::from(self.pfc) << 7),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DomainReason {
    UnsupportedTopology,
    WallBudget,
    PauseCycle,
    ExcessivePause,
    BufferExhausted,
    PfcDisabled,
    NoProgress,
}

#[derive(Debug, Serialize)]
pub struct DomainIssue {
    pub reason: DomainReason,
    pub at_ns: Option<u64>,
    pub link: Option<[usize; 2]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PacketDiagnostics {
    pub profile: &'static str,
    pub first_pause_ns: Option<u64>,
    pub first_pause_link: Option<[usize; 2]>,
    pub xoff: u64,
    pub xon: u64,
    pub switch_xoff: u64,
    pub max_paused_ns: u64,
    pub marked_ack_groups: u64,
    pub events: u64,
    pub granularity: &'static str,
}

#[repr(C)]
struct Config {
    payload: u64,
    data_header: u64,
    ack_bytes: u64,
    alpha_period: u64,
    decrease_period: u64,
    recovery_period: u64,
    ai: u64,
    hai: u64,
    minimum: u64,
    wall_ms: u64,
    gain: f64,
    first_cnp: f64,
    fast_steps: u32,
    flags: u32,
}

#[repr(C)]
struct Port {
    line: u64,
    propagation: u64,
    kmin: u64,
    kmax: u64,
    headroom: u64,
    pmax: f64,
    source: u32,
    target: u32,
    reverse: u32,
    pause_shift: u32,
}

#[repr(C)]
#[derive(Default)]
struct Task {
    bytes: u64,
    window: u64,
    endpoint_rate: u64,
    endpoint_alpha: u64,
    forward: u32,
    forward_len: u32,
    reverse: u32,
    reverse_len: u32,
    successors: u32,
    successors_len: u32,
    pending: u32,
}

#[repr(C)]
#[derive(Clone, Default)]
struct Completion {
    start: u64,
    finish: u64,
    last_data: u64,
    max_queue: u64,
    decreases: u32,
    recoveries: u32,
    queue_port: u32,
    route_task: u32,
}

#[repr(C)]
#[derive(Clone, Debug, Default, Serialize)]
pub(super) struct PacketPortStats {
    pub data_wire_bytes: u64,
    pub ack_wire_bytes: u64,
    pub pfc_wire_bytes: u64,
    pub busy_ns: u64,
    pub peak_queue_bytes: u64,
    pub queued_frames: u64,
    pub queue_wait_frame_ns: u64,
    pub xoff: u64,
    pub xon: u64,
    pub paused_ns: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct PacketLink {
    pub link: [usize; 2],
    pub capacity_bps: u64,
    #[serde(flatten)]
    pub stats: PacketPortStats,
}

#[derive(Debug, Serialize)]
pub(super) struct PacketRoute {
    pub forward: Vec<usize>,
    pub acknowledgement: Vec<usize>,
}

#[repr(C)]
#[derive(Default)]
struct RawResult {
    time: u64,
    first_pause: u64,
    feedback: u64,
    xoff: u64,
    xon: u64,
    switch_xoff: u64,
    paused_ns: u64,
    events: u64,
    first_pause_port: u32,
    domain_port: u32,
    status: u32,
}

extern "C" {
    fn astra_packet_run(
        config: *const Config,
        buffers: *const u64,
        nodes: u32,
        ports: *const Port,
        num_ports: u32,
        tasks: *const Task,
        num_tasks: u32,
        indices: *const u32,
        checkpoint_ns: u64,
        times: *mut Completion,
        port_stats: *mut PacketPortStats,
        out: *mut RawResult,
    );
}

#[derive(Default)]
struct PlanInput {
    tasks: Vec<Task>,
    indices: Vec<u32>,
}

impl PlanInput {
    fn append(&mut self, values: &[u32]) -> Result<(u32, u32), String> {
        let start = self.indices.len();
        self.indices.extend_from_slice(values);
        if self.indices.len() > u32::MAX as usize {
            return Err("packet route table exceeds the native index space".into());
        }
        Ok((start as u32, values.len() as u32))
    }
}

struct Routing<'a> {
    fabric: &'a Fabric,
    ports: Vec<Port>,
    incoming: Vec<Vec<u32>>,
    buffers: Vec<u64>,
    tables: HashMap<usize, Vec<Vec<u32>>>,
    ethernet: Vec<bool>,
    endpoints: Vec<Option<Endpoint>>,
    salt: Option<u64>,
}

fn target_hash(src: usize, dst: usize, ordinal: u16, hop: usize, salt: u64) -> u64 {
    let mut x = salt
        ^ ((src as u64) << 48)
        ^ ((dst as u64) << 32)
        ^ (u64::from(ordinal) << 16)
        ^ hop as u64;
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn hash(words: [u32; 3], seed: u32) -> u32 {
    let mut h = seed;
    for word in words {
        let k = word
            .wrapping_mul(0xcc9e2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b873593);
        h = (h ^ k)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe6546b64);
    }
    h ^= 12;
    h = (h ^ (h >> 16)).wrapping_mul(0x85ebca6b);
    h = (h ^ (h >> 13)).wrapping_mul(0xc2b2ae35);
    h ^ (h >> 16)
}

fn thresholds(rate: u64) -> (u64, u64) {
    // The pinned config lists decimal kB per line rate. Other rates use the
    // nearest row, with the lower rate winning an exact tie.
    let table: [(u64, u64, u64); 6] = [
        (25_000_000_000, 100_000, 400_000),
        (40_000_000_000, 200_000, 800_000),
        (100_000_000_000, 400_000, 1_600_000),
        (200_000_000_000, 600_000, 2_400_000),
        (400_000_000_000, 800_000, 3_200_000),
        (2_400_000_000_000, 800_000, 3_200_000),
    ];
    let (_, low, high) = table
        .into_iter()
        .min_by_key(|&(bps, _, _)| (bps.abs_diff(rate), bps))
        .unwrap();
    (low, high)
}

impl<'a> Routing<'a> {
    fn new(fabric: &'a Fabric, buffer: u64, salt: Option<u64>) -> Result<Self, String> {
        let count = fabric.devices.len();
        if count > u16::MAX as usize {
            return Err("packet alignment requires 16-bit device IDs".into());
        }
        let mut links = BTreeMap::new();
        for edge in &fabric.links {
            let line = (edge.bandwidth * GIB_BITS).round();
            let propagation = edge.latency.round();
            if edge.src >= count
                || edge.dst >= count
                || edge.src == edge.dst
                || !(1.0..2.0_f64.powi(52)).contains(&line)
                || !(0.0..1e12).contains(&propagation)
                || links
                    .insert(
                        (edge.src, edge.dst),
                        (
                            line as u64,
                            propagation as u64,
                            edge.endpoint.or(edge.legacy_endpoint),
                        ),
                    )
                    .is_some()
            {
                return Err("invalid or duplicate packet link".into());
            }
        }
        let nic_rate = links
            .iter()
            .find_map(|(&(src, _), &(line, _, endpoint))| {
                (src == fabric.device_for_rank(0)
                    && (salt.is_none()
                        || endpoint.is_some_and(|tag| matches!(tag.kind, Some(PathKind::Roce)))))
                .then_some(line)
            })
            .unwrap_or(1);
        let index: BTreeMap<_, _> = links.keys().copied().zip(0u32..).collect();
        let mut incoming = vec![vec![]; count];
        let mut buffers = vec![buffer; count];
        let mut ports = Vec::new();
        let mut ethernet = Vec::new();
        let mut endpoints = Vec::new();
        for ((source, target), (line, propagation, endpoint)) in links {
            let reverse = *index
                .get(&(target, source))
                .ok_or_else(|| format!("missing return link for {source}>{target}"))?;
            let headroom = u64::try_from(u128::from(line) * u128::from(propagation) / NS_BITS * 3)
                .map_err(|_| "packet link headroom exceeds the supported range")?;
            let mut shift = 3;
            let mut rate = line;
            while rate > nic_rate && shift > 0 {
                shift -= 1;
                rate /= 2;
            }
            let (from, to) = (fabric.devices[source], fabric.devices[target]);
            let roce = salt.is_none()
                || match endpoint.and_then(|tag| tag.kind) {
                    Some(PathKind::Roce) => true,
                    Some(_) => false,
                    None => matches!(
                        (from, to),
                        (Device::Nic | Device::Switch, Device::Nic | Device::Switch)
                    ),
                };
            let (kmin, kmax) = if from == Device::Gpu || !roce {
                (0, 0)
            } else {
                buffers[source] = buffers[source]
                    .checked_sub(RESERVE + headroom)
                    .ok_or_else(|| format!("reserved headroom exhausts switch {source}"))?;
                thresholds(line)
            };
            incoming[target].push(ports.len() as u32);
            ethernet.push(roce);
            endpoints.push(endpoint);
            ports.push(Port {
                line,
                propagation,
                kmin,
                kmax,
                headroom,
                pmax: 0.2,
                source: source as u32,
                target: target as u32,
                reverse,
                pause_shift: shift,
            });
        }
        Ok(Self {
            fabric,
            ports,
            buffers,
            incoming,
            tables: HashMap::new(),
            ethernet,
            endpoints,
            salt,
        })
    }

    fn path(
        &mut self,
        src: usize,
        dst: usize,
        sport: u16,
        dport: u16,
        canonical: bool,
    ) -> Result<Vec<u32>, String> {
        if src >= self.fabric.devices.len() || dst >= self.fabric.devices.len() {
            return Err("packet endpoint is outside the fabric".into());
        }
        let table = self.tables.entry(dst).or_insert_with(|| {
            let count = self.fabric.devices.len();
            let mut distance = vec![usize::MAX; count];
            let mut next = vec![vec![]; count];
            distance[dst] = 0;
            let mut pending = VecDeque::from([dst]);
            while let Some(node) = pending.pop_front() {
                let hops = distance[node] + 1;
                for &edge in &self.incoming[node] {
                    let peer = self.ports[edge as usize].source as usize;
                    if distance[peer] == usize::MAX {
                        distance[peer] = hops;
                        if self.fabric.devices[peer] != Device::Gpu {
                            pending.push_back(peer);
                        }
                    }
                    if distance[peer] == hops {
                        next[peer].push(edge);
                    }
                }
            }
            next
        });
        let pair = [
            0x0b00_0001 + ((src as u32) << 8),
            0x0b00_0001 + ((dst as u32) << 8),
            u32::from(sport) | (u32::from(dport) << 16),
        ];
        let mut node = src;
        let mut path = Vec::new();
        while node != dst {
            let edges = &table[node];
            if edges.is_empty() {
                return Err(format!("unreachable packet endpoint {src}>{dst}"));
            }
            let seed = if node == src {
                HOST_ECMP_SEED
            } else {
                node as u32
            };
            let choice = if canonical || edges.len() == 1 {
                0
            } else if let Some(salt) = self.salt {
                let ordinal = if sport == 100 { dport } else { sport };
                (target_hash(src, dst, ordinal, node, salt) % edges.len() as u64) as usize
            } else {
                hash(pair, seed) as usize % edges.len()
            };
            let id = edges[choice];
            node = self.ports[id as usize].target as usize;
            path.push(id);
        }
        Ok(path)
    }

    fn window(&self, forward: &[u32], reverse: &[u32], payload: u64) -> Result<u64, String> {
        let mut round_trip = 0u128;
        let mut slowest = u64::MAX;
        for &id in forward {
            let port = &self.ports[id as usize];
            round_trip += u128::from(port.propagation)
                + u128::from(payload) * NS_BITS / u128::from(port.line);
            slowest = slowest.min(port.line);
        }
        for &id in reverse {
            round_trip += u128::from(self.ports[id as usize].propagation);
        }
        u64::try_from(round_trip * u128::from(slowest) / NS_BITS)
            .map_err(|_| "packet credit window exceeds integer range".into())
    }

    fn compile(
        &mut self,
        list: &FlowList<'_>,
        config: &mut Config,
        options: &PacketOptions,
    ) -> Result<PlanInput, String> {
        if list.tasks.len() > u32::MAX as usize {
            return Err("too many packet operations".into());
        }
        let mut result = PlanInput::default();
        let mut ports = HashMap::<_, u16>::new();
        let mut hops = 0u128;
        for task in list.tasks {
            if task.successors.iter().any(|&id| id >= list.tasks.len()) {
                return Err("packet successor is outside the operation list".into());
            }
            let mut input = Task {
                bytes: task.route.duration_bound,
                pending: u32::try_from(task.predecessors).map_err(|_| "too many prerequisites")?,
                ..Task::default()
            };
            let successors: Vec<_> = task.successors.iter().map(|&id| id as u32).collect();
            (input.successors, input.successors_len) = result.append(&successors)?;
            if task.bytes > 0 {
                let src = task.route.src as usize;
                let dst = task.route.dst as usize;
                if src == dst {
                    return Err("packet transfers require distinct endpoints".into());
                }
                let port = ports.entry((src, dst)).or_insert(10000);
                let forward = self.path(src, dst, *port, 100, false)?;
                let mut reverse = self.path(dst, src, 100, *port, false)?;
                if task.route.path.len().saturating_sub(1) > forward.len() {
                    return Err(format!("explicit non-shortest packet route {src}>{dst} is outside the aligned profile"));
                }
                input.bytes = task.bytes;
                if self.salt.is_some() && forward.iter().all(|&id| !self.ethernet[id as usize]) {
                    let mut rate = u64::MAX;
                    let mut alpha = 0u64;
                    for &id in &forward {
                        let edge = &self.ports[id as usize];
                        let tag = self.endpoints[id as usize]
                            .ok_or("target endpoint path lacks alpha and beta")?;
                        rate = rate
                            .min(edge.line)
                            .min((8e12 / tag.beta_ps_per_byte) as u64);
                        alpha = alpha.max((tag.alpha_us * 1000.0).round() as u64);
                    }
                    if rate == 0 {
                        return Err("target endpoint cap rounds to zero".into());
                    }
                    input.endpoint_rate = rate;
                    input.endpoint_alpha = alpha;
                    reverse.clear();
                } else {
                    if forward
                        .iter()
                        .chain(&reverse)
                        .any(|&id| !self.ethernet[id as usize])
                    {
                        return Err(
                            "a target packet route mixes RoCE and an endpoint-only transport"
                                .into(),
                        );
                    }
                    let canonical = if self.salt.is_none() {
                        self.path(src, dst, *port, 100, true)?
                    } else {
                        forward.clone()
                    };
                    let canonical_rev = if self.salt.is_none() {
                        self.path(dst, src, 100, *port, true)?
                    } else {
                        reverse.clone()
                    };
                    input.window = self.window(&canonical, &canonical_rev, config.payload)?;
                }
                *port = port.wrapping_add(1);
                let frames = u128::from(task.bytes.div_ceil(config.payload));
                hops += frames * (forward.len() + reverse.len()) as u128;
                (input.forward, input.forward_len) = result.append(&forward)?;
                (input.reverse, input.reverse_len) = result.append(&reverse)?;
            }
            result.tasks.push(input);
        }
        config.flags |= match options.granularity {
            Granularity::Auto if hops > PACKET_HOP_CUTOFF => PACKET_BATCH,
            Granularity::Batch => PACKET_BATCH,
            Granularity::Adaptive if hops > ADAPTIVE_EXACT_HOPS => PACKET_BATCH | PACKET_ADAPTIVE,
            Granularity::Auto | Granularity::Exact | Granularity::Adaptive => 0,
        };
        Ok(result)
    }
}

pub(super) struct Packet<'a> {
    network: &'a Network,
    options: PacketOptions,
}

impl<'a> Packet<'a> {
    pub(super) fn new(network: &'a Network, options: PacketOptions) -> Self {
        Self { network, options }
    }
}

impl NetworkBackend for Packet<'_> {
    fn run(&self, list: &FlowList<'_>, capture: Capture) -> Result<NetworkRun, String> {
        if !matches!(self.options.buffer_mib, 1..=16_384)
            || !(1..=MAX_PACKET_WALL_BUDGET_MS).contains(&self.options.wall_budget_ms)
            || !matches!(self.options.recovery_ns, 1..=1_000_000_000)
            || self.options.rate_ai_bps > 1_000_000_000_000
        {
            return Err("invalid packet profile size, speed or timer".into());
        }
        let started = self.options.started.unwrap_or_else(Instant::now);
        if self.options.profile == Alignment::Ns3Aligned {
            return self.run_route(list, capture, None, started);
        }
        let [a, b, c] = self.options.ecmp_salts;
        if a == b || a == c || b == c {
            return Err("packet ecmp_salts must be distinct".into());
        }
        let available = thread::available_parallelism().map_or(1, |n| n.get());
        let parallel = match std::env::var_os("COVNNL_PACKET_THREADS") {
            Some(value) => value
                .to_str()
                .and_then(|raw| raw.parse::<std::num::NonZeroUsize>().ok())
                .ok_or("COVNNL_PACKET_THREADS must be a positive integer")?
                .get()
                .min(available),
            None => available,
        };
        let mut samples = Vec::with_capacity(3);
        let mut runs = Vec::with_capacity(3);
        for salts in [a, b, c].chunks(parallel) {
            let ordered = thread::scope(|scope| {
                let mut workers = Vec::new();
                for &salt in &salts[1..] {
                    workers.push(
                        scope.spawn(move || self.run_route(list, capture, Some(salt), started)),
                    );
                }
                let mut results = vec![self.run_route(list, capture, Some(salts[0]), started)];
                for worker in workers {
                    results.push(
                        worker
                            .join()
                            .unwrap_or_else(|_| Err("packet scoring thread panicked".into())),
                    );
                }
                results
            });
            for result in ordered {
                let run = result?;
                if run.out_of_domain.is_some() {
                    return Ok(run);
                }
                samples.push(run.makespan_ns);
                runs.push(run);
            }
        }
        runs.sort_by_key(|run| run.makespan_ns);
        let spread = runs[2].makespan_ns - runs[0].makespan_ns;
        let mut median = runs.swap_remove(1);
        median.exposure.ecmp_median_ns = median.makespan_ns;
        median.exposure.ecmp_spread_ns = spread;
        median.exposure.ecmp_samples_ns = samples;
        Ok(median)
    }
}

impl Packet<'_> {
    fn run_route(
        &self,
        list: &FlowList<'_>,
        capture: Capture,
        salt: Option<u64>,
        started: Instant,
    ) -> Result<NetworkRun, String> {
        let mut run = NetworkRun::empty(list.tasks.len(), capture);
        let mut config = self.options.config(capture);
        let mut prepare = || {
            let graph = fabric(self.network)?;
            let mut routing = Routing::new(&graph, self.options.buffer_mib << 20, salt)?;
            let plan = routing.compile(list, &mut config, &self.options)?;
            // The compiled routing topology has no pointers to the input fabric.
            Ok::<_, String>((routing.ports, routing.buffers, plan))
        };
        let (ports, buffers, plan) = match prepare() {
            Ok(input) => input,
            Err(detail) => {
                run.out_of_domain = Some(DomainIssue {
                    reason: DomainReason::UnsupportedTopology,
                    at_ns: None,
                    link: None,
                    detail: Some(detail),
                });
                return Ok(run);
            }
        };
        let mut rows = vec![Completion::default(); plan.tasks.len()];
        let mut port_stats = capture
            .trace
            .then(|| vec![PacketPortStats::default(); ports.len()]);
        let mut result = RawResult::default();
        config.wall_ms = config
            .wall_ms
            .saturating_sub(started.elapsed().as_millis() as u64);
        if config.wall_ms == 0 {
            run.out_of_domain = Some(DomainIssue {
                reason: DomainReason::WallBudget,
                at_ns: None,
                link: None,
                detail: None,
            });
            return Ok(run);
        }
        // The vectors own every buffer for the full call. The native side
        // copies the input and writes exactly one result per task.
        unsafe {
            astra_packet_run(
                &config,
                buffers.as_ptr(),
                buffers.len() as u32,
                ports.as_ptr(),
                ports.len() as u32,
                plan.tasks.as_ptr(),
                plan.tasks.len() as u32,
                plan.indices.as_ptr(),
                NO_TICK,
                rows.as_mut_ptr(),
                port_stats
                    .as_mut()
                    .map_or(std::ptr::null_mut(), Vec::as_mut_ptr),
                &mut result,
            );
        }
        let link = |id| {
            ports
                .get(id as usize)
                .map(|p| [p.source as usize, p.target as usize])
        };
        run.packet = Some(PacketDiagnostics {
            profile: if salt.is_some() {
                "target_910b2c"
            } else {
                "ns3_aligned"
            },
            first_pause_ns: (result.first_pause != NO_TICK).then_some(result.first_pause),
            first_pause_link: link(result.first_pause_port),
            xoff: result.xoff,
            xon: result.xon,
            switch_xoff: result.switch_xoff,
            max_paused_ns: result.paused_ns,
            marked_ack_groups: result.feedback,
            events: result.events,
            granularity: match config.flags & (PACKET_ADAPTIVE | PACKET_BATCH) {
                flags if flags & PACKET_ADAPTIVE != 0 => "adaptive",
                PACKET_BATCH => "batch",
                _ => "exact",
            },
        });
        let reason = match result.status {
            0 if !self.options.pfc && result.first_pause != NO_TICK => {
                Some(DomainReason::PfcDisabled)
            }
            0 => None,
            1 => Some(DomainReason::WallBudget),
            2 => Some(DomainReason::PauseCycle),
            3 => Some(DomainReason::ExcessivePause),
            4 => Some(DomainReason::BufferExhausted),
            5 => Some(DomainReason::NoProgress),
            _ => return Err("native packet transport failed".into()),
        };
        if let Some(reason) = reason {
            run.out_of_domain = Some(DomainIssue {
                reason,
                at_ns: Some(if matches!(reason, DomainReason::PfcDisabled) {
                    result.first_pause
                } else {
                    result.time
                }),
                link: link(if matches!(reason, DomainReason::PfcDisabled) {
                    result.first_pause_port
                } else {
                    result.domain_port
                }),
                detail: None,
            });
            return Ok(run);
        }
        run.makespan_ns = result.time;
        if let Some(stats) = port_stats {
            run.packet_links = ports
                .iter()
                .zip(stats)
                .map(|(port, stats)| PacketLink {
                    link: [port.source as usize, port.target as usize],
                    capacity_bps: port.line,
                    stats,
                })
                .collect();
        }
        for (id, row) in rows.into_iter().enumerate() {
            run.times[id] = [row.start, row.finish];
            if let Some(entry) = run.observations.get_mut(id) {
                let task = &list.tasks[id];
                let selected = plan.tasks.get(row.route_task as usize);
                let endpoint = selected.is_some_and(|task| task.endpoint_rate > 0);
                entry.model_branch = if task.bytes == 0 {
                    "local"
                } else if endpoint {
                    "endpoint"
                } else {
                    "packet"
                }
                .into();
                if task.bytes > 0 {
                    let selected = selected.ok_or("missing packet route observation")?;
                    let route = |offset: u32, length: u32| {
                        let begin = offset as usize;
                        let mut path = Vec::with_capacity(length as usize + 1);
                        for &index in &plan.indices[begin..begin + length as usize] {
                            let port = &ports[index as usize];
                            if path.is_empty() {
                                path.push(port.source as usize);
                            }
                            path.push(port.target as usize);
                        }
                        path
                    };
                    entry.packet_route = Some(PacketRoute {
                        forward: route(selected.forward, selected.forward_len),
                        acknowledgement: if endpoint {
                            Vec::new()
                        } else {
                            route(selected.reverse, selected.reverse_len)
                        },
                    });
                    entry.data_end_ns = (row.last_data != NO_TICK).then_some(row.last_data);
                    entry.bottleneck_link = link(row.queue_port);
                    entry.queue_depth = entry.bottleneck_link.map(|_| row.max_queue);
                    entry.ideal_ns =
                        (task.route.duration_bound > 0).then_some(task.route.duration_bound);
                    entry.acknowledgement_ns = (!endpoint)
                        .then(|| row.finish.checked_sub(row.last_data))
                        .flatten();
                    entry.congestion = Some(serde_json::json!({
                        "rate_decreases":row.decreases, "rate_recoveries":row.recoveries,
                    }));
                }
            }
        }
        Ok(run)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::backend::{simulate_network_with_packet, Fidelity, FlowProfile};
    use crate::simulation::Plan;

    #[test]
    fn target_endpoints_share_issue_engine_and_obey_beta_without_roce() {
        let links = [[0, 1], [1, 0], [0, 2], [2, 0]].map(|[src, dst]| {
            serde_json::json!({"src":src,"dst":dst,"latency":0,"bandwidth":400e9/GIB_BITS,
                "endpoint":{"kind":"hccs","alpha_us":1.0,"beta_ps_per_byte":40.0}})
        });
        let network = serde_json::from_value(serde_json::json!({
            "devices":["GPU","GPU","GPU"], "links":links,
        }))
        .unwrap();
        let plan: Plan = serde_json::from_value(serde_json::json!({
            "transfers":[{"id":"a","src":0,"dst":1,"bytes":25000},
                         {"id":"b","src":0,"dst":2,"bytes":25000}],
        }))
        .unwrap();
        let run = simulate_network_with_packet(
            &network,
            &plan,
            Fidelity::Packet,
            &FlowProfile::default(),
            &PacketOptions {
                profile: Alignment::Target910b2c,
                ..PacketOptions::default()
            },
            None,
        )
        .unwrap();
        assert!(run.out_of_domain.is_none());
        assert_eq!(run.times, [[0, 2000], [0, 3000]]);
        assert_eq!(run.exposure.ecmp_samples_ns, [3000; 3]);
        assert_eq!(run.packet.unwrap().xoff, 0);
    }

    #[test]
    fn single_flow_batch_matches_packet_credit_timing() {
        let links = [[0, 2], [2, 0], [2, 3], [3, 2], [3, 1], [1, 3]].map(|[src, dst]| {
            serde_json::json!({
                "src":src, "dst":dst, "latency":1000, "bandwidth":
                (if src == 0 || dst == 0 {800e9} else {400e9}) / GIB_BITS,
            })
        });
        let network = serde_json::from_value(serde_json::json!({
            "devices": ["GPU", "GPU", "Switch", "Switch"],
            "links": links,
        }))
        .unwrap();
        for bytes in [4096, 16 << 20, 256 << 20 | 23] {
            let plan: Plan = serde_json::from_value(serde_json::json!({
                "transfers":[{"id":"bulk","src":0,"dst":1,"bytes":bytes}],
                "events":[{"id":"done","rank":1,"kind":"wait","after":["bulk"],"duration_ns":19}],
            }))
            .unwrap();
            let run = |granularity| {
                simulate_network_with_packet(
                    &network,
                    &plan,
                    Fidelity::Packet,
                    &FlowProfile::default(),
                    &PacketOptions {
                        granularity,
                        ..PacketOptions::default()
                    },
                    None,
                )
                .unwrap()
            };
            let exact = run(Granularity::Exact);
            let batch = run(Granularity::Batch);
            assert!(exact.out_of_domain.is_none() && batch.out_of_domain.is_none());
            assert_eq!(batch.times, exact.times);
            assert!(batch.packet.unwrap().events < exact.packet.unwrap().events);
        }
    }

    #[test]
    fn adaptive_batch_preserves_pause_and_resume_on_a_shared_path() {
        let mut links = Vec::new();
        let mut link = |a, b, line, latency| {
            for (src, dst) in [(a, b), (b, a)] {
                links.push(serde_json::json!({
                    "src": src, "dst": dst, "latency": latency, "bandwidth": line / GIB_BITS,
                }));
            }
        };
        for src in 0..6 {
            link(src, 7, 400e9, 3000 + src * 31);
        }
        link(7, 8, 400e9, 3500);
        link(8, 9, 400e9, 3500);
        link(9, 6, 200e9, 3000);
        let network = serde_json::from_value(serde_json::json!({
            "devices": ["GPU", "GPU", "GPU", "GPU", "GPU", "GPU", "GPU",
                        "Switch", "Switch", "Switch"],
            "links": links,
        }))
        .unwrap();
        for mib in [6, 90] {
            let mut transfers: Vec<_> = (0..6)
                .map(|src| {
                    serde_json::json!({
                        "id": format!("in-{src}"), "src": src, "dst": 6,
                        "bytes": (mib << 20) + 29 * (src + 1),
                    })
                })
                .collect();
            transfers.push(serde_json::json!({
                "id": "after", "src": 6, "dst": 0, "bytes": 129 * 1024 + 13,
                "after": (0..6).map(|src| format!("in-{src}")).collect::<Vec<_>>(),
            }));
            let plan = serde_json::from_value(serde_json::json!({"transfers": transfers})).unwrap();
            let score = |granularity| {
                simulate_network_with_packet(
                    &network,
                    &plan,
                    Fidelity::Packet,
                    &FlowProfile::default(),
                    &PacketOptions {
                        buffer_mib: 16,
                        granularity,
                        ..PacketOptions::default()
                    },
                    None,
                )
                .unwrap()
            };
            let exact = score(Granularity::Exact);
            let adaptive = score(Granularity::Adaptive);
            assert!(exact.out_of_domain.is_none() && adaptive.out_of_domain.is_none());
            let expected = exact.packet.unwrap();
            let observed = adaptive.packet.unwrap();
            if mib == 6 {
                assert_eq!(observed.granularity, "exact");
                assert_eq!(adaptive.times, exact.times);
            } else {
                assert_eq!(observed.granularity, "adaptive");
                assert!(expected.xoff > 0);
                assert_eq!((observed.xoff, observed.xon), (expected.xoff, expected.xon));
                assert!(observed.events < expected.events);
                assert!(adaptive.makespan_ns.abs_diff(exact.makespan_ns) <= exact.makespan_ns / 50);
            }
        }
    }
}
