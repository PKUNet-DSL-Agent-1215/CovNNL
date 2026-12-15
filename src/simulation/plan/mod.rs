//! Execution plans, dependency validation and network routes.
pub mod presets;

use super::{
    topology::{bytes_per_ns, link_parameters, Network, Topology},
    Model,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub transfers: Vec<Transfer>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<LocalEvent>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalKind {
    Compute,
    Sync,
    Wait,
    Issue,
    SignalDelay,
}
impl LocalKind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Compute => "compute",
            Self::Sync => "sync",
            Self::Wait => "wait",
            Self::Issue => "issue",
            Self::SignalDelay => "signal_delay",
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalEvent {
    pub id: String,
    pub kind: LocalKind,
    pub rank: usize,
    #[serde(default)]
    pub duration_ns: u64,
    #[serde(default)]
    pub after: Vec<String>,
}
impl Plan {
    fn dependencies(&self) -> impl Iterator<Item = (&str, &[String])> {
        self.transfers
            .iter()
            .map(|t| (t.id.as_str(), t.after.as_slice()))
            .chain(
                self.events
                    .iter()
                    .map(|e| (e.id.as_str(), e.after.as_slice())),
            )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transfer {
    pub id: String,
    pub src: usize,
    pub dst: usize,
    pub bytes: u64,
    #[serde(default)]
    pub after: Vec<String>,
}

pub struct ExecutionTask {
    pub route: Route,
    pub bytes: u64,
    pub predecessors: usize,
    pub successors: Vec<usize>,
}

pub(crate) struct PreparedPlan {
    pub tasks: Vec<ExecutionTask>,
    pub order: Vec<usize>,
    pub rank_count: usize,
    pub payload_bytes: u64,
}

pub(crate) fn validated_rank_count(network: &Network) -> Result<usize, String> {
    let model = match network {
        Network::Dimensions(_) => Model::CongestionUnaware,
        Network::Fabric(_) => Model::CongestionAware,
    };
    Ok(Geometry::new(network, model)?.ranks)
}

pub(crate) fn prepare(
    network: &Network,
    plan: &Plan,
    model: Model,
) -> Result<PreparedPlan, String> {
    if plan.transfers.is_empty() && plan.events.is_empty() {
        return Err("expected at least one transfer or local event".into());
    }
    let mut geometry = Geometry::new(network, model)?;
    let mut ids = HashMap::new();
    let mut tasks = Vec::with_capacity(plan.transfers.len() + plan.events.len());
    let mut payload = 0u64;
    // The upstream queue starts at tick 1. Even a fully serialized run must fit.
    let mut serial_bound = 1u64;
    for (i, (id, after)) in plan.dependencies().enumerate() {
        if id.is_empty() || id.chars().any(char::is_control) || ids.insert(id, i).is_some() {
            return Err(format!("empty, non-printable or duplicate id: {id:?}"));
        }
        let (bytes, route) = if let Some(t) = plan.transfers.get(i) {
            (t.bytes, geometry.route(t, model)?)
        } else {
            let e = &plan.events[i - plan.transfers.len()];
            if e.rank >= geometry.ranks {
                return Err(format!("{id}: local rank out of range"));
            }
            let device = geometry.device_for_rank(e.rank) as i32;
            (
                0,
                Route {
                    dimension: None,
                    src: device,
                    dst: device,
                    path: vec![],
                    duration_bound: e.duration_ns,
                    hop_count: 0,
                },
            )
        };
        serial_bound = serial_bound
            .checked_add(route.duration_bound)
            .ok_or("plan exceeds event clock range")?;
        payload = payload.checked_add(bytes).ok_or("payload byte overflow")?;
        tasks.push(ExecutionTask {
            bytes,
            route,
            predecessors: after.len(),
            successors: vec![],
        });
    }
    for (i, (name, after)) in plan.dependencies().enumerate() {
        let mut seen = HashSet::new();
        for id in after {
            let &parent = ids
                .get(id.as_str())
                .ok_or_else(|| format!("{name}: unknown dependency {id}"))?;
            if !seen.insert(parent) {
                return Err(format!("{name}: duplicate dependency {id}"));
            }
            tasks[parent].successors.push(i);
        }
    }

    // Reject cycles before running or emitting any part of the trace.
    let mut pending: Vec<_> = tasks.iter().map(|t| t.predecessors).collect();
    let mut ready: Vec<_> = (0..tasks.len()).filter(|&i| pending[i] == 0).collect();
    let mut order = Vec::with_capacity(tasks.len());
    while let Some(i) = ready.pop() {
        order.push(i);
        for &next in &tasks[i].successors {
            pending[next] -= 1;
            if pending[next] == 0 {
                ready.push(next);
            }
        }
    }
    if order.len() != tasks.len() {
        return Err("dependency cycle in plan".into());
    }
    Ok(PreparedPlan {
        tasks,
        order,
        rank_count: geometry.ranks,
        payload_bytes: payload,
    })
}

fn ticks(value: f64) -> Result<u64, String> {
    if (0.0..2.0_f64.powi(64)).contains(&value) {
        Ok(value as u64)
    } else {
        Err("delay exceeds the ASTRA event-time range".into())
    }
}

pub struct Route {
    pub dimension: Option<usize>,
    pub src: i32,
    pub dst: i32,
    pub path: Vec<i32>,
    pub duration_bound: u64,
    pub hop_count: usize,
}
/// Topology information and route lookup for preparing a plan.
struct Geometry<'a> {
    cfg: &'a Network,
    ranks: usize,
    edges: BTreeMap<(usize, usize), (f64, f64)>,
    adjacent: Vec<Vec<usize>>,
    parents: HashMap<usize, Vec<usize>>,
}

impl<'a> Geometry<'a> {
    fn new(cfg: &'a Network, model: Model) -> Result<Self, String> {
        let mut g = Self {
            cfg,
            ranks: 1,
            edges: BTreeMap::new(),
            adjacent: vec![],
            parents: HashMap::new(),
        };
        let aware = model == Model::CongestionAware;
        match cfg {
            Network::Dimensions(d) => {
                let count = d.topology.len();
                if count == 0
                    || [d.npus_count.len(), d.bandwidth.len(), d.latency.len()] != [count; 3]
                {
                    return Err("expected four nonempty arrays with one entry per dimension".into());
                }
                if aware && count != 1 {
                    return Err(
                        "congestion_aware requires one dimension or an explicit fabric".into(),
                    );
                }
                for i in 0..count {
                    let n = d.npus_count[i];
                    if n < 2
                        || n > i32::MAX as usize / g.ranks
                        || (d.topology[i] == Topology::Switch && n == i32::MAX as usize)
                    {
                        return Err("npus_count must be >= 2 and fit native device IDs".into());
                    }
                    link_parameters(d.bandwidth[i], d.latency[i])?;
                    g.ranks *= n;
                }
            }
            Network::Fabric(f) => {
                if !aware {
                    return Err("explicit fabrics require congestion_aware".into());
                }
                g.ranks = f.rank_count();
                let n = f.devices.len();
                if g.ranks < 2 || n > i32::MAX as usize {
                    return Err(
                        "expected at least two GPU ranks and device IDs within the native range"
                            .into(),
                    );
                }
                g.adjacent.resize_with(n, Vec::new);
                for e in &f.links {
                    link_parameters(e.bandwidth, e.latency)?;
                    if e.src >= n
                        || e.dst >= n
                        || e.src == e.dst
                        || g.edges
                            .insert((e.src, e.dst), (e.bandwidth, e.latency))
                            .is_some()
                    {
                        return Err("invalid or duplicate directed link".into());
                    }
                    g.adjacent[e.src].push(e.dst);
                }
                for neighbors in &mut g.adjacent {
                    neighbors.sort_unstable();
                }
            }
        }
        Ok(g)
    }

    fn device_for_rank(&self, rank: usize) -> usize {
        match self.cfg {
            Network::Dimensions(_) => rank,
            Network::Fabric(fabric) => fabric.device_for_rank(rank),
        }
    }

    fn fabric_route(&mut self, src: usize, dst: usize) -> Result<Vec<usize>, String> {
        let parents = self.parents.entry(src).or_insert_with(|| {
            let mut parent = vec![usize::MAX; self.adjacent.len()];
            let mut queue = VecDeque::from([src]);
            parent[src] = src;
            while let Some(node) = queue.pop_front() {
                for &next in &self.adjacent[node] {
                    if parent[next] == usize::MAX {
                        parent[next] = node;
                        queue.push_back(next);
                    }
                }
            }
            parent
        });
        if parents[dst] == usize::MAX {
            return Err(format!("no directed path from {src} to {dst}"));
        }
        let mut path = vec![dst];
        let mut node = dst;
        while node != src {
            node = parents[node];
            path.push(node);
        }
        path.reverse();
        Ok(path)
    }

    fn route(&mut self, op: &Transfer, model: Model) -> Result<Route, String> {
        if op.src == op.dst || op.src >= self.ranks || op.dst >= self.ranks || op.bytes == 0 {
            return Err(format!(
                "{}: expected distinct in-range ranks and positive bytes",
                op.id
            ));
        }
        let mut src = op.src;
        let mut dst = op.dst;
        if let Network::Dimensions(d) = self.cfg {
            let mut dimension = 0;
            if model == Model::CongestionUnaware {
                let mut selected = None;
                for (i, &n) in d.npus_count.iter().enumerate() {
                    let (a, b) = (src % n, dst % n);
                    if a != b && selected.replace((i, a, b)).is_some() {
                        return Err(format!(
                            "{}: split a multi-dimension transfer at explicit relay ranks",
                            op.id
                        ));
                    }
                    src /= n;
                    dst /= n;
                }
                (dimension, src, dst) = selected.expect("distinct ranks differ in a coordinate");
            }
            let distance = src.abs_diff(dst);
            let hops = match d.topology[dimension] {
                Topology::Switch => 2,
                Topology::FullyConnected => 1,
                Topology::Ring => distance.min(d.npus_count[dimension] - distance),
            };
            let tx = op.bytes as f64 / bytes_per_ns(d.bandwidth[dimension]);
            let lat = d.latency[dimension];
            let duration_bound = if model == Model::CongestionUnaware {
                ticks(lat * hops as f64 + tx)?
            } else {
                ticks(lat + tx)?
                    .checked_mul(hops as u64)
                    .ok_or("route duration overflow")?
            };
            return Ok(Route {
                dimension: Some(dimension),
                src: src as i32,
                dst: dst as i32,
                path: vec![],
                hop_count: if model == Model::CongestionAware {
                    hops
                } else {
                    0
                },
                duration_bound,
            });
        }

        let src = self.device_for_rank(src);
        let dst = self.device_for_rank(dst);
        let path = self.fabric_route(src, dst)?;
        let mut duration_bound = 0u64;
        for pair in path.windows(2) {
            let (bw, lat) = self.edges[&(pair[0], pair[1])];
            let transit = ticks(lat + op.bytes as f64 / bytes_per_ns(bw))?;
            duration_bound = duration_bound
                .checked_add(transit)
                .ok_or("route duration overflow")?;
        }
        Ok(Route {
            dimension: None,
            src: src as i32,
            dst: dst as i32,
            hop_count: path.len() - 1,
            path: path.into_iter().map(|id| id as i32).collect(),
            duration_bound,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Plan;
    use crate::{
        json,
        presets::build_allreduce,
        simulation::{simulate, tests::verify_path, Model},
    };
    use serde_json::json;

    #[test]
    fn rank_dependencies_and_dimensions() {
        let net=serde_json::from_value(json!({"topology":["Ring","Switch"],"npus_count":[2,2],"latency":[100,300],"bandwidth":[1,2]})).unwrap();
        let mut p: Plan = serde_json::from_value(json!({"transfers":[
            {"id":"forward","src":1,"dst":3,"bytes":1024,"after":["receive"]},
            {"id":"receive","src":0,"dst":1,"bytes":1024}]}))
        .unwrap();
        let r = simulate(&net, &p, Model::CongestionUnaware).unwrap();
        assert_eq!(
            (
                r.transfers[0].dimension,
                r.transfers[0].start_ns,
                r.makespan_ns
            ),
            (Some(1), 1053, 2129)
        );
        assert!(r.links.is_none() && r.transfers[0].hops.is_none());
        verify_path(&r);
        assert!(simulate(&net, &p, Model::CongestionAware).is_err());
        p.transfers[0].src = 0;
        assert!(simulate(&net, &p, Model::CongestionUnaware)
            .unwrap_err()
            .contains("multi-dimension"));
    }

    #[test]
    fn fabric_fifo_and_disconnected_direction() {
        let n=serde_json::from_value(json!({"devices":["GPU","GPU","GPU","NIC","NVSwitch"],"links":[
            {"src":0,"dst":3,"bandwidth":2,"latency":20},{"src":1,"dst":3,"bandwidth":2,"latency":20},
            {"src":3,"dst":4,"bandwidth":1,"latency":40},{"src":4,"dst":2,"bandwidth":2,"latency":20}]})).unwrap();
        let mut p: Plan = serde_json::from_value(json!({"transfers":[
            {"id":"a","src":0,"dst":2,"bytes":1024},{"id":"b","src":1,"dst":2,"bytes":1024}]}))
        .unwrap();
        let r = simulate(&n, &p, Model::CongestionAware).unwrap();
        assert_eq!(
            json::report(&r).unwrap(),
            serde_json::to_string(&r).unwrap()
        );
        assert_eq!(r.transfers[1].hops.as_ref().unwrap()[1].queue_wait_ns, 953);
        assert_eq!(r.makespan_ns, 496 + 993 + 953 + 496);
        verify_path(&r);
        p.transfers[0].src = 2;
        p.transfers[0].dst = 0;
        assert!(simulate(&n, &p, Model::CongestionAware)
            .unwrap_err()
            .contains("no directed path"));
    }

    #[test]
    fn zero_tick_and_rejected_plans() {
        let n = serde_json::from_value(
            json!({"topology":["Ring"],"npus_count":[2],"bandwidth":[1000],"latency":[0]}),
        )
        .unwrap();
        let mut p = build_allreduce("tree", 2, 1).unwrap();
        let r = simulate(&n, &p, Model::CongestionAware).unwrap();
        assert_eq!(r.makespan_ns, 0);
        assert!(r.links.unwrap().iter().all(|l| l.utilization.is_none()));
        p.transfers[0].after = vec![p.transfers[1].id.clone()];
        assert!(simulate(&n, &p, Model::CongestionAware)
            .unwrap_err()
            .contains("cycle"));
        p.transfers[0].after = vec!["missing".into()];
        assert!(simulate(&n, &p, Model::CongestionAware)
            .unwrap_err()
            .contains("unknown dependency"));
        p.transfers[0].bytes = 0;
        assert!(simulate(&n, &p, Model::CongestionAware).is_err());
    }
}
