//! All-reduce bandwidth and scratch references for a bound Task.
use crate::collective::contract::TaskSpec;
use crate::simulation::topology::{bytes_per_ns, Network, Topology};
use serde::Serialize;

pub(crate) fn uniform_link(network: &Network) -> Option<(f64, f64)> {
    match network {
        Network::Dimensions(d) if d.topology.len() == 1 => Some((d.bandwidth[0], d.latency[0])),
        Network::Fabric(fabric) => {
            let first = fabric.links.first()?;
            fabric
                .links
                .iter()
                .all(|edge| edge.bandwidth == first.bandwidth && edge.latency == first.latency)
                .then_some((first.bandwidth, first.latency))
        }
        _ => None,
    }
}

pub fn put_idle_ns(network: &Network, bytes: u64) -> Option<u64> {
    let (bandwidth, latency) = uniform_link(network)?;
    Some((latency + bytes as f64 / bytes_per_ns(bandwidth)).floor() as u64)
}

fn ranks_bytes(task: &TaskSpec, directions: u128) -> u128 {
    let n = task.ranks.len() as u128;
    directions * (n - 1) * u128::from(task.message_bytes) / n
}

fn regular_degree(topology: Topology, world: usize, group: usize) -> usize {
    match topology {
        Topology::FullyConnected => group - 1,
        Topology::Ring if world > 2 => 2,
        Topology::Ring | Topology::Switch => 1,
    }
}

pub fn bandwidth_bound_ns(task: &TaskSpec, network: &Network) -> Option<u64> {
    let bytes = ranks_bytes(task, 2) as f64;
    let bandwidth = match network {
        Network::Dimensions(d) if d.topology.len() == 1 => {
            let degree = regular_degree(d.topology[0], d.npus_count[0], task.ranks.len());
            degree as f64 * bytes_per_ns(d.bandwidth[0])
        }
        Network::Fabric(fabric) => task
            .ranks
            .iter()
            .map(|&rank| {
                let device = fabric.device_for_rank(rank);
                let (mut outgoing, mut incoming) = (0.0, 0.0);
                for edge in &fabric.links {
                    if edge.src == device {
                        outgoing += bytes_per_ns(edge.bandwidth);
                    }
                    if edge.dst == device {
                        incoming += bytes_per_ns(edge.bandwidth);
                    }
                }
                outgoing.min(incoming)
            })
            .min_by(f64::total_cmp)?,
        _ => return None,
    };
    (bandwidth > 0.0).then(|| (bytes / bandwidth).ceil() as u64)
}

pub(super) fn scratch_rounds(task: &TaskSpec, chunk_bytes: u64) -> Option<u64> {
    let slots = task.max_scratch_bytes_per_rank?.checked_div(chunk_bytes)?;
    let capacity = u128::from(slots * chunk_bytes);
    let incoming = ranks_bytes(task, 1);
    (capacity != 0 && capacity < incoming).then(|| incoming.div_ceil(capacity) as u64)
}

pub fn scratch_reference_ns(task: &TaskSpec, network: &Network, chunks: usize) -> Option<u64> {
    let chunk_bytes = task.message_bytes.checked_div(chunks as u64)?;
    let rounds = scratch_rounds(task, chunk_bytes)?;
    rounds
        .checked_add(1)?
        .checked_mul(put_idle_ns(network, chunk_bytes)?)
}

#[derive(Serialize)]
pub struct Bounds {
    pub bandwidth_ns: Option<u64>,
    pub scratch_reference_ns: Option<u64>,
    pub reference_ns: Option<u64>,
    pub ratio: Option<f64>,
}

impl Bounds {
    pub fn new(task: &TaskSpec, network: &Network, chunks: usize, makespan_ns: u64) -> Self {
        let bandwidth_ns = bandwidth_bound_ns(task, network);
        let scratch_reference_ns = scratch_reference_ns(task, network, chunks);
        let reference_ns = bandwidth_ns.max(scratch_reference_ns);
        let ratio = reference_ns
            .filter(|&ns| ns > 0)
            .map(|ns| (100.0 * makespan_ns as f64 / ns as f64).round() / 100.0);
        Self {
            bandwidth_ns,
            scratch_reference_ns,
            reference_ns,
            ratio,
        }
    }
}

#[derive(Serialize)]
pub struct ChunkCost {
    pub chunks_per_rank: usize,
    pub chunk_bytes: u64,
    pub put_idle_ns: Option<u64>,
    pub alpha_percent: Option<u64>,
    pub scratch_slots: Option<u64>,
    pub scratch_reference_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<&'static str>,
}

#[derive(Serialize)]
pub struct ProblemCard<'a> {
    pub ranks: &'a [usize],
    pub message_bytes: u64,
    pub max_scratch_bytes_per_rank: Option<u64>,
    pub bandwidth_bound_ns: Option<u64>,
    pub latency_ns: Option<f64>,
    pub bandwidth_gib_s: Option<f64>,
    pub links_per_rank: Option<usize>,
    pub chunks: Vec<ChunkCost>,
}

pub fn problem_card<'a>(task: &'a TaskSpec, network: &Network) -> ProblemCard<'a> {
    let uniform = uniform_link(network);
    let links_per_rank = match network {
        Network::Dimensions(d) if d.topology.len() == 1 => Some(regular_degree(
            d.topology[0],
            d.npus_count[0],
            task.ranks.len(),
        )),
        Network::Fabric(fabric) => {
            let mut degrees = task.ranks.iter().map(|&rank| {
                fabric
                    .links
                    .iter()
                    .filter(|edge| edge.src == fabric.device_for_rank(rank))
                    .count()
            });
            degrees.next().filter(|&first| degrees.all(|n| n == first))
        }
        _ => None,
    };
    let default_chunks = [task.ranks.len()];
    let chunks = task
        .allowed_chunks_per_rank
        .as_deref()
        .unwrap_or(&default_chunks)
        .iter()
        .map(|&chunks| {
            let chunk_bytes = task.message_bytes / chunks as u64;
            let put_idle_ns = put_idle_ns(network, chunk_bytes);
            let scratch_slots = task
                .max_scratch_bytes_per_rank
                .and_then(|scratch| scratch.checked_div(chunk_bytes));
            ChunkCost {
                chunks_per_rank: chunks,
                chunk_bytes,
                put_idle_ns,
                alpha_percent: uniform.zip(put_idle_ns).and_then(|((_, alpha), ns)| {
                    (ns != 0).then(|| (100.0 * alpha / ns as f64).round() as u64)
                }),
                scratch_slots,
                scratch_reference_ns: scratch_reference_ns(task, network, chunks),
                note: (scratch_slots == Some(0)).then_some("scratch 小于一个块"),
            }
        })
        .collect();
    ProblemCard {
        ranks: &task.ranks,
        message_bytes: task.message_bytes,
        max_scratch_bytes_per_rank: task.max_scratch_bytes_per_rank,
        bandwidth_bound_ns: bandwidth_bound_ns(task, network),
        latency_ns: uniform.map(|(_, latency)| latency),
        bandwidth_gib_s: uniform.map(|(bandwidth, _)| bandwidth),
        links_per_rank,
        chunks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(ranks: usize, size_mib: u64, scratch_mib: u64) -> TaskSpec {
        TaskSpec {
            operation: "all_reduce".into(),
            dtype: "float32".into(),
            ranks: (0..ranks).collect(),
            elements: size_mib << 18,
            offset_elements: 0,
            message_bytes: size_mib << 20,
            allowed_chunks_per_rank: None,
            max_scratch_bytes_per_rank: Some(scratch_mib << 20),
        }
    }

    #[test]
    fn collective_bandwidth_bounds() {
        let a2 = serde_yaml_ng::from_str(include_str!(
            "../../../work/hardware/topologies/a2-hccs8.yml"
        ))
        .unwrap();
        assert_eq!(bandwidth_bound_ns(&task(8, 16, 1), &a2), Some(206_767));
        assert_eq!(bandwidth_bound_ns(&task(8, 4, 8), &a2), Some(51_692));
        let ring = serde_yaml_ng::from_str(include_str!(
            "../../../work/project/demo/topologies/ring4.yml"
        ))
        .unwrap();
        assert_eq!(bandwidth_bound_ns(&task(4, 1, 0), &ring), Some(732_422));
    }

    #[test]
    fn constrained_and_unconstrained_scratch() {
        let a2 = serde_yaml_ng::from_str(include_str!(
            "../../../work/hardware/topologies/a2-hccs8.yml"
        ))
        .unwrap();
        let mut constrained = task(8, 16, 1);
        constrained.allowed_chunks_per_rank = Some(vec![8, 32, 256]);
        let card = problem_card(&constrained, &a2);
        let fine = &card.chunks[2];
        assert_eq!(fine.chunk_bytes, 65_536);
        assert_eq!(fine.put_idle_ns, Some(21_622));
        assert_eq!(fine.alpha_percent, Some(85));
        assert_eq!(fine.scratch_slots, Some(16));
        assert_eq!(fine.scratch_reference_ns, Some(324_330));
        let coarse = &card.chunks[1];
        assert_eq!(coarse.chunk_bytes, 524_288);
        assert_eq!(coarse.scratch_slots, Some(2));
        // (ceil(14 MiB / (2 * 512 KiB)) + 1) * floor(18_392 + 524_288 * 0.049297).
        assert_eq!(coarse.scratch_reference_ns, Some(663_555));
        assert_eq!(card.chunks[0].note, Some("scratch 小于一个块"));
        assert_eq!(scratch_reference_ns(&task(8, 4, 8), &a2, 64), None);
    }
}
