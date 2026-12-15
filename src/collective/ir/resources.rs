//! Per-rank resource declarations and their verification scope.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::collective) struct Counts {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(in crate::collective) compute: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(in crate::collective) concurrency: BTreeMap<String, u64>,
}

impl Counts {
    pub fn is_empty(&self) -> bool {
        self.compute.is_empty() && self.concurrency.is_empty()
    }

    pub fn entries(&self) -> impl Iterator<Item = (&'static str, &str, u64)> {
        [
            ("compute", &self.compute),
            ("concurrency", &self.concurrency),
        ]
        .into_iter()
        .flat_map(|(group, values)| {
            values
                .iter()
                .map(move |(kind, &count)| (group, kind.as_str(), count))
        })
    }

    pub fn get(&self, group: &str, kind: &str) -> Option<u64> {
        match group {
            "compute" => self.compute.get(kind),
            "concurrency" => self.concurrency.get(kind),
            _ => None,
        }
        .copied()
    }
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::collective) struct Declaration {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(in crate::collective) compute: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(in crate::collective) concurrency: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(in crate::collective) scratch_bytes: Option<u64>,
}

impl Declaration {
    pub fn is_empty(&self) -> bool {
        self.compute.is_empty() && self.concurrency.is_empty() && self.scratch_bytes.is_none()
    }

    pub fn check(
        &self,
        capacity: &Counts,
        limits: &Counts,
        scratch: u64,
    ) -> Result<StageUsage, String> {
        let declared = Counts {
            compute: self.compute.clone(),
            concurrency: self.concurrency.clone(),
        };
        for (group, kind, limit) in limits.entries() {
            let top = capacity.get(group, kind).ok_or_else(|| {
                format!("constraints.{group}.{kind}: capability is not declared in the profile")
            })?;
            if limit > top {
                return Err(format!(
                    "constraints.{group}.{kind}: {limit} exceeds profile capacity {top}"
                ));
            }
            if declared.get(group, kind).is_none() {
                return Err(format!(
                    "resources.{group}.{kind}: candidate must declare usage for this constraint"
                ));
            }
        }
        for (group, kind, count) in declared.entries() {
            let top = capacity.get(group, kind).ok_or_else(|| {
                format!("resources.{group}.{kind}: capability is not declared in the profile")
            })?;
            let allowed = limits.get(group, kind).unwrap_or(top);
            if count > allowed {
                return Err(format!(
                    "resources.{group}.{kind}: declared {count} exceeds limit {allowed}"
                ));
            }
        }
        if let Some(claim) = self.scratch_bytes {
            if claim != scratch {
                return Err(format!("resources.scratch_bytes: declared {claim}, reconstructed {scratch} bytes per rank"));
            }
        }
        Ok(StageUsage {
            declared,
            scratch_bytes_per_rank: scratch,
        })
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct StageUsage {
    #[serde(skip_serializing_if = "Counts::is_empty")]
    pub(super) declared: Counts,
    pub scratch_bytes_per_rank: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResourceVerification {
    pub status: &'static str,
    pub stages: BTreeMap<String, StageUsage>,
}

impl ResourceVerification {
    pub(super) fn new(stages: BTreeMap<String, StageUsage>) -> Self {
        let status = if stages.values().any(|p| !p.declared.is_empty()) {
            "declared_only"
        } else {
            "modeled_constraints"
        };
        Self { status, stages }
    }
}

type Budget<'a> = (usize, Option<&'a str>, &'a str, &'a str);
type Claims = (u64, Vec<(usize, u64)>);

#[derive(Default)]
pub(super) struct Reservations<'a>(BTreeMap<Budget<'a>, Claims>);

impl<'a> Reservations<'a> {
    pub fn add(&mut self, budget: Budget<'a>, limit: u64, stage: usize, count: u64) {
        if count != 0 {
            self.0
                .entry(budget)
                .or_insert_with(|| (limit, Vec::new()))
                .1
                .push((stage, count));
        }
    }

    pub fn check(self, before: impl Fn(usize, usize, bool) -> bool) -> Result<(), String> {
        let mut ordered = HashMap::new();
        for ((rank, op, group, kind), (limit, claims)) in &self.0 {
            let scratch = *kind == "scratch_bytes";
            let peak = maximum_overlap(
                claims,
                |a, b| {
                    *ordered
                        .entry((a, b, scratch))
                        .or_insert_with(|| before(a, b, scratch))
                },
                *limit,
            );
            if peak > u128::from(*limit) {
                let bound = op.map_or_else(|| "profile".to_owned(), |id| format!("op.{id}"));
                return Err(format!(
                    "rank {rank}: concurrent {group}.{kind} {peak} exceeds {bound} limit {limit}"
                ));
            }
        }
        Ok(())
    }
}

// Weighted Dilworth: ordered reservations can reuse capacity. A capacitated
// bipartite matching finds how much of the summed demand can share a chain.
fn maximum_overlap(
    claims: &[(usize, u64)],
    mut before: impl FnMut(usize, usize) -> bool,
    limit: u64,
) -> u128 {
    let mut peak: u128 = claims.iter().map(|&(_, count)| u128::from(count)).sum();
    if peak <= u128::from(limit) || claims.len() <= 1 {
        return peak;
    }
    let n = claims.len();
    let (source, sink) = (2 * n, 2 * n + 1);
    let mut capacity = vec![vec![0u128; sink + 1]; sink + 1];
    let mut neighbors = vec![Vec::new(); sink + 1];
    let mut edge = |from: usize, to: usize, weight| {
        capacity[from][to] = weight;
        neighbors[from].push(to);
        neighbors[to].push(from);
    };
    for (i, &(a, count)) in claims.iter().enumerate() {
        edge(source, i, u128::from(count));
        edge(n + i, sink, u128::from(count));
        for (j, &(b, _)) in claims.iter().enumerate() {
            if a != b && before(a, b) {
                edge(i, n + j, peak);
            }
        }
    }
    while peak > u128::from(limit) {
        let mut parent = vec![None; sink + 1];
        parent[source] = Some(source);
        let mut queue = VecDeque::from([source]);
        while let Some(from) = queue.pop_front() {
            for &to in &neighbors[from] {
                if parent[to].is_none() && capacity[from][to] != 0 {
                    parent[to] = Some(from);
                    queue.push_back(to);
                }
            }
            if parent[sink].is_some() {
                break;
            }
        }
        if parent[sink].is_none() {
            break;
        }
        let mut chain = Vec::new();
        let mut to = sink;
        while to != source {
            let from = parent[to].unwrap();
            chain.push((from, to));
            to = from;
        }
        let shared = chain
            .iter()
            .map(|&(from, to)| capacity[from][to])
            .min()
            .unwrap();
        for (from, to) in chain {
            capacity[from][to] -= shared;
            capacity[to][from] += shared;
        }
        peak -= shared;
    }
    peak
}
