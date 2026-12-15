//! Typed collective IR, bound task contracts and the global dependency graph.

mod memory;
pub(super) mod resources;
mod stages;
mod values;

pub use self::resources::ResourceVerification;
use self::resources::{Counts, Declaration};
pub(super) use self::stages::lower;
use super::contract::{element_bytes, Limits, Reducer};
use crate::simulation::topology::EndpointSources;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Allocation {
    Temporary { slot: usize },
    Buffer { slot: usize },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Region {
    pub rank: usize,
    pub allocation: Allocation,
    pub offset_elements: u64,
    pub elements: u64,
}

// A write defines a version named by its completion event. Null denotes initial data.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VersionSpan {
    pub elements: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    pub producer: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Read {
    pub region: Region,
    #[serde(default, deserialize_with = "version_spans")]
    pub versions: Vec<VersionSpan>,
}

fn version_spans<'de, D: serde::Deserializer<'de>>(
    reader: D,
) -> Result<Vec<VersionSpan>, D::Error> {
    use serde::de::Error;
    let spans = Vec::<VersionSpan>::deserialize(reader)?;
    let mut merged: Vec<VersionSpan> = Vec::new();
    for span in spans {
        if span.elements == 0 {
            return Err(D::Error::custom("IR version span must be nonempty"));
        }
        if let Some(prior) = merged
            .last_mut()
            .filter(|prev| prev.producer == span.producer)
        {
            prior.elements = prior
                .elements
                .checked_add(span.elements)
                .ok_or_else(|| D::Error::custom("IR version span overflow"))?;
        } else {
            merged.push(span);
        }
    }
    Ok(merged)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Edge {
    Raw,
    War,
    Waw,
    Control,
    Issue,
    Completion,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Dependency {
    pub event: String,
    pub kind: Edge,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Transfer {
    pub issue: String,
    pub complete: String,
    pub source: Read,
    pub destination: Region,
    pub after: Vec<Dependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Action {
    Issue,
    Sync,
    Wait,
    Compute,
    Copy {
        source: Read,
        destination: Region,
    },
    Sum {
        sources: Vec<Read>,
        destination: Region,
    },
    Reduce {
        op: Reducer,
        sources: Vec<Read>,
        destination: Region,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Event {
    pub id: String,
    pub rank: usize,
    pub after: Vec<Dependency>,
    pub action: Action,
}

type Address = (usize, Allocation);

fn address(r: Region) -> Address {
    (r.rank, r.allocation)
}

pub(super) fn overlaps(a: Region, b: Region) -> bool {
    address(a) == address(b)
        && a.offset_elements < b.offset_elements + b.elements
        && b.offset_elements < a.offset_elements + a.elements
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Contract {
    pub buffers: Vec<Buffer>,
    pub phases: Vec<Phase>,
    pub(super) hbm_bytes_per_s: Option<f64>,
    pub(super) scratch_per_rank: Option<u64>,
    #[serde(default, skip_serializing_if = "Counts::is_empty")]
    pub(super) resource_capacity: Counts,
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Buffer {
    pub(super) name: String,
    pub(super) dtype: String,
    pub(super) element_bytes: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Phase {
    pub(super) id: String,
    pub(super) ranks: Vec<usize>,
    pub(super) after: Vec<String>,
    pub limits: Limits,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) transport: Option<Transport>,
    #[serde(default, skip_serializing_if = "Counts::is_empty")]
    pub(super) resource_limits: Counts,
    pub(super) scratch_bytes: Option<u64>,
    pub(super) chunks: Option<Vec<usize>>,
    pub(super) reference: Vec<Reference>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Transport {
    pub(super) protocol: String,
    pub(super) channel: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Reference {
    pub(super) id: String,
    pub(super) destination: Region,
    pub(super) sources: Vec<Region>,
    pub(super) reduce: Option<Reducer>,
    pub(super) after: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Schedule {
    pub(super) op: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) after: Vec<String>,
    pub(super) chunks: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) channel: Option<String>,
    #[serde(default, skip_serializing_if = "Declaration::is_empty")]
    pub(super) resources: Declaration,
    #[serde(default)]
    pub(super) scratch: Vec<Scratch>,
    pub(super) transfers: Vec<Transfer>,
    pub(super) events: Vec<Event>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Scratch {
    pub(super) rank: usize,
    pub(super) slot: usize,
    // Select a buffer with the same dtype. The allocation is independently sized.
    pub(super) like: usize,
    pub(super) elements: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Program {
    pub(super) format: Format,
    pub(super) stages: BTreeMap<String, Schedule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) contract: Option<ReplayContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) source_map: Option<super::SourceMap>,
}

/// The task binding and projection inputs captured by the compiler.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct ReplayContract {
    #[serde(flatten)]
    pub(super) inputs: super::CandidateInputs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) endpoint_sources: Option<EndpointSources>,
}

impl Program {
    pub(super) fn schedules(&self) -> &BTreeMap<String, Schedule> {
        &self.stages
    }
}

impl Contract {
    pub(super) fn semantics(&self) -> impl Serialize + '_ {
        let phases: Vec<_> = self
            .phases
            .iter()
            .map(|p| (&p.id, &p.ranks, &p.after, &p.reference))
            .collect();
        (&self.buffers, phases)
    }

    /// Check the shape normally guaranteed by the bound task reader before replay.
    pub(super) fn check_replay(&self, rank_count: usize) -> Result<(), String> {
        if !(1..=3).contains(&self.phases.len())
            || self.buffers.is_empty()
            || self
                .hbm_bytes_per_s
                .is_some_and(|rate| !rate.is_finite() || rate <= 0.0)
        {
            return Err("invalid IR task contract".into());
        }
        for buffer in &self.buffers {
            let width = element_bytes(&buffer.dtype)
                .ok_or_else(|| format!("unknown IR buffer dtype {:?}", buffer.dtype))?;
            if buffer.name.is_empty() || buffer.element_bytes != width {
                return Err(format!(
                    "invalid dtype width for IR buffer {:?}",
                    buffer.name
                ));
            }
        }
        let mut seen = HashSet::new();
        for phase in &self.phases {
            let ranks: HashSet<_> = phase.ranks.iter().copied().collect();
            if phase.id.is_empty()
                || phase.id.contains('/')
                || phase.id.chars().any(char::is_control)
                || phase.ranks.is_empty()
                || phase.ranks.len() != ranks.len()
                || ranks.iter().any(|&r| r >= rank_count)
                || phase.after.iter().any(|id| !seen.contains(id.as_str()))
                || !seen.insert(phase.id.as_str())
                || phase.limits.op_id != phase.id
                || phase.limits.max_wire_bytes_ratio.is_some_and(|n| n < 1.0)
            {
                return Err(format!("invalid IR contract phase {:?}", phase.id));
            }
            for step in &phase.reference {
                if step.sources.is_empty() || step.reduce.is_none() && step.sources.len() != 1 {
                    return Err(format!(
                        "invalid IR reference sources in phase {:?}",
                        phase.id
                    ));
                }
                for region in step
                    .sources
                    .iter()
                    .chain(std::iter::once(&step.destination))
                {
                    let Allocation::Buffer { slot } = region.allocation else {
                        return Err("IR reference regions require task buffers".into());
                    };
                    if slot >= self.buffers.len()
                        || !ranks.contains(&region.rank)
                        || region.elements == 0
                        || region
                            .offset_elements
                            .checked_add(region.elements)
                            .is_none()
                    {
                        return Err(format!(
                            "invalid IR reference region in phase {:?}",
                            phase.id
                        ));
                    }
                }
                let Allocation::Buffer { slot } = step.destination.allocation else {
                    unreachable!("reference regions were checked above");
                };
                let target = &self.buffers[slot];
                if step.sources.iter().any(|source| {
                    let Allocation::Buffer { slot } = source.allocation else {
                        unreachable!("reference regions were checked above");
                    };
                    source.elements != step.destination.elements
                        || self.buffers[slot].dtype != target.dtype
                }) {
                    return Err(format!(
                        "invalid IR reference dtype or extent in phase {:?}",
                        phase.id
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) enum Format {
    #[serde(rename = "collective-ir/v2")]
    V2,
}

#[derive(Clone, Copy)]
pub(super) struct Certificate {
    pub samples: u64,
    pub elements: u64,
}

fn is_issue(event: &Event) -> bool {
    matches!(event.action, Action::Issue)
}

struct Graph<'a> {
    ids: HashMap<&'a str, usize>,
    parents: Vec<Vec<usize>>,
    order: Vec<usize>,
}

impl<'a> Graph<'a> {
    pub fn new(
        nodes: impl IntoIterator<Item = (&'a str, &'a [Dependency], Option<&'a str>)>,
    ) -> Result<Self, String> {
        let nodes: Vec<_> = nodes.into_iter().collect();
        let mut ids = HashMap::with_capacity(nodes.len());
        for (index, &(id, _, _)) in nodes.iter().enumerate() {
            if id.is_empty() || id.chars().any(char::is_control) || ids.insert(id, index).is_some()
            {
                return Err(format!("empty, non-printable or duplicate IR event {id:?}"));
            }
        }
        let mut parents = vec![Vec::new(); nodes.len()];
        let mut children = vec![Vec::new(); nodes.len()];
        for (index, &(id, after, intrinsic)) in nodes.iter().enumerate() {
            let mut seen = HashSet::new();
            for name in after
                .iter()
                .map(|edge| edge.event.as_str())
                .chain(intrinsic)
            {
                let &parent = ids
                    .get(name)
                    .ok_or_else(|| format!("{id}: unknown IR dependency {name:?}"))?;
                if !seen.insert(parent) {
                    return Err(format!("{id}: duplicate IR dependency {name:?}"));
                }
                parents[index].push(parent);
                children[parent].push(index);
            }
        }
        let mut indegree: Vec<_> = parents.iter().map(Vec::len).collect();
        let mut ready: Vec<_> = (0..nodes.len()).filter(|&i| indegree[i] == 0).collect();
        let mut order = Vec::with_capacity(nodes.len());
        while let Some(node) = ready.pop() {
            order.push(node);
            for &child in &children[node] {
                indegree[child] -= 1;
                if indegree[child] == 0 {
                    ready.push(child);
                }
            }
        }
        if order.len() != nodes.len() {
            return Err("cycle in IR events".into());
        }
        Ok(Self {
            ids,
            parents,
            order,
        })
    }

    pub fn id(&self, id: &str) -> usize {
        self.ids[id]
    }

    pub fn order(&self) -> &[usize] {
        &self.order
    }

    pub fn proves(&self, node: usize, required: &HashSet<usize>) -> bool {
        if required.iter().all(|id| self.parents[node].contains(id)) {
            return true;
        }
        let mut left = required.clone();
        let mut seen = HashSet::new();
        let mut stack = self.parents[node].clone();
        while let Some(parent) = stack.pop() {
            left.remove(&parent);
            if left.is_empty() {
                return true;
            }
            if seen.insert(parent) {
                stack.extend(&self.parents[parent]);
            }
        }
        false
    }
}

fn graph<'a>(transfers: &'a [Transfer], list: &'a [Event]) -> Result<Graph<'a>, String> {
    let events: HashMap<_, _> = list.iter().map(|e| (e.id.as_str(), e)).collect();
    let issues: HashSet<_> = transfers
        .iter()
        .map(|t| t.issue.as_str())
        .chain(list.iter().filter(|e| is_issue(e)).map(|e| e.id.as_str()))
        .collect();
    let mut submissions = HashSet::new();
    for transfer in transfers {
        if !submissions.insert(&transfer.issue) {
            return Err(format!(
                "IR issue {} belongs to multiple transfers",
                transfer.issue
            ));
        }
        if let Some(event) = events.get(transfer.issue.as_str()) {
            // A backend can model submission separately from actual movement.
            if !is_issue(event) || !transfer.after.is_empty() {
                return Err(format!("invalid explicit issue {}", transfer.issue));
            }
        }
    }
    for edge in list
        .iter()
        .flat_map(|e| &e.after)
        .chain(transfers.iter().flat_map(|t| &t.after))
    {
        let issue = issues.contains(edge.event.as_str());
        if (edge.kind == Edge::Issue && !issue)
            || (matches!(
                edge.kind,
                Edge::Raw | Edge::War | Edge::Waw | Edge::Completion
            ) && issue)
        {
            return Err(format!(
                "IR edge {:?} cannot depend on {}",
                edge.kind, edge.event
            ));
        }
    }
    Graph::new(
        transfers
            .iter()
            .flat_map(|t| {
                (!events.contains_key(t.issue.as_str()))
                    .then_some((t.issue.as_str(), t.after.as_slice(), None))
                    .into_iter()
                    .chain([(t.complete.as_str(), &[][..], Some(t.issue.as_str()))])
            })
            .chain(
                list.iter()
                    .map(|e| (e.id.as_str(), e.after.as_slice(), None)),
            ),
    )
}
