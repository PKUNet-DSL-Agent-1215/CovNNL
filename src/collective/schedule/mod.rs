//! Built-in schedule generators for the staged collective IR.

mod builder;

use super::contract::Reducer;
use super::ir::{overlaps, Allocation, Contract, Format, Phase, Program, Reference, Region};
use builder::Builder;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Strategy {
    Direct,
    Tree,
    Reuse,
    Ring,
    TwoShot,
}

impl Strategy {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Tree => "tree",
            Self::Reuse => "reuse",
            Self::Ring => "ring",
            Self::TwoShot => "two_shot",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) enum FormatVersion {
    #[serde(rename = "collective-schedule/v1")]
    V1,
}

/// A serializable selection of Rust schedule-building code.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Template {
    pub format: FormatVersion,
    pub strategy: Strategy,
    #[serde(default)]
    pub wave: usize,
}

impl Template {
    pub fn new(strategy: Strategy, wave: usize) -> Self {
        Self {
            format: FormatVersion::V1,
            strategy,
            wave,
        }
    }

    pub(in crate::collective) fn lower(
        &self,
        contract: &Contract,
        requested_chunks: usize,
    ) -> Result<Program, String> {
        let mut builder = Builder::default();
        for phase in &contract.phases {
            let chunks = match phase.chunks.as_deref() {
                Some(values) if contract.phases.len() > 1 => {
                    values[(requested_chunks - 1) % values.len()]
                }
                _ => requested_chunks,
            };
            builder.stage(phase, chunks);
            match self.strategy {
                Strategy::Tree if phase.reference.iter().all(|step| step.after.is_empty()) => {
                    tree(&mut builder, phase, chunks)
                }
                Strategy::Ring | Strategy::TwoShot => match shared_reduction(phase) {
                    Some(reduction) => {
                        allreduce(&mut builder, phase, chunks, reduction, self.strategy)
                    }
                    None => self.direct(&mut builder, phase, chunks)?,
                },
                _ => self.direct(&mut builder, phase, chunks)?,
            }
        }
        Ok(Program {
            format: Format::V2,
            stages: builder.stages,
            contract: None,
            source_map: Some(builder.locations),
        })
    }

    fn direct(&self, build: &mut Builder, phase: &Phase, chunks: usize) -> Result<(), String> {
        let kept = protected_inputs(build, &phase.reference);
        let mut finished = HashMap::<&str, Vec<String>>::new();
        let mut pending: Vec<_> = phase.reference.iter().collect();
        let mut wave = Vec::new();
        while !pending.is_empty() {
            let index = pending
                .iter()
                .position(|step| {
                    step.after
                        .iter()
                        .all(|dep| finished.contains_key(dep.as_str()))
                })
                .ok_or("invalid dependencies in the bound reference")?;
            let step = pending.remove(index);
            if self.wave != 0 && wave.len() >= self.wave {
                build.set_wave(std::mem::take(&mut wave));
            }
            let mut seen = HashSet::new();
            let parents: Vec<_> = step
                .after
                .iter()
                .flat_map(|dep| finished[dep.as_str()].iter())
                .filter(|id| seen.insert(*id))
                .cloned()
                .collect();
            let mut done = Vec::new();
            if identical(step) {
                done.extend(parents);
            } else {
                for (start, count) in slices(step.destination.elements, chunks) {
                    let target = part(step.destination, start, count);
                    let inputs = step
                        .sources
                        .iter()
                        .map(|&src| {
                            let src = if step.after.is_empty() {
                                kept_source(&kept, src)
                            } else {
                                src
                            };
                            part(src, start, count)
                        })
                        .collect::<Vec<_>>();
                    match step.reduce {
                        None => done.extend(build.deliver(inputs[0], target, &parents)),
                        Some(op) if self.strategy == Strategy::Reuse => {
                            done.extend(reuse(build, op, inputs, target, &parents))
                        }
                        Some(op) => done.push(build.reduce_to(op, &inputs, target, &parents)),
                    }
                }
            }
            wave.extend(done.iter().cloned());
            finished.insert(&step.id, done);
        }
        Ok(())
    }
}

fn slot(region: Region) -> usize {
    match region.allocation {
        Allocation::Temporary { slot } | Allocation::Buffer { slot } => slot,
    }
}

fn part(region: Region, start: u64, count: u64) -> Region {
    debug_assert!(count > 0 && start <= region.elements - count);
    Region {
        offset_elements: region.offset_elements + start,
        elements: count,
        ..region
    }
}

fn slices(elements: u64, chunks: usize) -> impl Iterator<Item = (u64, u64)> {
    let n = (chunks as u64).min(elements);
    (0..n).map(move |i| {
        let offset = |i| (i as u128 * elements as u128 / n as u128) as u64;
        let start = offset(i);
        (start, offset(i + 1) - start)
    })
}

fn identical(step: &Reference) -> bool {
    step.reduce.is_none() && step.sources[0] == step.destination
}

type Key = (usize, usize, u64, u64);

fn key(r: Region) -> Key {
    (r.rank, slot(r), r.offset_elements, r.elements)
}

fn kept_source(kept: &HashMap<Key, Region>, src: Region) -> Region {
    kept.get(&key(src)).copied().unwrap_or(src)
}

fn protected_inputs(build: &mut Builder, steps: &[Reference]) -> HashMap<Key, Region> {
    let written: Vec<_> = steps
        .iter()
        .filter(|step| !identical(step))
        .map(|step| step.destination)
        .collect();
    let mut saved = HashMap::new();
    for src in steps
        .iter()
        .filter(|step| step.after.is_empty())
        .flat_map(|step| &step.sources)
        .copied()
    {
        if written.iter().any(|&dst| overlaps(src, dst)) {
            saved.entry(key(src)).or_insert_with(|| {
                let temp = build.temporary(src.rank, src);
                build.move_to(src, temp, &[]);
                temp
            });
        }
    }
    saved
}

fn reuse(
    build: &mut Builder,
    op: Reducer,
    mut sources: Vec<Region>,
    target: Region,
    after: &[String],
) -> Vec<String> {
    if sources
        .iter()
        .any(|&src| src != target && overlaps(src, target))
    {
        return vec![build.reduce_to(op, &sources, target, after)];
    }
    let first = sources
        .iter()
        .position(|&source| source == target)
        .unwrap_or(0);
    let mut ready = build.deliver(sources.remove(first), target, after);
    for mut source in sources {
        if source.rank != target.rank {
            let inbox = build.workspace(target.rank, source);
            ready.push(build.move_to(source, inbox, after));
            source = inbox;
        }
        ready = vec![build.reduce(op, &[target, source], target, &ready)];
    }
    ready
}

fn pairwise(build: &mut Builder, op: Reducer, mut sources: Vec<Region>, target: Region) {
    while sources.len() > 2 {
        let mut next = Vec::new();
        for pair in sources.chunks(2) {
            let first = pair[0];
            if pair.len() == 1 {
                next.push(first);
            } else {
                let temp = build.temporary(first.rank, first);
                build.reduce_to(op, pair, temp, &[]);
                next.push(temp);
            }
        }
        sources = next;
    }
    build.reduce_to(op, &sources, target, &[]);
}

fn tree(build: &mut Builder, phase: &Phase, chunks: usize) {
    let mut groups = Vec::<Vec<&Reference>>::new();
    let mut ids = BTreeMap::<(Option<Reducer>, Vec<Key>), usize>::new();
    for step in &phase.reference {
        let id = *ids
            .entry((step.reduce, step.sources.iter().copied().map(key).collect()))
            .or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
        groups[id].push(step);
    }
    let shared =
        groups.len() == 1 && phase.reference.len() > 1 && phase.reference[0].reduce.is_some();
    let kept = if shared {
        HashMap::new()
    } else {
        protected_inputs(build, &phase.reference)
    };
    let offsets: BTreeMap<_, _> = phase
        .ranks
        .iter()
        .enumerate()
        .map(|(i, &rank)| (rank, i))
        .collect();
    for mut group in groups {
        let first = group[0];
        let root = offsets[&first.sources[0].rank];
        group.sort_by_key(|step| {
            (offsets[&step.destination.rank] + phase.ranks.len() - root) % phase.ranks.len()
        });
        for (start, count) in slices(first.destination.elements, chunks) {
            let sources = first
                .sources
                .iter()
                .map(|&src| part(kept_source(&kept, src), start, count))
                .collect::<Vec<_>>();
            let (original, rest) = if let Some(op) = first.reduce {
                let target = part(group[0].destination, start, count);
                pairwise(build, op, sources, target);
                (target, &group[1..])
            } else {
                (sources[0], group.as_slice())
            };
            let mut providers = vec![original];
            for (i, step) in rest.iter().enumerate() {
                let dst = part(step.destination, start, count);
                build.deliver(providers[i / 2], dst, &[]);
                providers.push(dst);
            }
        }
    }
}

struct Reduction<'a> {
    op: Reducer,
    inputs: &'a [Region],
    sources: BTreeMap<usize, Region>,
    outputs: BTreeMap<usize, Region>,
}

fn shared_reduction(phase: &Phase) -> Option<Reduction<'_>> {
    let first = phase.reference.first()?;
    let op = first.reduce?;
    let sources: BTreeMap<_, _> = first.sources.iter().map(|&src| (src.rank, src)).collect();
    let outputs: BTreeMap<_, _> = phase
        .reference
        .iter()
        .map(|step| (step.destination.rank, step.destination))
        .collect();
    let ranks: BTreeSet<_> = phase.ranks.iter().copied().collect();
    if sources.keys().copied().collect::<BTreeSet<_>>() != ranks
        || outputs.keys().copied().collect::<BTreeSet<_>>() != ranks
        || sources.len() != first.sources.len()
        || outputs.len() != phase.reference.len()
        || phase.reference.iter().any(|step| {
            !step.after.is_empty() || step.reduce != Some(op) || step.sources != first.sources
        })
        || phase
            .ranks
            .iter()
            .any(|r| sources[r] != outputs[r] && overlaps(sources[r], outputs[r]))
    {
        return None;
    }
    Some(Reduction {
        op,
        inputs: &first.sources,
        sources,
        outputs,
    })
}

fn allreduce(
    build: &mut Builder,
    phase: &Phase,
    chunks: usize,
    reduction: Reduction,
    strategy: Strategy,
) {
    let Reduction {
        op,
        inputs,
        sources,
        outputs,
    } = reduction;
    let ranks = &phase.ranks;
    for (i, (start, count)) in slices(outputs[&ranks[0]].elements, chunks).enumerate() {
        let owner = i % ranks.len();
        if strategy == Strategy::TwoShot {
            let owner = ranks[owner];
            let pieces = inputs
                .iter()
                .map(|&src| part(src, start, count))
                .collect::<Vec<_>>();
            let target = part(outputs[&owner], start, count);
            let ready = [build.reduce_to(op, &pieces, target, &[])];
            for &r in ranks.iter().filter(|&&r| r != owner) {
                build.deliver(target, part(outputs[&r], start, count), &ready);
            }
        } else {
            let order: Vec<_> = ranks[owner + 1..]
                .iter()
                .chain(&ranks[..=owner])
                .copied()
                .collect();
            let mut value = part(sources[&order[0]], start, count);
            for &r in &order[1..] {
                let src = part(sources[&r], start, count);
                let inbox = build.workspace(r, src);
                build.move_to(value, inbox, &[]);
                let target = if r == ranks[owner] {
                    part(outputs[&r], start, count)
                } else {
                    inbox
                };
                build.reduce(op, &[inbox, src], target, &[]);
                value = target;
            }
            for &r in &order[..order.len() - 1] {
                let target = part(outputs[&r], start, count);
                build.move_to(value, target, &[]);
                value = target;
            }
        }
    }
}
