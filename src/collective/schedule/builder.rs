//! Build typed IR events and preserve dependencies for overlapping accesses.

use super::{overlaps, slot, Reducer};
use crate::collective::{
    ir::{
        resources::Declaration, Action, Allocation, Dependency, Edge, Event, Phase, Read, Region,
        Schedule, Scratch, Transfer,
    },
    SourceMap,
};
use std::collections::{BTreeMap, HashMap, HashSet};

struct Access {
    region: Region,
    stage: String,
    completion: String,
    write: bool,
}

#[derive(Default)]
pub(super) struct Builder {
    pub stages: BTreeMap<String, Schedule>,
    pub locations: SourceMap,
    active: String,
    scratch_count: usize,
    dtype_slots: Vec<usize>,
    workspaces: HashMap<(usize, usize), Region>,
    complete_stages: HashMap<String, HashSet<String>>,
    accesses: HashMap<(usize, Allocation), Vec<Access>>,
    wave: Vec<String>,
}

impl Builder {
    pub fn stage(&mut self, phase: &Phase, chunks: usize) {
        let mut parents = HashSet::new();
        for id in &phase.after {
            parents.insert(id.clone());
            parents.extend(self.complete_stages[id].iter().cloned());
        }
        self.complete_stages.insert(phase.id.clone(), parents);
        self.active.clone_from(&phase.id);
        self.workspaces.clear();
        self.wave.clear();
        let limits = &phase.resource_limits;
        self.stages.insert(
            phase.id.clone(),
            Schedule {
                op: phase.id.clone(),
                after: phase.after.clone(),
                chunks: Some(chunks),
                protocol: phase.transport.as_ref().map(|t| t.protocol.clone()),
                channel: phase.transport.as_ref().map(|t| t.channel.clone()),
                resources: Declaration {
                    compute: limits.compute.clone(),
                    concurrency: limits.concurrency.clone(),
                    scratch_bytes: None,
                },
                scratch: Vec::new(),
                transfers: Vec::new(),
                events: Vec::new(),
            },
        );
    }

    pub fn set_wave(&mut self, wave: Vec<String>) {
        self.wave = wave;
    }

    fn dtype(&self, region: Region) -> usize {
        match region.allocation {
            Allocation::Buffer { slot } => slot,
            Allocation::Temporary { slot } => self.dtype_slots[slot],
        }
    }

    pub fn temporary(&mut self, rank: usize, like: Region) -> Region {
        let slot = self.scratch_count;
        self.scratch_count += 1;
        let same_type = self.dtype(like);
        self.dtype_slots.push(same_type);
        self.stages
            .get_mut(&self.active)
            .unwrap()
            .scratch
            .push(Scratch {
                rank,
                slot,
                like: same_type,
                elements: like.elements,
            });
        Region {
            rank,
            allocation: Allocation::Temporary { slot },
            offset_elements: 0,
            elements: like.elements,
        }
    }

    pub fn workspace(&mut self, rank: usize, like: Region) -> Region {
        let id = (rank, self.dtype(like));
        let base = if let Some(&region) = self.workspaces.get(&id) {
            let stage = self.stages.get_mut(&self.active).unwrap();
            let scratch = stage
                .scratch
                .iter_mut()
                .find(|item| item.slot == slot(region))
                .unwrap();
            scratch.elements = scratch.elements.max(like.elements);
            region
        } else {
            let region = self.temporary(rank, like);
            self.workspaces.insert(id, region);
            region
        };
        Region {
            elements: like.elements,
            ..base
        }
    }

    fn dependencies(
        &mut self,
        name: &str,
        sources: &[Region],
        target: Region,
        after: &[String],
        line: u32,
    ) -> Vec<Dependency> {
        let mut seen = HashSet::new();
        let mut edges = Vec::new();
        let mut depend = |event: &str, kind| {
            if seen.insert(event.to_owned()) {
                edges.push(Dependency {
                    event: event.to_owned(),
                    kind,
                });
            }
        };
        for id in self.wave.iter().chain(after) {
            depend(id, Edge::Control);
        }
        let touched = || {
            sources
                .iter()
                .copied()
                .map(|r| (r, false))
                .chain([(target, true)])
        };
        for (region, write) in touched() {
            let before = &self.complete_stages[&self.active];
            if let Some(rows) = self.accesses.get(&(region.rank, region.allocation)) {
                for old in rows {
                    if (write || old.write)
                        && !before.contains(&old.stage)
                        && overlaps(region, old.region)
                    {
                        let kind = match (write, old.write) {
                            (true, true) => Edge::Waw,
                            (true, false) => Edge::War,
                            _ => Edge::Raw,
                        };
                        depend(&old.completion, kind);
                    }
                }
            }
        }
        for (region, write) in touched() {
            self.accesses
                .entry((region.rank, region.allocation))
                .or_default()
                .push(Access {
                    region,
                    write,
                    stage: self.active.clone(),
                    completion: name.to_owned(),
                });
        }
        self.locations
            .insert(name.to_owned(), (Some(line), Some(self.active.clone())));
        edges
    }

    #[track_caller]
    pub fn move_to(&mut self, src: Region, dst: Region, after: &[String]) -> String {
        let line = std::panic::Location::caller().line();
        if src.rank == dst.rank {
            return self.local(&[src], dst, None, after, line);
        }
        let name = format!(
            "{}/t{}",
            self.active,
            self.stages[&self.active].transfers.len()
        );
        let edges = self.dependencies(&name, &[src], dst, after, line);
        self.stages
            .get_mut(&self.active)
            .unwrap()
            .transfers
            .push(Transfer {
                issue: format!("{name}#issue"),
                complete: name.clone(),
                source: read(src),
                destination: dst,
                after: edges,
                protocol: None,
                channel: None,
            });
        name
    }

    #[track_caller]
    pub fn deliver(&mut self, src: Region, dst: Region, after: &[String]) -> Vec<String> {
        if src == dst {
            after.to_vec()
        } else {
            vec![self.move_to(src, dst, after)]
        }
    }

    #[track_caller]
    pub fn reduce(
        &mut self,
        op: Reducer,
        sources: &[Region],
        dst: Region,
        after: &[String],
    ) -> String {
        self.local(
            sources,
            dst,
            Some(op),
            after,
            std::panic::Location::caller().line(),
        )
    }

    #[track_caller]
    pub fn reduce_to(
        &mut self,
        op: Reducer,
        sources: &[Region],
        dst: Region,
        after: &[String],
    ) -> String {
        let mut local = Vec::with_capacity(sources.len());
        let mut ready = after.to_vec();
        for &src in sources {
            if src.rank == dst.rank {
                local.push(src);
            } else {
                let temp = self.temporary(dst.rank, src);
                ready.push(self.move_to(src, temp, after));
                local.push(temp);
            }
        }
        self.reduce(op, &local, dst, &ready)
    }

    fn local(
        &mut self,
        sources: &[Region],
        dst: Region,
        op: Option<Reducer>,
        after: &[String],
        line: u32,
    ) -> String {
        let id = format!(
            "{}/e{}",
            self.active,
            self.stages[&self.active].events.len()
        );
        let edges = self.dependencies(&id, sources, dst, after, line);
        let action = match op {
            Some(op) => Action::Reduce {
                op,
                sources: sources.iter().copied().map(read).collect(),
                destination: dst,
            },
            None => Action::Copy {
                source: read(sources[0]),
                destination: dst,
            },
        };
        self.stages
            .get_mut(&self.active)
            .unwrap()
            .events
            .push(Event {
                id: id.clone(),
                rank: dst.rank,
                after: edges,
                action,
            });
        id
    }
}

fn read(region: Region) -> Read {
    Read {
        region,
        versions: Vec::new(),
    }
}
