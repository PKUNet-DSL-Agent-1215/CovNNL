//! Reconstruct data dependencies from sampled buffer accesses and report excess ordering.
use crate::simulation::{analysis::NoContention, Activity, RunResult};
use serde::Serialize;
use std::{cmp::Reverse, collections::HashMap, iter, slice};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Region {
    pub rank: usize,
    pub scratch: bool,
    pub temp: Option<usize>,
    pub start: u64,
    pub size: u64,
}

type Chunk = (usize, bool, Option<usize>, u64);

impl Region {
    pub(super) fn chunks(self) -> impl Iterator<Item = Chunk> {
        (self.start..self.start + self.size)
            .map(move |chunk| (self.rank, self.scratch, self.temp, chunk))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Local {
    pub sources: Vec<Region>,
    pub destination: Region,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Operations {
    pub transfers: Vec<(Region, Region)>,
    pub events: Vec<Option<Local>>,
}

#[derive(Serialize)]
pub struct ExcessWait {
    pub id: String,
    pub kind: &'static str,
    pub extra_ns: u64,
    pub previous_id: String,
    pub previous_kind: &'static str,
    pub destination_buffer: &'static str,
    pub previous_destination_buffer: &'static str,
    pub shared_buffer: bool,
}

#[derive(Serialize)]
pub struct DataStep {
    pub id: String,
    pub idle_ns: u64,
}

#[derive(Serialize)]
pub struct EarlyAccess {
    pub id: String,
    pub early_ns: u64,
}

#[derive(Serialize)]
pub struct Dataflow {
    pub dataflow_ns: u64,
    pub no_contention_ns: u64,
    pub excess_waits: Vec<ExcessWait>,
    pub warnings: Vec<String>,
    pub critical_path: Vec<DataStep>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub early_accesses: Vec<EarlyAccess>,
}

#[derive(Clone, Copy)]
pub(super) struct Access<'a> {
    pub reads: &'a [Region],
    pub writes: Region,
    pub kind: &'static str,
}

impl<'a> Access<'a> {
    fn regions(self) -> impl Iterator<Item = Region> + 'a {
        self.reads.iter().copied().chain(iter::once(self.writes))
    }

    fn shares_buffer(self, other: Self) -> bool {
        self.regions().any(|a| {
            other.regions().any(|b| {
                a.rank == b.rank
                    && a.scratch == b.scratch
                    && a.temp == b.temp
                    && a.start < b.start + b.size
                    && b.start < a.start + a.size
            })
        })
    }

    fn destination_buffer(self) -> &'static str {
        if self.writes.temp.is_some() {
            "temporary"
        } else if self.writes.scratch {
            "scratch"
        } else {
            "input"
        }
    }
}

#[derive(Default)]
struct Block {
    last_writer: Option<usize>,
    readers: Vec<usize>,
}

fn path(predecessors: &[Option<usize>], last: usize) -> Vec<usize> {
    let mut path: Vec<_> = iter::successors(Some(last), |&i| predecessors[i]).collect();
    path.reverse();
    path
}

pub(super) struct DataAccesses<'a> {
    pub activities: Vec<Activity<'a>>,
    pub by_task: Vec<Option<Access<'a>>>,
    pub order: Vec<usize>,
}

pub(super) fn ordered_accesses<'a>(
    ops: &'a Operations,
    result: &'a RunResult,
    schedule: &NoContention,
) -> DataAccesses<'a> {
    let activities = result.activities();
    let accesses: Vec<_> = ops
        .transfers
        .iter()
        .zip(&result.transfers)
        .map(|((src, dst), trace)| {
            let rank = trace
                .transfer
                .id
                .split_once('/')
                .and_then(|(rank, _)| rank.strip_prefix('r'))
                .and_then(|rank| rank.parse::<usize>().ok());
            let kind = match rank {
                Some(rank) if rank == src.rank => "put",
                Some(rank) if rank == dst.rank => "get",
                _ => "transfer",
            };
            Some(Access {
                reads: slice::from_ref(src),
                writes: *dst,
                kind,
            })
        })
        .chain(
            ops.events
                .iter()
                .zip(&result.events)
                .map(|(access, event)| {
                    access.as_ref().map(|local| Access {
                        reads: &local.sources,
                        writes: local.destination,
                        kind: if local.sources.len() > 1 || event.event.id.ends_with("#reduce") {
                            "reduce"
                        } else {
                            "copy"
                        },
                    })
                }),
        )
        .collect();
    let mut order: Vec<_> = (0..activities.len())
        .filter(|&i| accesses[i].is_some())
        .collect();
    // A zero-duration local reduction and its dependent send can start in the same tick.
    order.sort_unstable_by_key(|&i| (activities[i].start_ns, schedule.topological_index[i]));
    DataAccesses {
        activities,
        by_task: accesses,
        order,
    }
}

pub(super) fn dataflow(accesses: &DataAccesses<'_>, schedule: &NoContention) -> Dataflow {
    let DataAccesses {
        activities,
        by_task,
        order,
    } = accesses;
    let mut blocks: HashMap<_, Block> = HashMap::new();
    let mut earliest = vec![0; activities.len()];
    let mut finish = vec![0; activities.len()];
    let mut predecessor = vec![None; activities.len()];
    for &i in order {
        let access = by_task[i].expect("the access order contains data operations");
        let mut depend_on = |parent: usize| {
            if parent != i
                && (finish[parent], Reverse(parent))
                    > (earliest[i], Reverse(predecessor[i].unwrap_or(usize::MAX)))
            {
                earliest[i] = finish[parent];
                predecessor[i] = Some(parent);
            }
        };
        for chunk in access.reads.iter().copied().flat_map(Region::chunks) {
            let state = blocks.entry(chunk).or_default();
            if let Some(writer) = state.last_writer {
                depend_on(writer);
            }
            state.readers.push(i);
        }
        for chunk in access.writes.chunks() {
            let state = blocks.entry(chunk).or_default();
            if let Some(writer) = state.last_writer {
                depend_on(writer);
            }
            for reader in state.readers.drain(..) {
                depend_on(reader);
            }
            state.last_writer = Some(i);
        }
        finish[i] = earliest[i]
            + if activities[i].bytes.is_some() {
                schedule.duration[i]
            } else {
                0
            };
    }

    let last = order
        .iter()
        .copied()
        .max_by_key(|&i| (finish[i], Reverse(i)));
    let dataflow_ns = last.map_or(0, |i| finish[i]);
    let critical_path = last
        .map(|last| {
            path(&predecessor, last)
                .into_iter()
                .map(|i| DataStep {
                    id: activities[i].id.to_owned(),
                    idle_ns: finish[i] - earliest[i],
                })
                .collect()
        })
        .unwrap_or_default();
    let delay = |i: usize| i128::from(schedule.start[i]) - i128::from(earliest[i]);
    let mut excess_waits = Vec::new();
    let mut previous: Option<(usize, Access<'_>)> = None;
    for i in path(&schedule.predecessor, schedule.last) {
        let Some(access) = by_task[i] else {
            continue;
        };
        if let Some((prior, prior_access)) = previous {
            let delta = delay(i) - delay(prior);
            if delta > 0 {
                excess_waits.push(ExcessWait {
                    id: activities[i].id.to_owned(),
                    kind: access.kind,
                    extra_ns: delta as u64,
                    previous_id: activities[prior].id.to_owned(),
                    previous_kind: prior_access.kind,
                    destination_buffer: access.destination_buffer(),
                    previous_destination_buffer: prior_access.destination_buffer(),
                    shared_buffer: access.shares_buffer(prior_access),
                });
            }
        }
        previous = Some((i, access));
    }
    excess_waits.sort_by_key(|wait| Reverse(wait.extra_ns));
    excess_waits.truncate(5);

    let mut warnings = Vec::new();
    let mut early_accesses = Vec::new();
    if dataflow_ns > schedule.makespan_ns {
        warnings.push("dataflow is longer than the scheduled plan: possible data race".into());
        early_accesses.extend(
            order
                .iter()
                .copied()
                .filter(|&i| delay(i) < 0)
                .take(5)
                .map(|i| EarlyAccess {
                    id: activities[i].id.to_owned(),
                    early_ns: (-delay(i)) as u64,
                }),
        );
    }
    Dataflow {
        dataflow_ns,
        no_contention_ns: schedule.makespan_ns,
        excess_waits,
        warnings,
        critical_path,
        early_accesses,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::{
        analysis::no_contention_schedule, simulate, LocalEvent, LocalKind, Model, Plan, Transfer,
    };

    fn region(rank: usize, scratch: bool, start: u64) -> Region {
        Region {
            rank,
            scratch,
            temp: None,
            start,
            size: 1,
        }
    }

    fn transfer(id: &str, src: usize, dst: usize, after: &[&str]) -> Transfer {
        Transfer {
            id: id.into(),
            src,
            dst,
            bytes: 1024,
            after: after.iter().map(|id| (*id).into()).collect(),
        }
    }

    fn analyze(plan: Plan, ops: Operations) -> Dataflow {
        let network = serde_yaml_ng::from_str(include_str!(
            "../../../work/project/demo/topologies/ring4.yml"
        ))
        .unwrap();
        let result = simulate(&network, &plan, Model::CongestionAware).unwrap();
        let schedule = no_contention_schedule(&network, &plan).unwrap();
        dataflow(&ordered_accesses(&ops, &result, &schedule), &schedule)
    }

    #[test]
    fn independent_transfers_can_overlap() {
        let plan = Plan {
            transfers: vec![transfer("a", 0, 1, &[]), transfer("b", 0, 1, &["a"])],
            events: vec![],
        };
        let ops = Operations {
            transfers: vec![
                (region(0, false, 0), region(1, true, 0)),
                (region(0, false, 1), region(1, true, 1)),
            ],
            events: vec![],
        };
        let result = analyze(plan, ops);
        assert_eq!((result.no_contention_ns, result.dataflow_ns), (2106, 1053));
        let [wait] = result.excess_waits.as_slice() else {
            panic!("expected one excess wait")
        };
        assert_eq!(
            (wait.id.as_str(), wait.extra_ns, wait.shared_buffer),
            ("b", 1053, false)
        );
    }

    #[test]
    fn reads_depend_on_the_transfer_writing_the_block() {
        let plan = Plan {
            transfers: vec![transfer("a", 0, 1, &[]), transfer("b", 1, 2, &["a"])],
            events: vec![],
        };
        let ops = Operations {
            transfers: vec![
                (region(0, false, 0), region(1, true, 0)),
                (region(1, true, 0), region(2, true, 1)),
            ],
            events: vec![],
        };
        let result = analyze(plan, ops);
        assert_eq!((result.no_contention_ns, result.dataflow_ns), (2106, 2106));
        assert!(result.excess_waits.is_empty());
    }

    #[test]
    fn local_reduction_precedes_a_send_starting_at_the_same_tick() {
        let plan = Plan {
            transfers: vec![transfer("a", 0, 1, &[]), transfer("c", 1, 2, &["e"])],
            events: vec![LocalEvent {
                id: "e".into(),
                kind: LocalKind::Compute,
                rank: 1,
                duration_ns: 0,
                after: vec!["a".into()],
            }],
        };
        let ops = Operations {
            transfers: vec![
                (region(0, false, 0), region(1, true, 0)),
                (region(1, false, 0), region(2, true, 1)),
            ],
            events: vec![Some(Local {
                sources: vec![region(1, false, 0), region(1, true, 0)],
                destination: region(1, false, 0),
            })],
        };
        let result = analyze(plan, ops);
        assert_eq!((result.no_contention_ns, result.dataflow_ns), (2106, 2106));
        assert_eq!(
            result
                .critical_path
                .iter()
                .map(|op| op.id.as_str())
                .collect::<Vec<_>>(),
            ["a", "e", "c"]
        );
    }
}
