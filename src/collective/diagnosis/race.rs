//! Report buffer conflicts that are unordered in the execution plan.
use super::{dependency::DataAccesses, SourceMap};
use crate::simulation::{analysis::NoContention, Activity, PreparedPlan};
use serde::Serialize;
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
};

const BITSET_LIMIT: usize = 50_000;
const REPORT_LIMIT: usize = 5;

pub(super) struct Reachability<'a> {
    plan: &'a PreparedPlan,
    index: &'a [usize],
    bits: Option<Vec<u64>>,
    stride: usize,
}

impl<'a> Reachability<'a> {
    pub(super) fn new(schedule: &'a NoContention) -> Self {
        let plan = &schedule.prepared;
        let index = &schedule.topological_index;
        let count = plan.tasks.len();
        let stride = count.div_ceil(64);
        let bits = (count <= BITSET_LIMIT).then(|| {
            let mut bits = vec![0; count * stride];
            for (position, &task) in plan.order.iter().enumerate().rev() {
                let (through_task, after_task) = bits.split_at_mut((position + 1) * stride);
                let row = &mut through_task[position * stride..];
                for &next in &plan.tasks[task].successors {
                    let successor = index[next];
                    row[successor / 64] |= 1 << (successor % 64);
                    let start = (successor - position - 1) * stride;
                    for (word, descendant) in row.iter_mut().zip(&after_task[start..start + stride])
                    {
                        *word |= descendant;
                    }
                }
            }
            bits
        });
        Self {
            plan,
            index,
            bits,
            stride,
        }
    }

    pub(super) fn reaches(&self, from: usize, to: usize) -> bool {
        let target = self.index[to];
        if self.index[from] >= target {
            return false;
        }
        if let Some(bits) = &self.bits {
            return bits[self.index[from] * self.stride + target / 64] & (1 << (target % 64)) != 0;
        }
        let mut pending = vec![from];
        let mut seen = HashSet::from([from]);
        while let Some(task) = pending.pop() {
            for &next in &self.plan.tasks[task].successors {
                if next == to {
                    return true;
                }
                if self.index[next] < target && seen.insert(next) {
                    pending.push(next);
                }
            }
        }
        false
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
enum ConflictKind {
    WriteRead,
    WriteWrite,
    ReadWrite,
}

#[derive(Serialize)]
struct BlockLocation {
    rank: usize,
    buffer: &'static str,
    chunk: u64,
}

#[derive(Serialize)]
struct OperationLocation {
    id: String,
    kind: &'static str,
    line: Option<u32>,
    stage: Option<String>,
    start_ns: u64,
    finish_ns: u64,
}

#[derive(Serialize)]
struct Conflict {
    block: BlockLocation,
    first: OperationLocation,
    second: OperationLocation,
    #[serde(rename = "type")]
    kind: ConflictKind,
    occurrences: usize,
    advice: String,
}

#[derive(Serialize)]
pub struct RaceReport {
    pub total: usize,
    pub reachability: &'static str,
    races: Vec<Conflict>,
}

impl RaceReport {
    pub(in crate::collective) fn interval_verified() -> Self {
        Self {
            total: 0,
            reachability: "interval_dependencies",
            races: Vec::new(),
        }
    }

    pub(crate) fn text(&self) -> String {
        self.races.first().map_or_else(
            || "执行计划中的冲突访问均有依赖顺序。".into(),
            |first| {
                let line = |location: &OperationLocation| {
                    location
                        .line
                        .map_or_else(String::new, |line| format!("（第 {line} 行）"))
                };
                format!(
                    "检测到数据竞争（{} 处）。rank {} 的 {} 块 {} 由 {}{} 和 {}{} 访问。{}",
                    self.total,
                    first.block.rank,
                    first.block.buffer,
                    first.block.chunk,
                    first.first.id,
                    line(&first.first),
                    first.second.id,
                    line(&first.second),
                    first.advice,
                )
            },
        )
    }
}

#[derive(Default)]
struct AccessHistory {
    last_writer: Option<usize>,
    readers: Vec<usize>,
}

#[derive(PartialEq, Eq, Hash)]
enum Source<'a> {
    Line(u32),
    Id(&'a str),
}

#[derive(Clone, Copy)]
struct Example {
    first: usize,
    second: usize,
    block: (usize, bool, u64),
    kind: ConflictKind,
    occurrences: usize,
}

impl Example {
    fn priority(
        &self,
        activities: &[Activity<'_>],
    ) -> (
        bool,
        u64,
        usize,
        u64,
        Reverse<u64>,
        usize,
        usize,
        ConflictKind,
    ) {
        let (rank, scratch, chunk) = self.block;
        // Prefer a conflict on a result chunk and show its final write if the source pair repeats.
        (
            scratch,
            chunk,
            rank,
            activities[self.first].start_ns,
            Reverse(activities[self.second].finish_ns),
            self.first,
            self.second,
            self.kind,
        )
    }
}

fn threadblock(id: &str) -> Option<(usize, usize)> {
    let (rank, rest) = id.strip_prefix('r')?.split_once("/tb")?;
    let (block, _) = rest.split_once('/')?;
    Some((rank.parse().ok()?, block.parse().ok()?))
}

fn advice(
    first: &Activity<'_>,
    second: &Activity<'_>,
    a: Option<(usize, usize)>,
    b: Option<(usize, usize)>,
) -> String {
    match (a, b) {
        (Some(a), Some(b)) if a == b => "PortChannel 的发送可能仍在读取源缓冲区。覆盖前对同一通道执行 flush。".into(),
        (Some((rank, from)), Some((other, to))) if rank == other => format!(
            "同一卡的 tb{from} 和 tb{to} 之间缺少先后依赖。用 local_handoff 在按数据顺序应先完成的指令后 notify，在另一条指令前 wait。"
        ),
        _ => {
            let from = a.map_or(first.src, |(rank, _)| rank);
            let to = b.map_or(second.src, |(rank, _)| rank);
            format!(
                "rank {from} 和 rank {to} 的两条指令在计划中没有先后关系。按数据顺序添加一对跨卡 signal/wait，可用 remote_ready。"
            )
        }
    }
}

fn asynchronous_put(op: &Activity<'_>) -> bool {
    op.bytes.is_some() && matches!(op.after, [issue] if issue.strip_suffix("#issue") == Some(op.id))
}

pub(super) fn races(
    accesses: &DataAccesses<'_>,
    schedule: &NoContention,
    source_map: &SourceMap,
) -> Result<RaceReport, String> {
    let reachability = Reachability::new(schedule);
    let mut report = RaceReport {
        total: 0,
        reachability: if reachability.bits.is_some() {
            "bitset"
        } else {
            "dfs"
        },
        races: Vec::new(),
    };
    let mut blocks: HashMap<_, AccessHistory> = HashMap::new();
    let mut examples = HashMap::<_, Example>::new();
    let source = |task: usize| {
        let id = accesses.activities[task].id;
        super::source_at(source_map, id)
            .and_then(|(line, _)| *line)
            .map_or(Source::Id(id), Source::Line)
    };
    let location = |task: usize| {
        let activity = &accesses.activities[task];
        let (line, stage) = super::source_at(source_map, activity.id)
            .cloned()
            .unwrap_or_default();
        OperationLocation {
            id: activity.id.to_owned(),
            kind: accesses.by_task[task]
                .expect("conflicts refer to data accesses")
                .kind,
            line,
            stage,
            start_ns: activity.start_ns,
            finish_ns: activity.finish_ns,
        }
    };
    for &task in &accesses.order {
        let access = accesses.by_task[task].expect("the access order contains data operations");
        let mut record = |prior, block, kind| -> Result<bool, String> {
            if prior == task || reachability.reaches(prior, task) {
                return Ok(false);
            }
            let first = &accesses.activities[prior];
            let second = &accesses.activities[task];
            let (a, b) = (threadblock(first.id), threadblock(second.id));
            let same_block = a.is_some() && a == b;
            if same_block && !asynchronous_put(first) && !asynchronous_put(second) {
                return Err(format!(
                    "race inside one thread block: {} and {}",
                    first.id, second.id
                ));
            }
            report.total += 1;
            // A port issue precedes the next instruction, even when its transfer starts in the same tick.
            let (first, second, kind) =
                if same_block && kind == ConflictKind::WriteRead && asynchronous_put(second) {
                    (task, prior, ConflictKind::ReadWrite)
                } else {
                    (prior, task, kind)
                };
            let key = (source(first), source(second), kind);
            let current = Example {
                first,
                second,
                block,
                kind,
                occurrences: 0,
            };
            let example = examples.entry(key).or_insert(current);
            if current.priority(&accesses.activities) < example.priority(&accesses.activities) {
                *example = Example {
                    occurrences: example.occurrences,
                    ..current
                };
            }
            example.occurrences += 1;
            Ok(true)
        };
        for chunk in access
            .reads
            .iter()
            .copied()
            .filter(|region| region.temp.is_none())
            .flat_map(|region| region.chunks())
        {
            let (rank, scratch, _, index) = chunk;
            let chunk = (rank, scratch, index);
            let history = blocks.entry(chunk).or_default();
            if let Some(writer) = history.last_writer {
                record(writer, chunk, ConflictKind::WriteRead)?;
            }
            if history.readers.last() != Some(&task) {
                history.readers.push(task);
            }
        }
        if access.writes.temp.is_some() {
            continue;
        }
        for (rank, scratch, _, index) in access.writes.chunks() {
            let chunk = (rank, scratch, index);
            let history = blocks.entry(chunk).or_default();
            if let Some(writer) = history.last_writer {
                record(writer, chunk, ConflictKind::WriteWrite)?;
            }
            // A reader can conflict with later writes too until the plan orders it before a write.
            let mut unordered = 0;
            for i in 0..history.readers.len() {
                let reader = history.readers[i];
                if record(reader, chunk, ConflictKind::ReadWrite)? {
                    history.readers[unordered] = reader;
                    unordered += 1;
                }
            }
            history.readers.truncate(unordered);
            history.last_writer = Some(task);
        }
    }
    let mut examples: Vec<_> = examples.into_values().collect();
    examples.sort_unstable_by_key(|example| example.priority(&accesses.activities));
    for example in examples.into_iter().take(REPORT_LIMIT) {
        let (rank, scratch, chunk) = example.block;
        let first = &accesses.activities[example.first];
        let second = &accesses.activities[example.second];
        report.races.push(Conflict {
            first: location(example.first),
            second: location(example.second),
            block: BlockLocation {
                rank,
                buffer: if scratch { "scratch" } else { "input" },
                chunk,
            },
            kind: example.kind,
            occurrences: example.occurrences,
            advice: advice(first, second, threadblock(first.id), threadblock(second.id)),
        });
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        collective::diagnosis::dependency::{ordered_accesses, Operations, Region},
        simulation::{
            analysis::no_contention_schedule, simulate, LocalEvent, LocalKind, Model, Plan,
            Transfer,
        },
    };

    fn region(rank: usize, scratch: bool) -> Region {
        Region {
            rank,
            scratch,
            temp: None,
            start: 0,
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

    fn inspect(
        transfers: Vec<Transfer>,
        regions: Vec<(Region, Region)>,
        ordered: bool,
    ) -> RaceReport {
        let predecessors = if ordered {
            vec!["write".into()]
        } else {
            Vec::new()
        };
        let plan = Plan {
            transfers,
            events: vec![LocalEvent {
                id: "wait".into(),
                kind: LocalKind::Wait,
                rank: 1,
                duration_ns: 50,
                after: predecessors,
            }],
        };
        let ops = Operations {
            transfers: regions,
            events: vec![None],
        };
        let network = serde_yaml_ng::from_str(include_str!(
            "../../../work/project/demo/topologies/ring4.yml"
        ))
        .unwrap();
        let result = simulate(&network, &plan, Model::CongestionAware).unwrap();
        let schedule = no_contention_schedule(&network, &plan).unwrap();
        races(
            &ordered_accesses(&ops, &result, &schedule),
            &schedule,
            &SourceMap::new(),
        )
        .unwrap()
    }

    fn write_read(read_after: &str, wait_for_writer: bool) -> RaceReport {
        inspect(
            vec![
                transfer("write", 0, 1, &[]),
                transfer("read", 1, 2, &[read_after]),
            ],
            vec![
                (region(0, false), region(1, true)),
                (region(1, true), region(2, true)),
            ],
            wait_for_writer,
        )
    }

    #[test]
    fn write_read_without_a_dependency_is_a_race() {
        let result = write_read("wait", false);
        assert_eq!(result.total, 1);
        assert!(matches!(result.races[0].kind, ConflictKind::WriteRead));
    }

    #[test]
    fn direct_dependency_orders_a_write_and_read() {
        assert_eq!(write_read("write", false).total, 0);
    }

    #[test]
    fn wait_orders_a_write_and_read_transitively() {
        assert_eq!(write_read("wait", true).total, 0);
    }

    #[test]
    fn read_write_without_a_dependency_is_a_race() {
        let result = inspect(
            vec![
                transfer("read", 1, 0, &[]),
                transfer("write", 2, 1, &["wait"]),
            ],
            vec![
                (region(1, false), region(0, true)),
                (region(2, false), region(1, false)),
            ],
            false,
        );
        assert_eq!(result.total, 1);
        assert!(matches!(result.races[0].kind, ConflictKind::ReadWrite));
    }
}
