//! Compare stage placement and check whether an edit installs a handoff.
use super::{race::Reachability, source_at, DiagnosedRun};
use crate::simulation::{analysis::threadblock_prefix, Activity};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Write,
};

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Handoff {
    Local,
    Remote,
    Any,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Intent {
    move_stage: String,
    from_same_threadblock_as: String,
    handoff: Handoff,
}

struct Operation<'a> {
    activity: Activity<'a>,
    block: Option<&'a str>,
    position: (usize, &'a str),
    stage: Option<&'a str>,
    line: Option<u32>,
}

impl<'a> Operation<'a> {
    fn rank(&self) -> &'a str {
        self.activity.id.split('/').next().unwrap_or_default()
    }

    fn is_data(&self) -> bool {
        self.activity.bytes.is_some()
            || self.block.is_some()
                && self.activity.kind == "compute"
                && !self.activity.id.ends_with("#issue")
    }

    fn location(&self) -> Value {
        json!({"id": self.activity.id, "line": self.line, "stage": self.stage})
    }
}

struct Stages<'a> {
    ops: Vec<Operation<'a>>,
    by_id: HashMap<&'a str, usize>,
}

impl<'a> Stages<'a> {
    fn of(run: &'a DiagnosedRun) -> Self {
        let ops: Vec<_> = run
            .report
            .activities()
            .into_iter()
            .map(|activity| {
                let block = threadblock_prefix(activity.id);
                let position = block.map_or((0, ""), |prefix| {
                    let index = &activity.id[prefix.len()..];
                    let (index, part) = index.split_once('#').unwrap_or((index, ""));
                    (
                        index
                            .parse()
                            .expect("a thread block operation has a numeric index"),
                        part,
                    )
                });
                let hint = source_at(&run.source_map, activity.id);
                Operation {
                    activity,
                    block: block.map(|prefix| prefix.trim_end_matches('/')),
                    position,
                    stage: hint.and_then(|(_, stage)| stage.as_deref()),
                    line: hint.and_then(|(line, _)| *line),
                }
            })
            .collect();
        let by_id = ops
            .iter()
            .enumerate()
            .map(|(i, op)| (op.activity.id, i))
            .collect();
        Self { ops, by_id }
    }

    fn parents<'b>(&'b self, op: &'b Operation<'_>) -> impl Iterator<Item = usize> + 'b {
        op.activity
            .after
            .iter()
            .map(|parent| self.by_id[parent.as_str()])
    }

    fn layout(&self) -> BTreeMap<&str, Phase<'_>> {
        let labeled = self.ops.iter().any(|op| op.stage.is_some());
        let mut phases = BTreeMap::<_, Phase>::new();
        for op in &self.ops {
            let stage = if labeled {
                op.stage
                    .map(|stage| stage.split('[').next().unwrap_or(stage))
            } else {
                op.block
            };
            let phase = phases.entry(stage.unwrap_or("(none)")).or_default();
            phase.instructions += 1;
            phase.blocks.extend(op.block);
            for parent in self.parents(op).map(|i| &self.ops[i]) {
                if op.rank() != parent.rank() {
                    phase.cross_rank_dependencies += 1;
                } else if op.block != parent.block {
                    phase.cross_threadblock_dependencies += 1;
                }
            }
        }
        phases
    }

    fn dependencies(&self) -> BTreeMap<String, Vec<String>> {
        // Artifact indices include skipped nops. Number only the operations that execute.
        let mut by_block: Vec<_> = self
            .ops
            .iter()
            .enumerate()
            .filter(|(_, op)| op.block.is_some())
            .collect();
        by_block.sort_unstable_by_key(|(_, op)| (op.block, op.position));
        let mut names = vec![String::new(); self.ops.len()];
        let mut previous = None;
        let mut ordinal = 0;
        for (index, op) in by_block {
            if op.block != previous {
                ordinal = 0;
                previous = op.block;
            }
            names[index] = format!("{}/{ordinal}", op.block.expect("thread block operation"));
            ordinal += 1;
        }
        for (index, op) in self
            .ops
            .iter()
            .enumerate()
            .filter(|(_, op)| op.block.is_none())
        {
            let id = op.activity.id;
            names[index] = id
                .split_once('~')
                .and_then(|(signal, wait)| {
                    Some(format!(
                        "{}~{}",
                        names[*self.by_id.get(signal)?],
                        names[*self.by_id.get(wait)?]
                    ))
                })
                .unwrap_or_else(|| id.to_owned());
        }
        self.ops
            .iter()
            .enumerate()
            .map(|(index, op)| {
                let mut parents: Vec<_> = self
                    .parents(op)
                    .map(|parent| names[parent].clone())
                    .collect();
                parents.sort_unstable();
                (names[index].clone(), parents)
            })
            .collect()
    }
}

#[derive(Default, PartialEq, Eq)]
struct Phase<'a> {
    instructions: usize,
    blocks: BTreeSet<&'a str>,
    cross_threadblock_dependencies: usize,
    cross_rank_dependencies: usize,
}

impl Phase<'_> {
    fn row(&self) -> Value {
        let mut ranks = BTreeMap::<_, Vec<_>>::new();
        for block in self.blocks.iter().take(8) {
            if let Some((rank, tb)) = block.split_once('/') {
                ranks.entry(rank).or_default().push(tb);
            }
        }
        let locations: Vec<_> = ranks
            .into_iter()
            .map(|(rank, blocks)| format!("{rank}:{}", blocks.join(",")))
            .collect();
        json!({"instructions": self.instructions, "threadblock_count": self.blocks.len(), "threadblocks": locations,
               "cross_threadblock_dependencies": self.cross_threadblock_dependencies,
               "cross_rank_dependencies": self.cross_rank_dependencies})
    }
}

pub(crate) fn compare(
    left: &DiagnosedRun,
    right: &DiagnosedRun,
    left_id: &str,
    right_id: &str,
) -> Value {
    let (left, right) = (Stages::of(left), Stages::of(right));
    let (left_layout, right_layout) = (left.layout(), right.layout());
    let same_layout = left_layout == right_layout;
    let same_dependencies = left.dependencies() == right.dependencies();
    let mut text = if same_layout {
        "两次执行计划的阶段分布完全相同\n".to_owned()
    } else {
        "两次执行计划的阶段分布有变化\n".to_owned()
    };
    let _ = writeln!(
        text,
        "有效依赖{} · 指纹 {left_id} → {right_id}",
        if same_dependencies {
            "相同"
        } else {
            "有变化"
        }
    );
    let phases: BTreeSet<_> = left_layout
        .keys()
        .chain(right_layout.keys())
        .copied()
        .collect();
    let rows: Vec<_> = phases
        .into_iter()
        .map(|stage| {
            let before = left_layout.get(stage).map(Phase::row);
            let after = right_layout.get(stage).map(Phase::row);
            json!({"stage": stage, "left": before, "right": after})
        })
        .collect();
    for row in rows.iter().take(8) {
        let _ = writeln!(
            text,
            "{stage} · {before} → {after}",
            stage = row["stage"].as_str().unwrap_or_default(),
            before = row["left"],
            after = row["right"]
        );
    }
    json!({"phase_distribution_same": same_layout, "dependencies_same": same_dependencies,
           "fingerprints_same": left_id == right_id, "left_plan_fingerprint": left_id,
           "right_plan_fingerprint": right_id, "phases": rows, "text": text.trim_end()})
}

fn matches(pattern: &str, stage: Option<&str>) -> bool {
    stage.is_some_and(|stage| match pattern.strip_suffix('*') {
        Some(prefix) => stage.starts_with(prefix),
        None => stage == pattern,
    })
}

struct Placement<'a> {
    moved: BTreeMap<&'a str, Vec<usize>>,
    producers: BTreeMap<&'a str, Vec<usize>>,
}

impl<'a> Placement<'a> {
    fn of(plan: &'a Stages<'_>, intent: &Intent) -> Self {
        let mut placement = Self {
            moved: BTreeMap::new(),
            producers: BTreeMap::new(),
        };
        for (i, op) in plan.ops.iter().enumerate().filter(|(_, op)| op.is_data()) {
            let Some(block) = op.block else { continue };
            if matches(&intent.move_stage, op.stage) {
                placement.moved.entry(block).or_default().push(i);
            }
            if matches(&intent.from_same_threadblock_as, op.stage) {
                placement.producers.entry(block).or_default().push(i);
            }
        }
        placement
    }

    fn shared(&self) -> (usize, usize) {
        self.moved
            .iter()
            .filter(|(block, _)| self.producers.contains_key(*block))
            .fold((0, 0), |(blocks, ops), (_, moved)| {
                (blocks + 1, ops + moved.len())
            })
    }
}

fn relay(plan: &Stages<'_>, op: &Operation<'_>, mode: Handoff) -> bool {
    match mode {
        Handoff::Local if op.activity.kind == "sync" => {
            op.activity.id.contains("/barrier")
                || plan.parents(op).any(|i| {
                    let parent = &plan.ops[i];
                    parent.activity.kind == "sync"
                        && parent.rank() == op.rank()
                        && parent.block != op.block
                })
        }
        Handoff::Remote if op.activity.kind == "wait" => plan.parents(op).any(|i| {
            let parent = &plan.ops[i];
            let signal = parent
                .activity
                .id
                .split_once('~')
                .and_then(|(signal, _)| plan.by_id.get(signal))
                .map_or(parent, |&index| &plan.ops[index]);
            signal.activity.kind == "sync" && signal.rank() != op.rank()
        }),
        _ => false,
    }
}

pub(crate) fn check(
    parent: &DiagnosedRun,
    candidate: &DiagnosedRun,
    intent: &Intent,
) -> Result<Value, String> {
    for pattern in [&intent.move_stage, &intent.from_same_threadblock_as] {
        if pattern.is_empty() || pattern.strip_suffix('*').unwrap_or(pattern).contains('*') {
            return Err("阶段模式只能在末尾使用一个 * 通配符。".into());
        }
    }
    let (old, new) = (Stages::of(parent), Stages::of(candidate));
    let (before, after) = (Placement::of(&old, intent), Placement::of(&new, intent));
    let (old_shared, old_ops) = before.shared();
    let (new_shared, new_ops) = after.shared();
    let mut result = json!({"shared_parent": old_shared, "shared_child": new_shared,
                            "shared_parent_instructions": old_ops, "shared_child_instructions": new_ops});
    let (status, hint) = if old_shared == 0 {
        (
            "intent_not_applicable",
            "父候选的匹配阶段未共享线程块。可用 stage() 标出阶段。",
        )
    } else {
        let consumers: Vec<_> = after
            .moved
            .iter()
            .filter(|(block, _)| !after.producers.contains_key(*block))
            .map(|(_, ops)| {
                *ops.iter()
                    .min_by_key(|&&i| new.ops[i].position)
                    .expect("a phase has an operation")
            })
            .collect();
        // A stage can be split on early groups while the final group still shares its original block.
        if consumers.is_empty() || (new_shared >= old_shared && new_ops >= old_ops) {
            if let Some((block, moved)) = after
                .moved
                .iter()
                .find(|(block, _)| after.producers.contains_key(*block))
            {
                result["example"] = json!({"threadblock": block, "moved": new.ops[moved[0]].location(),
                                           "producer": new.ops[after.producers[block][0]].location()});
            }
            (
                "intent_not_realized",
                "分发阶段仍在原归约线程块，或缺少移到独立线程块的数据指令。",
            )
        } else {
            let reaches = Reachability::new(&candidate.schedule);
            let relays: Vec<_> = new
                .ops
                .iter()
                .enumerate()
                .filter(|(_, op)| relay(&new, op, intent.handoff))
                .collect();
            let missing = consumers.into_iter().find(|&consumer| {
                let op = &new.ops[consumer];
                let reachable_from_producer = |target| {
                    after.producers.values().flatten().copied().any(|from| {
                        (intent.handoff != Handoff::Local || new.ops[from].rank() == op.rank())
                            && reaches.reaches(from, target)
                    })
                };
                let ordered = intent.handoff == Handoff::Any && reachable_from_producer(consumer)
                    || relays.iter().any(|&(i, handoff)| {
                        (intent.handoff != Handoff::Local || handoff.rank() == op.rank())
                            && reaches.reaches(i, consumer)
                            && reachable_from_producer(i)
                    });
                !ordered
            });
            match missing {
                Some(i) => {
                    result["example"] = json!({"threadblock": new.ops[i].block, "first_use": new.ops[i].location()});
                    (
                        "handoff_missing",
                        "独立线程块第一次访问前缺少指定的生产者交接。",
                    )
                }
                None => (
                    "intent_realized",
                    "阶段已移到独立线程块，第一次访问前已有指定的交接依赖。",
                ),
            }
        }
    };
    result["status"] = json!(status);
    let witness = result["example"]
        .as_object()
        .map_or_else(String::new, |example| {
            format!(" 位置 {}", Value::Object(example.clone()))
        });
    result["text"] = json!(format!("{status} · {hint}{witness}"));
    Ok(result)
}
