//! Lower stages to timed transfers and local events and verify the resulting graph.

use super::{
    address, graph,
    memory::{access, execute, operation_values, Layout, Temporary, Work},
    resources,
    values::{self, Memory},
    Action, Allocation, Certificate, Contract, Dependency, Edge, Event, Graph, Phase, Program,
    Region, ResourceVerification, Schedule, Transfer,
};
use crate::{
    collective::transport,
    simulation::{topology::OpCosts, LocalEvent, LocalKind, Plan, Transfer as Wire},
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

struct Stage {
    op: usize,
    start: String,
    done: String,
    scratch: HashMap<usize, u64>,
    users: BTreeSet<usize>,
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('#')
        && !name.contains('/')
        && !name.chars().any(char::is_control)
}

fn qualified(name: &str) -> Option<&str> {
    let (stage, event) = name.split_once('/')?;
    (valid_name(stage) && valid_name(event)).then_some(stage)
}

fn control(event: String) -> Dependency {
    Dependency {
        event,
        kind: Edge::Control,
    }
}

fn fence(id: &str, rank: usize, after: Vec<Dependency>, events: &mut Vec<Event>, plan: &mut Plan) {
    plan.events.push(LocalEvent {
        id: id.into(),
        rank,
        kind: LocalKind::Compute,
        duration_ns: 0,
        after: timing_edges(&after),
    });
    events.push(Event {
        id: id.into(),
        rank,
        after,
        action: Action::Compute,
    });
}

fn allocation_edges(
    regions: impl Iterator<Item = Region>,
    index: usize,
    stages: &mut [Stage],
    temporary: &HashMap<super::Address, Temporary>,
    after: &mut Vec<Dependency>,
) -> Result<(), String> {
    let mut owners = BTreeSet::new();
    for region in regions {
        if matches!(region.allocation, Allocation::Temporary { .. }) {
            let allocation = temporary
                .get(&address(region))
                .ok_or_else(|| format!("undeclared scratch allocation {region:?}"))?;
            owners.insert(allocation.stage);
        }
    }
    for owner in owners {
        if stages[owner].op != stages[index].op {
            return Err("scratch can be shared only by stages of its owning task operation".into());
        }
        if owner != index {
            stages[owner].users.insert(index);
            let start = &stages[owner].start;
            if !after.iter().any(|edge| &edge.event == start) {
                after.push(control(start.clone()));
            }
        }
    }
    Ok(())
}

fn instantiate(
    name: &str,
    schedule: &Schedule,
    index: usize,
    stages: &mut [Stage],
    temporary: &HashMap<super::Address, Temporary>,
) -> Result<(Vec<Transfer>, Vec<Event>), String> {
    let mut events = schedule.events.clone();
    let mut transfers = schedule.transfers.clone();
    let start = stages[index].start.clone();
    let check_edges = |after: &[Dependency]| {
        if let Some(edge) = after.iter().find(|edge| qualified(&edge.event).is_none()) {
            Err(format!(
                "invalid dependency {:?}. Use stage/event",
                edge.event
            ))
        } else {
            Ok(())
        }
    };
    for event in &mut events {
        if qualified(&event.id) != Some(name) {
            return Err(format!(
                "event {:?} must be qualified with stage {name}",
                event.id
            ));
        }
        check_edges(&event.after)?;
        if matches!(event.action, Action::Wait) && event.after.is_empty() {
            return Err(format!("{}: wait has no predecessor", event.id));
        }
        let regions: Vec<_> = access(event)
            .into_iter()
            .flat_map(|work| {
                work.sources
                    .iter()
                    .map(|read| read.region)
                    .chain([work.target])
            })
            .collect();
        allocation_edges(
            regions.into_iter(),
            index,
            stages,
            temporary,
            &mut event.after,
        )?;
        event.after.push(control(start.clone()));
    }
    let explicit: HashMap<_, _> = schedule
        .events
        .iter()
        .enumerate()
        .map(|(i, e)| (e.id.as_str(), i))
        .collect();
    for transfer in &mut transfers {
        if qualified(&transfer.issue) != Some(name) || qualified(&transfer.complete) != Some(name) {
            return Err(format!(
                "transfer {:?} must be qualified with stage {name}",
                transfer.complete
            ));
        }
        check_edges(&transfer.after)?;
        let after = if let Some(&i) = explicit.get(transfer.issue.as_str()) {
            if !transfer.after.is_empty() {
                return Err(format!("invalid explicit issue {}", transfer.issue));
            }
            &mut events[i].after
        } else {
            transfer.after.push(control(start.clone()));
            &mut transfer.after
        };
        allocation_edges(
            [transfer.source.region, transfer.destination].into_iter(),
            index,
            stages,
            temporary,
            after,
        )?;
    }
    Ok((transfers, events))
}

pub(in crate::collective) fn lower(
    contract: &Contract,
    program: &mut Program,
    selected_chunks: usize,
    costs: &OpCosts,
) -> Result<(Plan, Certificate, ResourceVerification), String> {
    let op_ids: HashMap<_, _> = contract
        .phases
        .iter()
        .enumerate()
        .map(|(i, phase)| (phase.id.as_str(), i))
        .collect();
    let mut stages = Vec::new();
    let mut temporary = HashMap::new();
    let mut op_ends = vec![Vec::new(); contract.phases.len()];
    let mut usage = BTreeMap::new();
    for (index, (name, schedule)) in program.stages.iter_mut().enumerate() {
        if !valid_name(name) || schedule.after.iter().any(|parent| !valid_name(parent)) {
            return Err(format!("invalid stage name or predecessor for {name:?}"));
        }
        let op = *op_ids
            .get(schedule.op.as_str())
            .ok_or_else(|| format!("stage {name}: unknown task operation {:?}", schedule.op))?;
        let phase = &contract.phases[op];
        if let Some(default) = &phase.transport {
            schedule
                .protocol
                .get_or_insert_with(|| default.protocol.clone());
            schedule
                .channel
                .get_or_insert_with(|| default.channel.clone());
        }
        let chunks = schedule.chunks.unwrap_or(selected_chunks);
        if chunks == 0
            || phase
                .chunks
                .as_ref()
                .is_some_and(|choices| !choices.contains(&chunks))
        {
            return Err(format!(
                "op.{}.constraints.chunks_per_rank: stage {name} selected {chunks}",
                phase.id
            ));
        }
        schedule.chunks = Some(chunks);
        let mut scratch = HashMap::<_, u64>::new();
        for entry in &schedule.scratch {
            let like = contract
                .buffers
                .get(entry.like)
                .ok_or_else(|| format!("stage {name}: unknown task buffer slot {}", entry.like))?;
            if !phase.ranks.contains(&entry.rank) || entry.elements == 0 {
                return Err(format!(
                    "stage {name}: invalid scratch allocation at rank {}",
                    entry.rank
                ));
            }
            let bytes = entry
                .elements
                .checked_mul(like.element_bytes)
                .ok_or("scratch size overflow")?;
            let total = scratch.entry(entry.rank).or_default();
            *total = total.checked_add(bytes).ok_or("scratch size overflow")?;
            let address = (entry.rank, Allocation::Temporary { slot: entry.slot });
            if temporary
                .insert(
                    address,
                    Temporary {
                        stage: index,
                        like: entry.like,
                        elements: entry.elements,
                    },
                )
                .is_some()
            {
                return Err(format!(
                    "stage {name}: duplicate scratch allocation {address:?}"
                ));
            }
        }
        let declared = schedule
            .resources
            .check(
                &contract.resource_capacity,
                &phase.resource_limits,
                scratch.values().copied().max().unwrap_or(0),
            )
            .map_err(|reason| format!("stage {name}: {reason}"))?;
        usage.insert(name.clone(), declared);
        let done = format!("{name}/#done");
        op_ends[op].push(control(done.clone()));
        stages.push(Stage {
            op,
            start: format!("{name}/#start"),
            done,
            scratch,
            users: BTreeSet::from([index]),
        });
    }
    for (phase, ends) in contract.phases.iter().zip(&op_ends) {
        if ends.is_empty() {
            return Err(format!(
                "collective-ir/v2 requires a stage for task operation {}",
                phase.id
            ));
        }
    }

    let stage_ops = program
        .stages
        .keys()
        .zip(&stages)
        .map(|(name, stage)| (name.as_str(), stage.op))
        .collect();
    let mut memory = Memory::default();
    for step in contract.phases.iter().flat_map(|phase| &phase.reference) {
        for &read in &step.sources {
            memory.initialize(read);
        }
    }
    let mut operations = operation_values(contract, &memory)?;
    let layouts: Vec<_> = contract
        .phases
        .iter()
        .map(|phase| Layout::new(contract, phase, &temporary))
        .collect();
    let referenced = program
        .stages
        .values()
        .flat_map(|s| {
            s.events
                .iter()
                .flat_map(|e| &e.after)
                .chain(s.transfers.iter().flat_map(|t| &t.after))
        })
        .map(|d| d.event.clone())
        .collect();
    let timing = Timing {
        referenced,
        costs,
        hbm_bytes_per_s: contract.hbm_bytes_per_s,
    };
    let mut plan = Plan {
        transfers: Vec::new(),
        events: Vec::new(),
    };
    let (mut transfers, mut events) = (Vec::new(), Vec::new());
    let mut totals = vec![(0, 0); contract.phases.len()];
    for op in operations
        .iter()
        .flat_map(|op| &op.control)
        .collect::<BTreeSet<_>>()
    {
        let index = op_ids[op.as_str()];
        fence(
            &format!("#op/{op}"),
            contract.phases[index].ranks[0],
            op_ends[index].clone(),
            &mut events,
            &mut plan,
        );
    }
    for (index, (name, schedule)) in program.stages.iter().enumerate() {
        let (moved, local) = instantiate(name, schedule, index, &mut stages, &temporary)?;
        let stage = &stages[index];
        let phase = &contract.phases[stage.op];
        let after = schedule
            .after
            .iter()
            .map(|parent| control(format!("{parent}/#done")))
            .chain(
                operations[stage.op]
                    .control
                    .iter()
                    .map(|parent| control(format!("#op/{parent}"))),
            )
            .collect();
        fence(&stage.start, phase.ranks[0], after, &mut events, &mut plan);
        let bytes = timing
            .append_stage(
                phase,
                schedule,
                &layouts[stage.op],
                &moved,
                &local,
                &mut plan,
            )
            .map_err(|reason| format!("stage {name} (op.{}): {reason}", phase.id))?;
        totals[stage.op].0 += bytes.0;
        totals[stage.op].1 += bytes.1;
        let after = moved
            .iter()
            .map(|t| control(t.complete.clone()))
            .chain(local.iter().map(|e| control(e.id.clone())))
            .chain([control(stage.start.clone())])
            .collect();
        fence(&stage.done, phase.ranks[0], after, &mut events, &mut plan);
        transfers.extend(moved);
        events.extend(local);
    }

    for (op, (wire, payload)) in contract.phases.iter().zip(totals) {
        op.limits.wire_bytes(wire, payload)?;
    }
    let dag = graph(&transfers, &events)?;
    let work: Vec<_> = transfers
        .iter()
        .map(|t| Work {
            node: &t.issue,
            release: &t.complete,
            sources: std::slice::from_ref(&t.source),
            target: t.destination,
            op: None,
        })
        .chain(events.iter().filter_map(access))
        .collect();
    execute(
        &dag,
        &work,
        &stage_ops,
        &mut memory,
        &mut operations,
        &contract.buffers,
    )?;
    let mut certificate = Certificate {
        samples: 0,
        elements: 0,
    };
    for (index, phase) in contract.phases.iter().enumerate() {
        let proof = &operations[index];
        for output in &phase.reference {
            let region = output.destination;
            let dtype = &layouts[index].locate(region, true)?.dtype;
            let samples = values::compare(&proof.expected, &proof.observed, region, dtype)
                .map_err(|reason| format!("op.{}: {reason}", phase.id))?;
            certificate.samples = certificate
                .samples
                .checked_add(samples)
                .ok_or("sample count overflow")?;
            certificate.elements = certificate
                .elements
                .checked_add(region.elements)
                .ok_or("element count overflow")?;
        }
    }
    if certificate.samples == 0 {
        return Err("native candidate has no observable data output".into());
    }
    verify_reservations(contract, &stages, &dag, &usage)?;
    Ok((plan, certificate, ResourceVerification::new(usage)))
}

fn verify_reservations(
    contract: &Contract,
    stages: &[Stage],
    dag: &Graph<'_>,
    usage: &BTreeMap<String, resources::StageUsage>,
) -> Result<(), String> {
    let mut limits = resources::Reservations::default();
    for (index, (stage, declared)) in stages.iter().zip(usage.values()).enumerate() {
        let op = &contract.phases[stage.op];
        for (&rank, &bytes) in &stage.scratch {
            if let Some(limit) = contract.scratch_per_rank {
                limits.add((rank, None, "memory", "scratch_bytes"), limit, index, bytes);
            }
            if let Some(limit) = op.scratch_bytes {
                limits.add(
                    (rank, Some(op.id.as_str()), "memory", "scratch_bytes"),
                    limit,
                    index,
                    bytes,
                );
            }
        }
        for (group, kind, count) in declared.declared.entries() {
            for &rank in &op.ranks {
                let capacity = contract.resource_capacity.get(group, kind).unwrap();
                limits.add((rank, None, group, kind), capacity, index, count);
                if let Some(limit) = op.resource_limits.get(group, kind) {
                    limits.add(
                        (rank, Some(op.id.as_str()), group, kind),
                        limit,
                        index,
                        count,
                    );
                }
            }
        }
    }
    limits.check(|before, after, scratch| {
        let done = if scratch {
            stages[before]
                .users
                .iter()
                .map(|&user| dag.id(&stages[user].done))
                .collect()
        } else {
            std::collections::HashSet::from([dag.id(&stages[before].done)])
        };
        dag.proves(dag.id(&stages[after].start), &done)
    })
}

fn timing_edges(edges: &[Dependency]) -> Vec<String> {
    edges.iter().map(|edge| edge.event.clone()).collect()
}

/// Shared timing inputs for all stages of a program.
struct Timing<'a> {
    referenced: HashSet<String>,
    costs: &'a OpCosts,
    hbm_bytes_per_s: Option<f64>,
}

impl Timing<'_> {
    fn append_stage(
        &self,
        phase: &Phase,
        schedule: &Schedule,
        layout: &Layout<'_>,
        transfers: &[Transfer],
        events: &[Event],
        plan: &mut Plan,
    ) -> Result<(u128, u128), String> {
        let explicit: HashMap<_, _> = events.iter().map(|e| (e.id.as_str(), e)).collect();
        let zero_copy = phase.limits.require_zero_copy;
        if zero_copy
            && (!schedule.scratch.is_empty()
                || schedule.events.iter().any(|event| match &event.action {
                    Action::Copy { .. } => true,
                    Action::Sum { sources, .. } | Action::Reduce { sources, .. } => {
                        sources.len() == 1
                    }
                    _ => false,
                }))
        {
            return Err("constraints.zero_copy: scratch and local copies are forbidden".into());
        }
        let mut issue_costs = HashMap::new();
        let (mut total_wire, mut total_payload) = (0u128, 0u128);
        for t in transfers {
            let src = t.source.region.rank;
            let dst = t.destination.rank;
            if src == dst {
                return Err(format!(
                    "{}: native transfer requires distinct ranks",
                    t.complete
                ));
            }
            let protocol = t
                .protocol
                .as_deref()
                .or(schedule.protocol.as_deref())
                .ok_or_else(|| format!("{}: transfer has no selected protocol", t.complete))?;
            let channel = t
                .channel
                .as_deref()
                .or(schedule.channel.as_deref())
                .ok_or_else(|| format!("{}: transfer has no selected channel", t.complete))?;
            phase.limits.protocol(protocol)?;
            phase.limits.channel(channel)?;
            if zero_copy && !transport::supports_zero_copy(protocol, channel) {
                return Err(format!(
                "constraints.zero_copy: transport {protocol}/{channel} has no IR zero-copy check"
            ));
            }
            let payload = layout.check(std::slice::from_ref(&t.source), t.destination)?;
            let bytes = transport::wire_bytes(protocol, payload, self.costs)?;
            total_payload += u128::from(payload);
            total_wire += u128::from(bytes);
            let issue_cost = transport::issue_time(channel, self.costs)?;
            let after = if let Some(event) = explicit.get(t.issue.as_str()) {
                if event.rank != src && event.rank != dst {
                    return Err(format!(
                        "{}: issue rank must be a transfer endpoint",
                        t.issue
                    ));
                }
                if let Some(cost) = issue_cost {
                    issue_costs.insert(event.id.as_str(), cost);
                }
                vec![t.issue.clone()]
            } else if issue_cost.is_some() || self.referenced.contains(t.issue.as_str()) {
                let issue = t.issue.clone();
                plan.events.push(LocalEvent {
                    id: issue.clone(),
                    rank: src,
                    kind: if issue_cost.is_some() {
                        LocalKind::Issue
                    } else {
                        LocalKind::Compute
                    },
                    duration_ns: issue_cost.unwrap_or_default(),
                    after: timing_edges(&t.after),
                });
                vec![issue]
            } else {
                timing_edges(&t.after)
            };
            plan.transfers.push(Wire {
                id: t.complete.clone(),
                src,
                dst,
                bytes,
                after,
            });
        }
        for e in events {
            if !phase.ranks.contains(&e.rank) {
                return Err(format!(
                    "{}: invalid event ID or rank for phase {}",
                    e.id, phase.id
                ));
            }
            let duration_ns = if let Some(op) = access(e) {
                if op.sources.is_empty()
                    || op.target.rank != e.rank
                    || op.sources.iter().any(|r| r.region.rank != e.rank)
                {
                    return Err(format!(
                        "{}: local operation needs local sources and destination",
                        e.id
                    ));
                }
                let bytes = layout.check(op.sources, op.target)?;
                self.hbm_bytes_per_s.map_or(0, |rate| {
                    (bytes as f64 * (op.sources.len() as f64 + 1.0) * 1e9 / rate).ceil() as u64
                })
            } else {
                issue_costs.get(e.id.as_str()).copied().unwrap_or_default()
            };
            plan.events.push(LocalEvent {
                id: e.id.clone(),
                rank: e.rank,
                kind: match e.action {
                    Action::Sync => LocalKind::Sync,
                    Action::Wait => LocalKind::Wait,
                    Action::Issue if issue_costs.contains_key(e.id.as_str()) => LocalKind::Issue,
                    _ => LocalKind::Compute,
                },
                duration_ns,
                after: timing_edges(&e.after),
            });
        }
        Ok((total_wire, total_payload))
    }
}
