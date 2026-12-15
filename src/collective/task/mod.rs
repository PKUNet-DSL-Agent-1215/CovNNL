//! Bind validated task semantics to the native IR and network reference.

mod document;
mod graph;

use self::{
    document::{resource_limits, strings, usize_at, Validated},
    graph::Region,
};
pub use super::contract::TaskSpec;
use super::{
    contract::{element_bytes, Limits},
    ir::{
        resources::Counts, Allocation, Buffer, Contract, Phase, Reference, Region as IrRegion,
        Transport,
    },
    transport,
};
use crate::{
    simulation::{LocalEvent, LocalKind, Network, Plan, Transfer},
    tools::project_files::Catalog,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fs::File,
    io,
    path::PathBuf,
    sync::OnceLock,
};

pub(crate) struct SearchBinding {
    pub task: TaskSpec,
    pub(super) native: Contract,
    pub(crate) unchecked_constraints: Vec<Value>,
}

pub(crate) struct Definition {
    pub task_identity: String,
    pub topology_name: String,
    pub network: Network,
    pub files: [PathBuf; 3],
    pub binding: Option<SearchBinding>,
    pub unsupported: Option<String>,
    pub backend: Value,
    pub blocked: Vec<String>,
    pub unchecked_constraints: Vec<Value>,
    pub document: Option<Value>,
    pub profile: Option<Value>,
    pub graph: Option<Value>,
    reference: graph::Graph,
    placement: std::collections::BTreeMap<usize, usize>,
}

fn compiler_identity() -> Result<&'static str, String> {
    static ID: OnceLock<Result<String, String>> = OnceLock::new();
    ID.get_or_init(|| {
        let hash = || -> io::Result<String> {
            let mut binary = File::open(env::current_exe()?)?;
            let mut digest = Sha256::new();
            io::copy(&mut binary, &mut digest)?;
            Ok(format!("{:x}", digest.finalize()))
        };
        hash().map_err(|error| format!("fingerprint task compiler: {error}"))
    })
    .as_deref()
    .map_err(Clone::clone)
}

pub(crate) fn definition(
    catalog: &Catalog,
    name: &str,
    topology: &str,
    describe: bool,
) -> Result<Definition, String> {
    let validated = document::load(catalog, name, topology)?;
    let task_identity = identity(&validated)?;
    let backend = backend(&validated);
    let blocked: Vec<_> = ["compute", "bandwidth"]
        .into_iter()
        .filter(|key| {
            validated.task["objective"]["weights"][key]
                .as_f64()
                .unwrap_or_default()
                > 0.0
        })
        .map(|key| format!("objective.weights.{key}: this objective term is not modeled"))
        .collect();
    let (binding, unsupported) = if blocked.is_empty() {
        match bind(&validated, &backend) {
            Ok(binding) => (Some(binding), None),
            Err(reason) => (None, Some(reason)),
        }
    } else {
        (None, Some(blocked.join(" | ")))
    };
    let graph = if describe {
        let mut graph = serde_json::to_value(&validated.graph).map_err(|e| e.to_string())?;
        graph["ops"] = validated.task["ops"].clone();
        Some(graph)
    } else {
        None
    };
    Ok(Definition {
        task_identity,
        topology_name: document::string(&validated.task["cluster"]["topology"]).to_owned(),
        network: validated.network,
        files: validated.files,
        binding,
        unsupported,
        backend,
        blocked,
        unchecked_constraints: Vec::new(),
        document: describe.then_some(validated.task),
        profile: describe.then_some(validated.profile),
        graph,
        reference: validated.graph,
        placement: validated.placement,
    })
}

fn identity(validated: &Validated) -> Result<String, String> {
    let mut task = validated.task.clone();
    let fields = task.as_object_mut().unwrap();
    for key in ["name", "description", "metadata"] {
        fields.remove(key);
    }
    let mut digest = Sha256::new();
    serde_json::to_writer(
        &mut digest,
        &(
            task,
            &validated.profile,
            &validated.topology,
            compiler_identity()?,
        ),
    )
    .map_err(|e| e.to_string())?;
    Ok(format!("{:x}", digest.finalize()))
}

fn backend(task: &Validated) -> Value {
    let registry = transport::capabilities(task.network.op_costs());
    let resources = &task.profile["hardware"]["resources"];
    let modes = strings(&resources["transport"]["modes"]);
    let channels = strings(&resources["transport"]["channels"]);
    let matching = |supported: &[&'static str], declared: &[String]| {
        supported
            .iter()
            .copied()
            .filter(|&value| declared.iter().any(|name| name == value))
            .collect::<Vec<_>>()
    };
    let modeled_modes = matching(&registry.modes, &modes);
    let modeled_channels = matching(&registry.channels, &channels);
    let mut evidence = BTreeMap::from([
        ("scratch_bytes".to_string(), "derived_from_ir"),
        ("wire_bytes".to_string(), "derived_from_ir"),
        ("zero_copy".to_string(), "simple_memory_ir"),
    ]);
    for (group, kinds) in task.capacities.as_object().unwrap() {
        for kind in kinds.as_object().unwrap().keys() {
            evidence.insert(format!("{group}.{kind}"), "declared_only");
        }
    }
    let memory = resources["memory"]
        .as_object()
        .into_iter()
        .flat_map(|map| map.keys())
        .filter(|k| !matches!(k.as_str(), "scratch_bytes_per_rank" | "hbm_bytes_per_s"))
        .map(|k| format!("memory.{k}"))
        .collect::<Vec<_>>();
    let requirements: BTreeMap<_, _> = registry
        .unavailable_channels
        .into_iter()
        .filter(|(name, _)| channels.iter().any(|channel| channel == name))
        .collect();
    json!({
        "protocols": modeled_modes,
        "channels": modeled_channels,
        "unmodeled_transport": {
            "modes": modes.iter().filter(|name| !modeled_modes.contains(&name.as_str())).collect::<Vec<_>>(),
            "channels": channels.iter().filter(|name| !modeled_channels.contains(&name.as_str())).collect::<Vec<_>>(),
        },
        "zero_copy_transport": {
            "modes": matching(&registry.zero_copy_modes, &modes),
            "channels": matching(&registry.zero_copy_channels, &channels),
        },
        "transport_requirements": requirements,
        "modeled_resources": evidence.keys().collect::<Vec<_>>(),
        "unmodeled_resources": memory,
        "resource_evidence": evidence,
        "objective_weights": ["latency"],
    })
}

fn select_transport(limits: &Limits, backend: &Value) -> Result<Transport, String> {
    let select = |label: &str, names: &str, key: &str, requested: &[String]| {
        let allowed = strings(&backend[names]);
        let zero_copy = strings(&backend["zero_copy_transport"][key]);
        if let Some(value) = allowed
            .into_iter()
            .find(|v| requested.contains(v) && (!limits.require_zero_copy || zero_copy.contains(v)))
        {
            return Ok(value);
        }
        let mut details = vec![format!(
            "required {label} [{}] is not available on this backend",
            requested.join(", ")
        )];
        if limits.require_zero_copy {
            details.push("the task requires an IR zero-copy check".into());
        }
        if key == "channels" {
            details.extend(
                requested
                    .iter()
                    .filter_map(|name| backend["transport_requirements"][name].as_str())
                    .map(str::to_owned),
            );
        }
        Err(format!(
            "op.{}.constraints.transport.{key}: {}",
            limits.op_id,
            details.join(". ")
        ))
    };
    Ok(Transport {
        protocol: select("protocol", "protocols", "modes", &limits.protocols)?,
        channel: select("channel", "channels", "channels", &limits.channels)?,
    })
}

fn bind(task: &Validated, backend: &Value) -> Result<SearchBinding, String> {
    let graph = &task.graph;
    if graph.transfers.is_empty() && graph.reductions.is_empty() {
        return Err("the task has no observable data output".into());
    }
    let hardware = &task.profile["hardware"];
    let resources = &hardware["resources"];
    let memory = &resources["memory"];
    let scratch = memory["scratch_bytes_per_rank"].as_u64();
    let mut phases = BTreeMap::new();
    for op in &graph.ops {
        let limits = op.constraints();
        let requested = |field| match limits["transport"].get(field) {
            Some(values) => strings(values),
            None => strings(&resources["transport"][field]),
        };
        phases.insert(
            op.id.as_str(),
            Phase {
                id: op.id.clone(),
                ranks: op
                    .ranks
                    .iter()
                    .map(|r| *task.placement.get(r).unwrap_or(r))
                    .collect(),
                after: op.after.clone(),
                limits: Limits {
                    op_id: op.id.clone(),
                    protocols: requested("modes"),
                    channels: requested("channels"),
                    max_wire_bytes_ratio: limits["max_wire_bytes_ratio"].as_f64(),
                    require_zero_copy: limits["zero_copy"] == true,
                },
                transport: None,
                resource_limits: serde_json::from_value(Value::Object(resource_limits(limits)))
                    .map_err(|e| e.to_string())?,
                scratch_bytes: limits["scratch_bytes_per_rank"].as_u64().or(scratch),
                chunks: limits["chunks_per_rank"]
                    .as_array()
                    .map(|choices| choices.iter().map(usize_at).collect()),
                reference: Vec::new(),
            },
        );
    }

    let mut buffers = Vec::<Buffer>::new();
    let mut slots = BTreeMap::<(String, String), usize>::new();
    let mut region = |r: &Region| {
        let slot = *slots
            .entry((r.tensor.clone(), r.dtype.clone()))
            .or_insert_with(|| {
                let slot = buffers.len();
                buffers.push(Buffer {
                    name: r.tensor.clone(),
                    dtype: r.dtype.clone(),
                    element_bytes: element_bytes(&r.dtype).unwrap(),
                });
                slot
            });
        IrRegion {
            rank: *task.placement.get(&r.rank).unwrap_or(&r.rank),
            allocation: Allocation::Buffer { slot },
            offset_elements: r.offset,
            elements: r.count,
        }
    };
    let local_parents = |id: &str, parents: &[String]| {
        parents
            .iter()
            .filter_map(|p| {
                let (op, name) = p.split_once('/')?;
                (op == id).then(|| name.to_owned())
            })
            .collect()
    };
    for t in &graph.transfers {
        let (id, name) = t.id.split_once('/').unwrap();
        let destination = region(&t.dst);
        let src = region(&t.src);
        phases.get_mut(id).unwrap().reference.push(Reference {
            id: name.to_owned(),
            destination,
            sources: if t.reduce.is_some() {
                vec![destination, src]
            } else {
                vec![src]
            },
            reduce: t.reduce,
            after: local_parents(id, &t.after),
        });
    }
    for r in &graph.reductions {
        let (id, name) = r.id.split_once('/').unwrap();
        phases.get_mut(id).unwrap().reference.push(Reference {
            id: name.to_owned(),
            destination: region(&r.dst),
            sources: r.sources.iter().map(&mut region).collect(),
            reduce: Some(r.op),
            after: local_parents(id, &r.after),
        });
    }

    for phase in phases.values_mut() {
        if phase.reference.iter().any(|step| {
            step.sources
                .iter()
                .any(|src| src.rank != step.destination.rank)
        }) {
            phase.transport = Some(select_transport(&phase.limits, backend)?);
        }
    }
    let largest = graph
        .ops
        .iter()
        .flat_map(|op| op.buffers.values())
        .max_by(|a, b| {
            a.bytes()
                .cmp(&b.bytes())
                .then_with(|| b.offset.cmp(&a.offset))
        })
        .ok_or("no bound buffer")?;
    let ranks: BTreeSet<_> = phases
        .values()
        .flat_map(|phase| phase.ranks.iter().copied())
        .collect();
    let single = graph.ops.len() == 1;
    let choices = single
        .then(|| phases.values().next().unwrap().chunks.clone())
        .flatten()
        .unwrap_or(vec![1, 2, 4]);
    let types: BTreeSet<_> = buffers.iter().map(|buffer| buffer.dtype.as_str()).collect();
    let spec = TaskSpec {
        operation: if single {
            graph.ops[0].kind.clone()
        } else {
            "communication_dag".into()
        },
        dtype: if types.len() == 1 {
            types.first().unwrap().to_string()
        } else {
            "mixed".into()
        },
        ranks: ranks.into_iter().collect(),
        elements: largest.count,
        offset_elements: largest.offset,
        message_bytes: largest.bytes(),
        allowed_chunks_per_rank: Some(choices),
        max_scratch_bytes_per_rank: scratch,
    };
    Ok(SearchBinding {
        task: spec,
        native: Contract {
            buffers,
            phases: task
                .order
                .iter()
                .map(|id| phases.remove(id.as_str()).unwrap())
                .collect(),
            hbm_bytes_per_s: memory["hbm_bytes_per_s"].as_f64(),
            scratch_per_rank: scratch,
            resource_capacity: serde_json::from_value::<Counts>(task.capacities.clone())
                .map_err(|e| e.to_string())?,
        },
        unchecked_constraints: Vec::new(),
    })
}

pub(crate) fn reference_plan(task: &Definition) -> Plan {
    let mut plan = Plan {
        transfers: Vec::new(),
        events: Vec::new(),
    };
    let graph = &task.reference;
    let rank = |logical| *task.placement.get(&logical).unwrap_or(&logical);
    let event = |id, logical, after, kind| LocalEvent {
        id,
        rank: rank(logical),
        after,
        kind,
        duration_ns: 0,
    };
    fn copy(plan: &mut Plan, id: String, src: usize, dst: usize, bytes: u64, after: Vec<String>) {
        if src == dst {
            plan.events.push(LocalEvent {
                id,
                rank: dst,
                after,
                kind: LocalKind::Compute,
                duration_ns: 0,
            });
        } else {
            plan.transfers.push(Transfer {
                id,
                src,
                dst,
                bytes,
                after,
            });
        }
    }
    for t in &graph.transfers {
        let id = if t.reduce.is_some() {
            format!("{}/arrival", t.id)
        } else {
            t.id.clone()
        };
        copy(
            &mut plan,
            id.clone(),
            rank(t.src.rank),
            rank(t.dst.rank),
            t.src.bytes(),
            t.after.clone(),
        );
        if t.reduce.is_some() {
            plan.events.push(event(
                t.id.clone(),
                t.dst.rank,
                vec![id],
                LocalKind::Compute,
            ));
        }
    }
    for r in &graph.reductions {
        let mut after = r.after.clone();
        for (index, source) in r
            .sources
            .iter()
            .enumerate()
            .filter(|(_, source)| source.rank != r.dst.rank)
        {
            let id = format!("{}/input{index}", r.id);
            copy(
                &mut plan,
                id.clone(),
                rank(source.rank),
                rank(r.dst.rank),
                source.bytes(),
                r.after.clone(),
            );
            after.push(id);
        }
        plan.events
            .push(event(r.id.clone(), r.dst.rank, after, LocalKind::Compute));
    }
    for op in &graph.ops {
        plan.events.push(event(
            op.id.clone(),
            op.ranks[0],
            graph.after[&op.id].clone(),
            LocalKind::Sync,
        ));
    }
    plan
}
