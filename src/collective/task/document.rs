//! Load, validate and normalize v2 task and v1 profile documents.

use super::graph::{self, Buffer, Graph, Op};
use crate::collective::contract::{element_bytes, DTYPES};
use crate::{
    simulation::{validated_rank_count, Network},
    tools::project_files::{read_document, Catalog},
};
use jsonschema::{error::ValidationErrorKind, Validator};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::PathBuf,
    sync::OnceLock,
};

const TASK_SCHEMA: &str = include_str!("../schema/comm-task-v2.schema.json");
const PROFILE_SCHEMA: &str = include_str!("../schema/cluster-profile-v1.schema.json");
pub(super) const COUNTED: &[&str] = &["compute", "concurrency"];

fn schema(task: bool) -> &'static Validator {
    static TASK: OnceLock<Validator> = OnceLock::new();
    static PROFILE: OnceLock<Validator> = OnceLock::new();
    let (cache, source) = if task {
        (&TASK, TASK_SCHEMA)
    } else {
        (&PROFILE, PROFILE_SCHEMA)
    };
    cache.get_or_init(|| {
        let schema = serde_json::from_str(source).expect("embedded JSON schema");
        jsonschema::draft7::new(&schema).expect("valid embedded Draft 7 schema")
    })
}

fn check_schema(value: &Value, task: bool) -> Result<(), String> {
    let (label, format) = if task {
        ("task", "comm-task/v2")
    } else {
        ("profile", "cluster-profile/v1")
    };
    if value.is_object() && value["format"] != format {
        return Err(format!("{label}.format: expected {format}"));
    }
    if task {
        if let Some(rows) = value["ops"].as_array() {
            for row in rows
                .iter()
                .filter(|row| row["kind"] == "pattern" && row.get("transfers").is_none())
            {
                if let Some(id) = row["id"].as_str() {
                    return Err(format!("op.{id}.transfers: required property"));
                }
            }
        }
    }
    schema(task).validate(value).map_err(|error| {
        let path = error.instance_path.to_string();
        let mut parts = path.split('/').skip(1);
        let mut field = label.to_string();
        if task && path.starts_with("/ops/") {
            parts.next();
            let i = parts.next().unwrap();
            field = format!(
                "op.{}",
                i.parse::<usize>()
                    .ok()
                    .and_then(|i| value["ops"][i]["id"].as_str())
                    .unwrap_or(i)
            );
        }
        for part in parts {
            field.push('.');
            field.push_str(&part.replace("~1", "/").replace("~0", "~"));
        }
        match &error.kind {
            ValidationErrorKind::Required { property } => {
                field.push('.');
                field.push_str(property.as_str().unwrap_or_default());
            }
            ValidationErrorKind::AdditionalProperties { unexpected } => {
                if let Some(first) = unexpected.iter().min() {
                    field.push('.');
                    field.push_str(first);
                }
            }
            _ => {}
        }
        format!("{field}: {error}")
    })
}

pub(super) fn natural(value: &Value) -> u64 {
    value
        .as_u64()
        .expect("schema-validated nonnegative integer")
}

pub(super) fn usize_at(value: &Value) -> usize {
    usize::try_from(natural(value)).expect("rank fits 64-bit platform")
}

pub(super) fn string(value: &Value) -> &str {
    value.as_str().expect("schema-validated string")
}

fn defaults(object: &mut Value, values: Value) {
    if object.is_null() {
        *object = json!({});
    }
    let map = object.as_object_mut().unwrap();
    for (key, value) in values.as_object().unwrap() {
        map.entry(key.clone()).or_insert_with(|| value.clone());
    }
}

fn sort_names(array: &mut Value) {
    array
        .as_array_mut()
        .unwrap()
        .sort_unstable_by(|a, b| string(a).cmp(string(b)));
}

pub(super) fn strings(array: &Value) -> Vec<String> {
    array
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| string(v).to_owned())
        .collect()
}

pub(super) fn resource_limits(limits: &Value) -> Map<String, Value> {
    COUNTED
        .iter()
        .filter(|&&key| limits[key].is_object())
        .map(|&key| (key.to_owned(), limits[key].clone()))
        .collect()
}

pub(super) struct Validated {
    pub task: Value,
    pub profile: Value,
    pub topology: Value,
    pub network: Network,
    pub files: [PathBuf; 3],
    pub placement: BTreeMap<usize, usize>,
    pub graph: Graph,
    pub order: Vec<String>,
    pub capacities: Value,
}

pub(super) fn load(
    catalog: &Catalog,
    name: &str,
    expected_topology: &str,
) -> Result<Validated, String> {
    let task_path = catalog.task_path(name)?.to_path_buf();
    let mut task = read_document(&task_path)?;
    check_schema(&task, true)?;
    let topology_name = string(&task["cluster"]["topology"]).to_owned();
    if !expected_topology.is_empty() && expected_topology != topology_name {
        return Err(format!(
            "cluster.topology: task declares {topology_name:?}, received {expected_topology:?}"
        ));
    }
    let topo_path = catalog.topology_path(&topology_name)?.to_path_buf();
    let profile_name = string(&task["cluster"]["profile"]);
    let profile_path = catalog.profile_path(profile_name)?;
    let mut profile = read_document(&profile_path)?;
    check_schema(&profile, false)?;
    if profile["id"] != profile_name {
        return Err(format!(
            "cluster.profile: document id {} does not match {profile_name:?}",
            profile["id"]
        ));
    }
    if profile["topology"] != topology_name {
        return Err(format!(
            "cluster.topology: profile {profile_name:?} declares {}",
            profile["topology"]
        ));
    }
    let nodes = usize_at(&profile["nodes"]);
    let ranks_per_node = usize_at(&profile["ranks_per_node"]);
    let world = nodes
        .checked_mul(ranks_per_node)
        .ok_or("profile: rank count overflow")?;
    let hardware = &mut profile["hardware"];
    defaults(
        hardware,
        json!({"dtypes": DTYPES.iter().map(|(name, _)| *name).collect::<Vec<_>>() }),
    );
    sort_names(&mut hardware["dtypes"]);
    for dtype in strings(&hardware["dtypes"]) {
        if element_bytes(&dtype).is_none() {
            return Err(format!("profile.hardware.dtypes: unknown dtype {dtype:?}"));
        }
    }
    let resources = &mut hardware["resources"];
    let mut compute = BTreeMap::new();
    if let Some(rows) = resources.get_mut("compute").and_then(Value::as_array_mut) {
        for row in rows.iter() {
            let kind = string(&row["kind"]);
            if compute
                .insert(kind.to_string(), natural(&row["count"]))
                .is_some()
            {
                return Err(format!(
                    "profile.hardware.resources.compute.{kind}: duplicate kind"
                ));
            }
        }
        rows.sort_unstable_by(|a, b| string(&a["kind"]).cmp(string(&b["kind"])));
    }
    let capacity = json!({
        "compute": compute,
        "concurrency": resources.get("concurrency").cloned().unwrap_or(json!({})),
    });
    for field in ["modes", "channels"] {
        sort_names(&mut resources["transport"][field]);
    }

    let mut topology = read_document(&topo_path)?;
    inherit_links(&mut topology, hardware)?;
    let network: Network =
        serde_json::from_value(topology.clone()).map_err(|e| format!("cluster.topology: {e}"))?;
    let actual_world =
        validated_rank_count(&network).map_err(|e| format!("cluster.topology: {e}"))?;
    if actual_world != world {
        return Err(format!(
            "cluster.topology: {actual_world} ranks differ from profile's {world}"
        ));
    }
    if let Network::Fabric(fabric) = &network {
        if fabric.device_nodes.is_some() {
            let mut counts = BTreeMap::new();
            for rank in 0..world {
                let node = fabric
                    .device_node(fabric.device_for_rank(rank))
                    .ok_or("GPU has no node")?;
                *counts.entry(node).or_insert(0) += 1;
            }
            if counts.len() != nodes || counts.values().any(|&count| count != ranks_per_node) {
                return Err(format!("cluster.topology.device_nodes: GPU placement differs from profile's {nodes} × {ranks_per_node}"));
            }
        }
    }

    defaults(&mut task, json!({"version": 1}));
    let mut placement = BTreeMap::new();
    if let Some(map) = task["cluster"]["rank_map"].as_object() {
        for (key, value) in map {
            let rank = key
                .parse::<usize>()
                .map_err(|_| "cluster.rank_map: rank outside the cluster")?;
            let device = usize_at(value);
            if rank >= world || device >= world {
                return Err("cluster.rank_map: rank outside the cluster".into());
            }
            placement.insert(rank, device);
        }
    }
    task["cluster"]["rank_map"] = json!(placement
        .iter()
        .filter(|(rank, physical)| rank != physical)
        .map(|(&rank, &physical)| (rank, physical))
        .collect::<BTreeMap<_, _>>());
    let rows = task["ops"].as_array().unwrap();
    let mut ops = Vec::new();
    let mut after = graph::Adjacency::new();
    for row in rows {
        let op = validate_op(row.clone(), world, hardware, &capacity)?;
        if after.insert(op.id.clone(), op.after.clone()).is_some() {
            return Err(format!("op.{}.id: duplicate operation id", op.id));
        }
        ops.push(op);
    }
    let logical: BTreeSet<_> = ops
        .iter()
        .flat_map(|op| op.ranks.iter().copied())
        .chain(placement.keys().copied())
        .collect();
    let mapped: BTreeSet<_> = logical
        .iter()
        .map(|rank| placement.get(rank).unwrap_or(rank))
        .collect();
    if mapped.len() != logical.len() {
        return Err("cluster.rank_map: distinct participating ranks share a physical rank".into());
    }
    let order = graph::order(&after, ops.iter().map(|op| &op.id), "op")?;
    let graph = graph::expand(ops)?;
    check_routes(&graph, &network, &placement)?;

    task["ops"] = json!(graph.ops.iter().map(|op| &op.row).collect::<Vec<_>>());
    defaults(
        &mut task["objective"],
        json!({"metric": "total_makespan_ns", "direction": "minimize", "weights": {}}),
    );
    defaults(
        &mut task["objective"]["weights"],
        json!({"latency": 1, "compute": 0, "bandwidth": 0}),
    );
    let references: BTreeSet<_> = graph
        .ops
        .iter()
        .map(|op| {
            op.row["op"]
                .as_str()
                .unwrap_or_else(|| match op.kind.as_str() {
                    "allgather" | "gather" => "concat",
                    "alltoall" => "permute",
                    "alltoallv" => "explicit",
                    "pattern"
                        if op.row["reductions"]
                            .as_array()
                            .is_some_and(|r| !r.is_empty())
                            || op.row["transfers"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .any(|r| r["reduce"] != "none") =>
                    {
                        "explicit"
                    }
                    _ => "identity",
                })
        })
        .collect();
    let expected = if references.len() == 1 {
        *references.first().unwrap()
    } else {
        "explicit"
    };
    defaults(
        &mut task["correctness"],
        json!({"reference": expected, "atol": 0, "rtol": 0, "sampled": true}),
    );
    let reference = string(&task["correctness"]["reference"]);
    if reference != "explicit" && !references.contains(reference) {
        return Err(format!(
            "task.correctness.reference: {reference:?} conflicts with the declared operations"
        ));
    }
    defaults(
        &mut task["benchmark"],
        json!({"warmup": 10, "repeats": 50, "statistic": "median",
        "metrics": ["latency_ns", "algbw_gbps", "busbw_gbps"]}),
    );
    sort_names(&mut task["benchmark"]["metrics"]);

    Ok(Validated {
        task,
        profile,
        topology,
        network,
        files: [task_path, topo_path, profile_path],
        placement,
        order,
        graph,
        capacities: capacity,
    })
}

fn inherit_links(topology: &mut Value, hardware: &Value) -> Result<(), String> {
    if let Some(links) = topology.get_mut("links").and_then(Value::as_array_mut) {
        for (id, link) in links.iter_mut().enumerate() {
            if ["bandwidth", "latency", "alpha_us", "beta_ps_per_byte"]
                .iter()
                .any(|&key| link.get(key).is_some())
            {
                continue;
            }
            let kind = link.get("kind").unwrap_or(&link["endpoint"]["kind"]);
            let (model, capacity) = match kind.as_str() {
                Some("hccs") => {
                    let hccs = &hardware["hccs"];
                    (
                        hccs,
                        hccs["capacity_bytes_per_s"]
                            .as_f64()
                            .or_else(|| hccs["beta_ps_per_byte"].as_f64().map(|beta| 1e12 / beta)),
                    )
                }
                Some("roce") => {
                    let roce = &hardware["roce"];
                    (
                        roce,
                        roce["nic_bps"].as_f64().map(|bits| {
                            bits / (8.0 * roce["oversubscription"].as_f64().unwrap_or(1.0))
                        }),
                    )
                }
                _ => continue,
            };
            let (Some(capacity), Some(latency)) = (capacity, model["alpha_ns"].as_f64()) else {
                return Err(format!("cluster.topology.links[{id}]: {kind} needs explicit link costs or profile capacity and alpha_ns"));
            };
            link["bandwidth"] = json!(capacity / (1_u64 << 30) as f64);
            link["latency"] = json!(latency);
        }
    }
    Ok(())
}

fn validate_op(
    mut row: Value,
    world: usize,
    hardware: &Value,
    capacity: &Value,
) -> Result<Op, String> {
    let id = string(&row["id"]).to_owned();
    let kind = string(&row["kind"]).to_owned();
    let field = format!("op.{id}");
    let group = &row["group"];
    let declared = if let Some(ranks) = group["ranks"].as_array() {
        ranks.iter().map(usize_at).collect::<Vec<_>>()
    } else {
        let (start, size) = (usize_at(&group["start"]), usize_at(&group["size"]));
        if start > world || size > world - start {
            return Err(format!("{field}.group: range exceeds cluster ranks"));
        }
        (start..start + size).collect()
    };
    if declared.iter().any(|&rank| rank >= world) {
        return Err(format!("{field}.group: rank outside cluster range"));
    }
    if declared.len() < 2 && kind != "barrier" {
        return Err(format!("{field}.group: {kind} requires at least two ranks"));
    }
    for key in ["root", "src", "dst"] {
        if let Some(value) = row.get(key) {
            if !declared.contains(&usize_at(value)) {
                return Err(format!("{field}.{key}: target is outside the group"));
            }
        }
    }
    if kind == "sendrecv" && row["src"] == row["dst"] {
        return Err(format!("{field}.dst: sendrecv requires distinct endpoints"));
    }

    let mut ranks = declared.clone();
    ranks.sort_unstable();
    row["group"] = json!({"ranks": ranks});
    let buffer_key = if kind == "pattern" {
        "tensors"
    } else {
        "buffers"
    };
    let mut buffers = BTreeMap::new();
    if let Some(entries) = row.get_mut(buffer_key).and_then(Value::as_object_mut) {
        for (key, entry) in entries {
            let buffer: Buffer = serde_json::from_value(entry.clone())
                .map_err(|e| format!("{field}.{buffer_key}.{key}: {e}"))?;
            if !hardware["dtypes"]
                .as_array()
                .unwrap()
                .contains(&json!(buffer.dtype))
            {
                return Err(format!(
                    "{field}.{buffer_key}.{key}.dtype: {:?} is unavailable on the profile",
                    buffer.dtype
                ));
            }
            let width = element_bytes(&buffer.dtype).unwrap();
            if buffer
                .count
                .checked_add(buffer.offset)
                .and_then(|count| count.checked_mul(width))
                .is_none()
            {
                return Err(format!(
                    "{field}.{buffer_key}.{key}: buffer extent exceeds the byte range"
                ));
            }
            defaults(entry, json!({"offset": 0, "layout": "contiguous"}));
            buffers.insert(key.clone(), buffer);
        }
    }
    match kind.as_str() {
        "pattern" => defaults(&mut row, json!({"reductions": []})),
        "barrier" => {}
        _ => {
            defaults(&mut row, json!({"in_place": false}));
            check_shape(&mut row, &declared, &buffers, &field)?;
        }
    }

    defaults(&mut row, json!({"after": [], "constraints": {}}));
    sort_names(&mut row["after"]);
    let after = strings(&row["after"]);
    check_limits(
        &mut row["constraints"],
        hardware,
        capacity,
        &ranks,
        &buffers,
        &format!("{field}.constraints"),
    )?;
    Ok(Op {
        id,
        kind,
        ranks,
        after,
        buffers,
        row,
    })
}

fn check_shape(
    row: &mut Value,
    ranks: &[usize],
    buffers: &BTreeMap<String, Buffer>,
    field: &str,
) -> Result<(), String> {
    let alias = row["in_place"] == true;
    let (input, output) = if alias {
        (&buffers["buffer"], &buffers["buffer"])
    } else {
        let (input, output) = (&buffers["input"], &buffers["output"]);
        if input.tensor.is_some() && input.tensor == output.tensor {
            return Err(format!(
                "{field}.buffers: input and output tensor names must be distinct out of place"
            ));
        }
        (input, output)
    };
    if input.dtype != output.dtype {
        return Err(format!(
            "{field}.buffers: input and output dtypes must match"
        ));
    }
    let kind = string(&row["kind"]);
    let size = ranks.len() as u64;
    if matches!(
        kind,
        "allgather" | "gather" | "scatter" | "reduce_scatter" | "alltoall"
    ) {
        let (full, shard) = if matches!(kind, "allgather" | "gather") {
            (output, input)
        } else {
            (input, output)
        };
        if full.count % size != 0 {
            return Err(format!(
                "{field}.buffers: {kind} needs equal slices over {size} ranks"
            ));
        }
        if !alias && kind != "alltoall" && full.count / size != shard.count {
            return Err(format!(
                "{field}.buffers: full buffer must be {size} times the shard"
            ));
        }
    }
    if matches!(
        kind,
        "allreduce" | "reduce" | "broadcast" | "sendrecv" | "alltoall"
    ) && input.count != output.count
    {
        return Err(format!(
            "{field}.buffers: input and output counts must match"
        ));
    }
    if kind == "alltoallv" {
        let mut order: Vec<_> = (0..ranks.len()).collect();
        order.sort_unstable_by_key(|&i| ranks[i]);
        let matrix = &mut row["counts"];
        for (key, buffer) in [("send", input), ("recv", output)] {
            let rows = matrix[key].as_array().unwrap();
            if rows.len() != ranks.len()
                || rows
                    .iter()
                    .any(|r| r.as_array().unwrap().len() != ranks.len())
            {
                return Err(format!(
                    "{field}.counts.{key}: expected a {size} by {size} matrix"
                ));
            }
            for row in rows {
                let total: u128 = row
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| natural(v) as u128)
                    .sum();
                if total > buffer.count as u128 {
                    return Err(format!(
                        "{field}.counts.{key}: a rank's total exceeds its buffer capacity {}",
                        buffer.count
                    ));
                }
            }
            matrix[key] = json!(order
                .iter()
                .map(|&i| order.iter().map(|&j| &rows[i][j]).collect::<Vec<_>>())
                .collect::<Vec<_>>());
        }
        matrix["offsets"] = json!(true);
        for i in 0..ranks.len() {
            for j in 0..ranks.len() {
                if matrix["send"][i][j] != matrix["recv"][j][i] {
                    return Err(format!(
                        "{field}.counts: rank pair {i}->{j} has mismatched send and receive counts"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn check_limits(
    limits: &mut Value,
    hardware: &Value,
    capacity: &Value,
    ranks: &[usize],
    buffers: &BTreeMap<String, Buffer>,
    field: &str,
) -> Result<(), String> {
    for (group, kinds) in resource_limits(limits) {
        for (kind, limit) in kinds.as_object().unwrap() {
            let name = format!("{field}.{group}.{kind}");
            let available = capacity[&group][kind]
                .as_u64()
                .ok_or_else(|| format!("{name}: capability is not declared in the profile"))?;
            if natural(limit) > available {
                return Err(format!("{name}: exceeds profile capacity {available}"));
            }
        }
    }
    let resources = &hardware["resources"];
    if let Some(scratch) = resources["memory"]["scratch_bytes_per_rank"].as_u64() {
        if limits["scratch_bytes_per_rank"]
            .as_u64()
            .unwrap_or_default()
            > scratch
        {
            return Err(format!(
                "{field}.scratch_bytes_per_rank: exceeds profile capacity {scratch}"
            ));
        }
    }
    if limits["zero_copy"] == true && resources["transport"]["zero_copy"] == false {
        return Err(format!(
            "{field}.zero_copy: profile cannot provide zero copy"
        ));
    }
    if let Some(transport) = limits.get_mut("transport").and_then(Value::as_object_mut) {
        for (key, values) in transport {
            let available = resources["transport"][key].as_array().unwrap();
            let extra: Vec<_> = values
                .as_array()
                .unwrap()
                .iter()
                .filter(|v| !available.contains(v))
                .collect();
            if !extra.is_empty() {
                return Err(format!(
                    "{field}.transport.{key}: profile does not support {extra:?}"
                ));
            }
            sort_names(values);
        }
    }
    if let Some(values) = limits
        .get_mut("chunks_per_rank")
        .and_then(Value::as_array_mut)
    {
        for v in values.iter() {
            let n = natural(v);
            let stride = 16_u128 * n as u128;
            if !n.is_multiple_of(ranks.len() as u64)
                || buffers.is_empty()
                || buffers
                    .values()
                    .any(|buffer| !(buffer.bytes() as u128).is_multiple_of(stride))
            {
                return Err(format!("{field}.chunks_per_rank: {n} must be a group multiple and split buffers into 16-byte aligned chunks"));
            }
        }
        values.sort_unstable_by_key(natural);
    }
    Ok(())
}

fn check_routes(
    graph: &Graph,
    network: &Network,
    placement: &BTreeMap<usize, usize>,
) -> Result<(), String> {
    let Network::Fabric(fabric) = network else {
        return Ok(());
    };
    let mut edges = vec![Vec::new(); fabric.devices.len()];
    for link in &fabric.links {
        edges[link.src].push(link.dst);
    }
    let mut routes: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    let mut check = |id: &str, src, dst| {
        let a = fabric.device_for_rank(*placement.get(&src).unwrap_or(&src));
        let b = fabric.device_for_rank(*placement.get(&dst).unwrap_or(&dst));
        let reachable = routes.entry(a).or_insert_with(|| {
            let mut done = BTreeSet::from([a]);
            let mut queue = VecDeque::from([a]);
            while let Some(node) = queue.pop_front() {
                for &next in &edges[node] {
                    if done.insert(next) {
                        queue.push_back(next);
                    }
                }
            }
            done
        });
        if !reachable.contains(&b) {
            let op = id.split('/').next().unwrap();
            return Err(format!(
                "op.{op}.group: ranks {src}->{dst} are disconnected in the directed topology"
            ));
        }
        Ok(())
    };
    for transfer in &graph.transfers {
        check(&transfer.id, transfer.src.rank, transfer.dst.rank)?;
    }
    for reduction in &graph.reductions {
        for source in &reduction.sources {
            check(&reduction.id, source.rank, reduction.dst.rank)?;
        }
    }
    for op in graph.ops.iter().filter(|op| op.kind == "barrier") {
        for &rank in &op.ranks[1..] {
            check(&op.id, rank, op.ranks[0])?;
            check(&op.id, op.ranks[0], rank)?;
        }
    }
    Ok(())
}
