//! Expand task operations into logical transfers and reductions before choosing a schedule.

use super::document::{natural, string, usize_at};
use crate::collective::contract::{element_bytes, Reducer};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub(super) type Adjacency = BTreeMap<String, Vec<String>>;

pub(super) fn order(
    graph: &Adjacency,
    nodes: impl IntoIterator<Item = impl AsRef<str>>,
    field: &str,
) -> Result<Vec<String>, String> {
    let mut pending = BTreeMap::new();
    let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut ready = VecDeque::new();
    for id in nodes {
        let (id, parents) = graph.get_key_value(id.as_ref()).expect("known dependency");
        pending.insert(id.as_str(), parents.len());
        if parents.is_empty() {
            ready.push_back(id.as_str());
        }
        for parent in parents {
            if !graph.contains_key(parent) {
                return Err(format!("{field}.{id}.after: unknown dependency {parent:?}"));
            }
            children.entry(parent).or_default().push(id);
        }
    }
    let mut ordered = Vec::new();
    while let Some(id) = ready.pop_front() {
        ordered.push(id.to_string());
        for child in children.get(id).into_iter().flatten() {
            let count = pending.get_mut(child).unwrap();
            *count -= 1;
            if *count == 0 {
                ready.push_back(child);
            }
        }
    }
    if ordered.len() != graph.len() {
        let id = pending.iter().find(|(_, n)| **n > 0).unwrap().0;
        return Err(format!("{field}.{id}.after: cyclic dependency"));
    }
    Ok(ordered)
}

pub(super) fn ancestors<'a>(graph: &'a Adjacency, id: &str) -> BTreeSet<&'a str> {
    let mut visited = BTreeSet::new();
    let mut pending = vec![id];
    while let Some(id) = pending.pop() {
        for parent in &graph[id] {
            if visited.insert(parent.as_str()) {
                pending.push(parent);
            }
        }
    }
    visited
}

#[derive(Clone, Deserialize)]
pub(super) struct Buffer {
    pub count: u64,
    pub dtype: String,
    #[serde(default)]
    pub offset: u64,
    pub tensor: Option<String>,
}

impl Buffer {
    pub fn bytes(&self) -> u64 {
        self.count * element_bytes(&self.dtype).unwrap()
    }

    fn region(&self, rank: usize, name: &str, begin: u64, count: u64) -> Region {
        Region {
            rank,
            tensor: self.tensor.as_deref().unwrap_or(name).to_string(),
            offset: self.offset + begin,
            count,
            dtype: self.dtype.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(super) struct Region {
    pub rank: usize,
    pub tensor: String,
    pub offset: u64,
    pub count: u64,
    pub dtype: String,
}

impl Region {
    pub fn bytes(&self) -> u64 {
        self.count * element_bytes(&self.dtype).unwrap()
    }
    fn end(&self) -> u64 {
        self.offset + self.count
    }
    fn location(&self) -> (usize, &str) {
        (self.rank, &self.tensor)
    }
    fn overlaps(&self, other: &Self) -> bool {
        self.location() == other.location()
            && self.offset < other.end()
            && other.offset < self.end()
    }
    fn contains(&self, other: &Self) -> bool {
        self.location() == other.location()
            && self.offset <= other.offset
            && self.end() >= other.end()
    }
}

#[derive(Serialize)]
pub(super) struct Transfer {
    pub id: String,
    pub src: Region,
    pub dst: Region,
    pub after: Vec<String>,
    #[serde(serialize_with = "transfer_reducer")]
    pub reduce: Option<Reducer>,
}

fn transfer_reducer<S: serde::Serializer>(
    value: &Option<Reducer>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(op) => op.serialize(serializer),
        None => serializer.serialize_str("none"),
    }
}

#[derive(Serialize)]
pub(super) struct Reduction {
    pub id: String,
    pub dst: Region,
    pub sources: Vec<Region>,
    pub op: Reducer,
    pub after: Vec<String>,
}

pub(super) struct Op {
    pub id: String,
    pub kind: String,
    pub ranks: Vec<usize>,
    pub after: Vec<String>,
    pub buffers: BTreeMap<String, Buffer>,
    pub row: Value,
}

impl Op {
    pub fn constraints(&self) -> &Value {
        &self.row["constraints"]
    }
}

#[derive(Default, Serialize)]
pub(super) struct Graph {
    #[serde(skip)]
    pub ops: Vec<Op>,
    pub transfers: Vec<Transfer>,
    pub reductions: Vec<Reduction>,
    pub after: Adjacency,
}

pub(super) fn expand(mut ops: Vec<Op>) -> Result<Graph, String> {
    let mut graph = Graph::default();
    for op in &mut ops {
        let (transfers, reductions) = if op.kind == "pattern" {
            pattern(op)?
        } else {
            expand_collective(op)?
        };
        let mut done = Vec::new();
        for (id, after) in transfers
            .iter()
            .map(|x| (&x.id, &x.after))
            .chain(reductions.iter().map(|x| (&x.id, &x.after)))
        {
            done.push(id.clone());
            graph.after.insert(id.clone(), after.clone());
        }
        graph.after.insert(
            op.id.clone(),
            if done.is_empty() {
                op.after.clone()
            } else {
                done
            },
        );
        graph.transfers.extend(transfers);
        graph.reductions.extend(reductions);
    }
    graph.ops = ops;
    graph.check_shared_buffers()?;
    Ok(graph)
}

type Expanded = (Vec<Transfer>, Vec<Reduction>);

fn expand_collective(op: &Op) -> Result<Expanded, String> {
    if op.kind == "barrier" {
        return Ok(Expanded::default());
    }
    let mut transfers = Vec::new();
    let mut reductions = Vec::new();
    let alias = op.row["in_place"] == true;
    let input_key = if alias { "buffer" } else { "input" };
    let output_key = if alias { "buffer" } else { "output" };
    let input = &op.buffers[input_key];
    let output = &op.buffers[output_key];
    let src_name = format!("{}/{input_key}", op.id);
    let dst_name = format!("{}/{output_key}", op.id);
    let source = |rank, offset, count| input.region(rank, &src_name, offset, count);
    let target = |rank, offset, count| output.region(rank, &dst_name, offset, count);
    let mut copy = |src, dst| {
        transfers.push(Transfer {
            id: format!("{}/t{}", op.id, transfers.len()),
            src,
            dst,
            after: op.after.clone(),
            reduce: None,
        })
    };
    let root = op.row["root"].as_u64().map(|r| r as usize);
    let group = op.ranks.as_slice();
    let destinations = root.as_ref().map(std::slice::from_ref).unwrap_or(group);
    let size = group.len() as u64;
    match op.kind.as_str() {
        "allreduce" | "reduce" | "reduce_scatter" => {
            let scattered = op.kind == "reduce_scatter";
            let shard = if scattered {
                input.count / size
            } else {
                input.count
            };
            let reducer: Reducer =
                serde_json::from_value(op.row["op"].clone()).map_err(|e| e.to_string())?;
            for (i, &rank) in destinations.iter().enumerate() {
                let start = if scattered { i as u64 * shard } else { 0 };
                reductions.push(Reduction {
                    id: format!("{}/r{}", op.id, reductions.len()),
                    dst: target(rank, if alias { start } else { 0 }, shard),
                    sources: group.iter().map(|&r| source(r, start, shard)).collect(),
                    op: reducer,
                    after: op.after.clone(),
                });
            }
        }
        "allgather" | "gather" => {
            let shard = output.count / size;
            for (i, &rank) in group.iter().enumerate() {
                let start = i as u64 * shard;
                for &dest in destinations {
                    copy(
                        source(rank, if alias { start } else { 0 }, shard),
                        target(dest, start, shard),
                    );
                }
            }
        }
        "scatter" => {
            let shard = input.count / size;
            for (i, &rank) in group.iter().enumerate() {
                let start = i as u64 * shard;
                copy(
                    source(root.unwrap(), start, shard),
                    target(rank, if alias { start } else { 0 }, shard),
                );
            }
        }
        "broadcast" => {
            for &rank in group {
                copy(
                    source(root.unwrap(), 0, input.count),
                    target(rank, 0, output.count),
                );
            }
        }
        "sendrecv" => copy(
            source(usize_at(&op.row["src"]), 0, input.count),
            target(usize_at(&op.row["dst"]), 0, output.count),
        ),
        "alltoall" => {
            let shard = input.count / size;
            for (i, &src) in group.iter().enumerate() {
                for (j, &dst) in group.iter().enumerate() {
                    copy(
                        source(src, j as u64 * shard, shard),
                        target(dst, i as u64 * shard, shard),
                    );
                }
            }
        }
        "alltoallv" => {
            let send = op.row["counts"]["send"].as_array().unwrap();
            let recv = op.row["counts"]["recv"].as_array().unwrap();
            let mut recv_offsets = vec![0; group.len()];
            for (i, &src) in group.iter().enumerate() {
                let mut begin = 0;
                for (j, &dst) in group.iter().enumerate() {
                    let count = natural(&send[i][j]);
                    if count != 0 {
                        copy(
                            source(src, begin, count),
                            target(dst, recv_offsets[j], count),
                        );
                    }
                    begin += count;
                    recv_offsets[j] += natural(&recv[j][i]);
                }
            }
        }
        _ => unreachable!("schema restricts collective kinds"),
    }
    Ok((transfers, reductions))
}

fn pattern(op: &mut Op) -> Result<Expanded, String> {
    let prefix = format!("op.{}", op.id);
    let banks = &op.buffers;
    let ranks = &op.ranks;
    let id = &op.id;
    let region = |target: &mut Value, tensor: &str, count, where_: &str| {
        let rank = usize_at(&target["rank"]);
        if !ranks.contains(&rank) {
            return Err(format!("{where_}.rank: {rank} is outside the group"));
        }
        let buffer = banks
            .get(tensor)
            .ok_or_else(|| format!("{where_}.tensor: unknown tensor {tensor:?}"))?;
        let offset = natural(
            target
                .as_object_mut()
                .unwrap()
                .entry("offset")
                .or_insert(json!(0)),
        );
        if count > buffer.count || offset > buffer.count - count {
            return Err(format!(
                "{where_}: slice exceeds {tensor}'s {} elements",
                buffer.count
            ));
        }
        Ok(buffer.region(rank, &format!("{id}/{tensor}"), offset, count))
    };
    let mut deps = Adjacency::new();
    let mut nodes = Vec::new();
    let mut register = |row: &mut Value, default, _field: &str| {
        let row = row.as_object_mut().unwrap();
        let id = string(row.entry("id").or_insert(Value::String(default))).to_owned();
        let parents = row
            .entry("after")
            .or_insert(json!([]))
            .as_array_mut()
            .unwrap();
        parents.sort_by(|a, b| string(a).cmp(string(b)));
        let parents: Vec<_> = parents.iter().map(|v| string(v).to_string()).collect();
        nodes.push(id.clone());
        Ok::<_, String>((id, parents))
    };
    let mut transfers = Vec::new();
    let mut reductions = Vec::new();
    for (i, row) in op.row["transfers"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        let path = format!("{prefix}.transfers[{i}]");
        let (id, after) = register(row, format!("t{i}"), &path)?;
        if deps.insert(id.clone(), after.clone()).is_some() {
            return Err(format!("{path}.id: duplicate pattern operation {id:?}"));
        }
        let tensor = string(&row["tensor"]).to_string();
        let count = natural(&row["count"]);
        let src = region(&mut row["src"], &tensor, count, &format!("{path}.src"))?;
        let dst = region(&mut row["dst"], &tensor, count, &format!("{path}.dst"))?;
        let reduce = row
            .as_object_mut()
            .unwrap()
            .entry("reduce")
            .or_insert(json!("none"));
        let reduce: Option<Reducer> = if *reduce == "none" {
            None
        } else {
            Some(serde_json::from_value(reduce.clone()).map_err(|e| e.to_string())?)
        };
        transfers.push(Transfer {
            id,
            src,
            dst,
            after,
            reduce,
        });
    }
    for (i, row) in op.row["reductions"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        let path = format!("{prefix}.reductions[{i}]");
        let (id, parents) = register(row, format!("r{i}"), &path)?;
        let first = row["sources"][0]["count"].clone();
        let target = &mut row["dst"];
        let count = natural(
            target
                .as_object_mut()
                .unwrap()
                .entry("count")
                .or_insert(first),
        );
        let tensor = string(&target["tensor"]).to_owned();
        let dst = region(target, &tensor, count, &format!("{path}.dst"))?;
        let mut after: BTreeSet<String> = parents.into_iter().collect();
        let mut sources = Vec::new();
        for (j, item) in row["sources"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            let field = format!("{path}.sources[{j}]");
            let tensor = string(&item["tensor"]).to_owned();
            let count = natural(&item["count"]);
            let mut src = region(item, &tensor, count, &field)?;
            if src.count != dst.count || src.dtype != dst.dtype {
                return Err(format!("{field}: expected the destination count and dtype"));
            }
            if src.rank != dst.rank {
                let arrivals: Vec<_> = transfers
                    .iter()
                    .filter(|t| {
                        t.dst.rank == dst.rank && t.reduce.is_none() && t.src.contains(&src)
                    })
                    .collect();
                let ordered: Vec<_> = arrivals
                    .iter()
                    .copied()
                    .filter(|t| after.contains(&t.id))
                    .collect();
                let matches = if ordered.is_empty() {
                    &arrivals
                } else {
                    &ordered
                };
                let [arrival] = matches.as_slice() else {
                    return Err(format!(
                        "{field}: expected one matching transfer into rank {}",
                        dst.rank
                    ));
                };
                after.insert(arrival.id.clone());
                let offset = arrival.dst.offset + (src.offset - arrival.src.offset);
                src = Region {
                    offset,
                    count,
                    ..arrival.dst.clone()
                };
            }
            sources.push(src);
        }
        let after: Vec<_> = after.into_iter().collect();
        if deps.insert(id.clone(), after.clone()).is_some() {
            return Err(format!("{path}.id: duplicate pattern operation {id:?}"));
        }
        row["after"] = json!(after);
        reductions.push(Reduction {
            id,
            dst,
            sources,
            after,
            op: serde_json::from_value(row["op"].clone()).map_err(|e| e.to_string())?,
        });
    }
    order(&deps, &nodes, &prefix)?;
    let mut writers: BTreeMap<_, Vec<(&str, &Region, bool)>> = BTreeMap::new();
    let accesses = transfers
        .iter()
        .map(|t| (t.id.as_str(), &t.dst, t.reduce.is_some()))
        .chain(reductions.iter().map(|r| {
            (
                r.id.as_str(),
                &r.dst,
                r.sources.iter().any(|x| x.contains(&r.dst)),
            )
        }));
    let upstream: BTreeMap<_, _> = nodes
        .iter()
        .map(|id| (id.as_str(), ancestors(&deps, id)))
        .collect();
    for (id, dst, accumulates) in accesses {
        let prior = writers.entry(dst.location()).or_default();
        for &(previous, old, old_accumulates) in prior.iter() {
            if dst.overlaps(old)
                && (dst != old
                    || !(accumulates && upstream[id].contains(previous)
                        || old_accumulates && upstream[previous].contains(id)))
            {
                return Err(format!(
                    "{prefix}.transfers: overlapping writers {previous:?} and {id:?} at rank {}",
                    dst.rank
                ));
            }
        }
        prior.push((id, dst, accumulates));
    }
    let scope = |ident: &mut String, after: &mut Vec<String>| {
        *ident = format!("{}/{ident}", op.id);
        *after = op
            .after
            .iter()
            .cloned()
            .chain(after.iter().map(|dep| format!("{}/{dep}", op.id)))
            .collect();
    };
    for t in &mut transfers {
        scope(&mut t.id, &mut t.after);
    }
    for r in &mut reductions {
        scope(&mut r.id, &mut r.after);
    }
    Ok((transfers, reductions))
}

impl Graph {
    fn check_shared_buffers(&self) -> Result<(), String> {
        let mut accesses: BTreeMap<&str, Vec<(&Region, bool)>> = BTreeMap::new();
        let owner = |id: &str| id.find('/').unwrap();
        for t in &self.transfers {
            accesses
                .entry(&t.id[..owner(&t.id)])
                .or_default()
                .extend([(&t.src, false), (&t.dst, true)]);
        }
        for r in &self.reductions {
            let spans = accesses.entry(&r.id[..owner(&r.id)]).or_default();
            spans.extend(r.sources.iter().map(|s| (s, false)));
            spans.push((&r.dst, true));
        }
        let parents = self
            .ops
            .iter()
            .map(|op| (op.id.clone(), op.after.clone()))
            .collect();
        let upstream: Vec<_> = self
            .ops
            .iter()
            .map(|op| ancestors(&parents, &op.id))
            .collect();
        for (i, op) in self.ops.iter().enumerate() {
            let mut spans: BTreeMap<_, Vec<(&Region, bool)>> = BTreeMap::new();
            for &(r, writes) in accesses.get(op.id.as_str()).into_iter().flatten() {
                if !r.tensor.contains('/') {
                    spans.entry(r.location()).or_default().push((r, writes));
                }
            }
            for (j, earlier) in self.ops[..i].iter().enumerate() {
                let ordered = upstream[i].contains(earlier.id.as_str())
                    || upstream[j].contains(op.id.as_str());
                for &(prior, writes) in accesses.get(earlier.id.as_str()).into_iter().flatten() {
                    for &(later, modifies) in spans.get(&prior.location()).into_iter().flatten() {
                        if prior.overlaps(later) {
                            if prior.dtype != later.dtype {
                                return Err(format!(
                                    "op.{}.buffers: shared tensor {:?} changes dtype",
                                    op.id, prior.tensor
                                ));
                            }
                            if !ordered && (writes || modifies) {
                                return Err(format!("op.{}.buffers: shared tensor {:?} needs an after dependency with {}", op.id, prior.tensor, earlier.id));
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
