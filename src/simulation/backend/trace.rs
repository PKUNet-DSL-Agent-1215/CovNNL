//! Common operation and flow observations, with Chrome and Perfetto encoders.
use super::{Fidelity, FlowList, NetworkRun};
use crate::tools::output_files::write_atomic;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::Path,
};

pub fn write_trace(
    path: &Path,
    fidelity: Fidelity,
    list: &FlowList<'_>,
    run: &NetworkRun,
) -> Result<(), String> {
    let dependencies = list.dependencies();
    let mut records = Vec::with_capacity(list.tasks.len());
    for (id, task) in list.tasks.iter().enumerate() {
        let meta = list.metadata.get(id);
        let [start, end] = run.times[id];
        let row = &run.observations[id];
        let stable_id = list.id(id);
        let name = meta.and_then(|m| m.name.as_deref()).unwrap_or(&stable_id);
        let flow = task.bytes > 0;
        let kind = if flow { "flow" } else { "op" };
        let rank = task.route.src as usize;
        let branch = meta.and_then(|m| m.algorithm.as_deref()).map_or_else(
            || row.model_branch.clone(),
            |algorithm| format!("{}+{algorithm}", row.model_branch),
        );
        let mut record = json!({
            "id": stable_id, "kind": kind, "name": name, "rank": rank,
            "track": format!("rank {rank}"), "ts_start": start, "ts_end": end,
            "dep_ids": dependencies[id].iter().map(|&p| list.id(p)).collect::<Vec<_>>(),
            "fidelity": fidelity, "model_branch": branch, "plan_id": list.plan_id,
            "op_type": meta.and_then(|m| m.op_type.as_deref()),
            "flops": meta.and_then(|m| m.flops),
            "src": flow.then_some(task.route.src), "dst": flow.then_some(task.route.dst),
            "bytes": flow.then_some(task.bytes),
            "chunk_id": meta.and_then(|m| m.chunk_id), "channel": meta.and_then(|m| m.channel),
            "protocol": meta.and_then(|m| m.protocol.as_deref()),
            "bottleneck_link": row.bottleneck_link, "queue_depth": row.queue_depth,
            "congestion": row.congestion, "ideal_ns": row.ideal_ns,
            "acknowledgement_ns": row.acknowledgement_ns,
            "slowdown": row.ideal_ns.filter(|&ideal| ideal > 0)
                .map(|ideal| (end - start) as f64 / ideal as f64),
        });
        if let Some(path) = &row.packet_route {
            record["packet_route"] = json!(path);
            record["data_end_ns"] = json!(row.data_end_ns);
        }
        records.push(record);
    }
    let mut arrows = vec![(Vec::new(), Vec::new()); records.len()];
    let mut edge = 0u64;
    for (child, parents) in dependencies.iter().enumerate() {
        for &parent in parents {
            edge += 1;
            arrows[parent].0.push(edge);
            arrows[child].1.push(edge);
        }
    }
    write_atomic(path, true, |writer| {
        if path
            .extension()
            .is_some_and(|ext| ext == "json" || ext == "jsonl")
        {
            write_chrome(writer, &records, run, &arrows)?;
        } else {
            write_perfetto(writer, &records, run, &arrows)?;
        }
        Ok(())
    })
    .map_err(|err| format!("write network trace {}: {err}", path.display()))
}

type Arrows = (Vec<u64>, Vec<u64>);

fn write_chrome(
    writer: &mut dyn Write,
    records: &[Value],
    run: &NetworkRun,
    arrows: &[Arrows],
) -> Result<(), Box<dyn std::error::Error>> {
    writer.write_all(b"{\"displayTimeUnit\":\"ns\",\"traceEvents\":[")?;
    let mut first = true;
    let mut emit = |event: Value| -> Result<(), Box<dyn std::error::Error>> {
        if !first {
            writer.write_all(b",")?;
        }
        first = false;
        serde_json::to_writer(&mut *writer, &event)?;
        Ok(())
    };
    let mut ranks = BTreeMap::new();
    for (id, record) in records.iter().enumerate() {
        let rank = record["rank"].as_u64().unwrap();
        if ranks.insert(rank, ()).is_none() {
            emit(json!({"name":"thread_name","ph":"M","pid":1,"tid":rank,
                        "args":{"name":format!("rank {rank}")}}))?;
        }
        let [start, end] = run.times[id].map(|ns| ns as f64 / 1_000.0);
        if record["kind"] == "flow" {
            emit(json!({"name":record["name"],"cat":"flow","ph":"b","id":id,
                        "pid":1,"tid":rank,"ts":start,"args":record}))?;
            emit(json!({"name":record["name"],"cat":"flow","ph":"e","id":id,
                        "pid":1,"tid":rank,"ts":end}))?;
        } else {
            emit(json!({"name":record["name"],"cat":"op","ph":"X",
                        "pid":1,"tid":rank,"ts":start,"dur":end-start,"args":record}))?;
        }
        for &arrow in &arrows[id].0 {
            emit(json!({"name":"dependency","cat":"dep","ph":"s","id":arrow,
                        "pid":1,"tid":rank,"ts":end}))?;
        }
        for &arrow in &arrows[id].1 {
            emit(json!({"name":"dependency","cat":"dep","ph":"f","id":arrow,
                        "pid":1,"tid":rank,"ts":start,"bp":"e"}))?;
        }
        if let Some(depth) = record["queue_depth"].as_u64() {
            emit(
                json!({"name":format!("queue {}", record["bottleneck_link"]),"ph":"C",
                        "pid":1,"tid":rank,"ts":start,"args":{"depth":depth}}),
            )?;
        }
    }
    writer.write_all(b"]}\n")?;
    Ok(())
}

// TrackEvent uses a small subset of the public Perfetto trace schema.
// https://perfetto.dev/docs/reference/synthetic-track-event
#[derive(Default)]
struct Proto(Vec<u8>);

impl Proto {
    fn varint(&mut self, mut number: u64) {
        while number >= 128 {
            self.0.push((number as u8) | 0x80);
            number >>= 7;
        }
        self.0.push(number as u8);
    }

    fn uint(&mut self, field: u64, value: u64) {
        self.varint(field << 3);
        self.varint(value);
    }

    fn fixed(&mut self, field: u64, value: u64) {
        self.varint((field << 3) | 1);
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    fn bytes(&mut self, field: u64, bytes: &[u8]) {
        self.varint((field << 3) | 2);
        self.varint(bytes.len() as u64);
        self.0.extend_from_slice(bytes);
    }

    fn text(&mut self, field: u64, text: &str) {
        self.bytes(field, text.as_bytes());
    }

    fn packet(&self, writer: &mut dyn Write) -> io::Result<()> {
        let mut header = Self::default();
        header.varint((1 << 3) | 2);
        header.varint(self.0.len() as u64);
        writer.write_all(&header.0)?;
        writer.write_all(&self.0)
    }
}

fn track(
    writer: &mut dyn Write,
    id: u64,
    parent: Option<u64>,
    name: &str,
    counter: bool,
) -> io::Result<()> {
    let mut descriptor = Proto::default();
    descriptor.uint(1, id);
    descriptor.text(2, name);
    if let Some(parent) = parent {
        descriptor.uint(5, parent);
    }
    if counter {
        descriptor.bytes(8, &[]);
    }
    let mut packet = Proto::default();
    packet.bytes(60, &descriptor.0);
    packet.packet(writer)
}

fn event(
    writer: &mut dyn Write,
    ts: u64,
    track: u64,
    ty: u64,
    fields: impl FnOnce(&mut Proto),
) -> io::Result<()> {
    let mut event = Proto::default();
    event.uint(9, ty);
    event.uint(11, track);
    fields(&mut event);
    let mut packet = Proto::default();
    packet.uint(8, ts);
    packet.uint(10, 1);
    packet.bytes(11, &event.0);
    packet.packet(writer)
}

fn write_perfetto(
    writer: &mut dyn Write,
    records: &[Value],
    run: &NetworkRun,
    arrows: &[Arrows],
) -> io::Result<()> {
    // Non-overlapping slice lanes keep asynchronous work visible on the same rank.
    let mut ranks = BTreeMap::<u64, (u64, Vec<(u64, u64)>)>::new();
    let mut counters = BTreeMap::new();
    let mut next_track = 1;
    let mut order: Vec<_> = (0..records.len()).collect();
    order.sort_by_key(|&id| run.times[id]);
    let mut events = Vec::new();
    for id in order {
        let entry = &records[id];
        let rank = entry["rank"].as_u64().unwrap();
        let rank_track = match ranks.entry(rank) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let uuid = next_track;
                next_track += 1;
                track(writer, uuid, None, &format!("rank {rank}"), false)?;
                entry.insert((uuid, Vec::new()))
            }
        };
        let [start, end] = run.times[id];
        let lane = if let Some((lane, until)) =
            rank_track.1.iter_mut().find(|(_, until)| *until <= start)
        {
            *until = end;
            *lane
        } else {
            let uuid = next_track;
            next_track += 1;
            let index = rank_track.1.len();
            track(
                writer,
                uuid,
                Some(rank_track.0),
                &format!("lane {}", index + 1),
                false,
            )?;
            rank_track.1.push((uuid, end));
            uuid
        };
        if end > start {
            events.push((start, 2, id, lane));
            events.push((end, 0, id, lane));
        } else {
            events.push((start, 1, id, lane));
        }
        if entry["queue_depth"].is_u64() {
            let name = format!("queue {}", entry["bottleneck_link"]);
            let uuid = match counters.entry(name) {
                std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let uuid = next_track;
                    next_track += 1;
                    track(writer, uuid, None, entry.key(), true)?;
                    *entry.insert(uuid)
                }
            };
            events.push((start, 3, id, uuid));
        }
    }
    events.sort_unstable();
    for (time, phase, id, lane) in events {
        let entry = &records[id];
        match phase {
            0 => event(writer, time, lane, 2, |proto| {
                for &out in &arrows[id].0 {
                    proto.fixed(47, out);
                }
            })?,
            3 => event(writer, time, lane, 4, |proto| {
                proto.uint(30, entry["queue_depth"].as_u64().unwrap());
            })?,
            _ => event(
                writer,
                time,
                lane,
                if phase == 2 { 1 } else { 3 },
                |proto| {
                    proto.text(23, entry["name"].as_str().unwrap());
                    proto.text(22, entry["kind"].as_str().unwrap());
                    for (key, value) in entry.as_object().unwrap() {
                        let mut annotation = Proto::default();
                        annotation.text(10, key);
                        match value {
                            Value::String(text) => annotation.text(6, text),
                            Value::Bool(value) => annotation.uint(2, u64::from(*value)),
                            Value::Number(num) if num.is_u64() => {
                                annotation.uint(3, num.as_u64().unwrap())
                            }
                            Value::Number(num) => {
                                annotation.fixed(5, num.as_f64().unwrap().to_bits())
                            }
                            _ => annotation.text(6, &value.to_string()),
                        }
                        proto.bytes(4, &annotation.0);
                    }
                    for &input in &arrows[id].1 {
                        proto.fixed(48, input);
                    }
                    if phase == 1 {
                        for &out in &arrows[id].0 {
                            proto.fixed(47, out);
                        }
                    }
                },
            )?,
        }
    }
    Ok(())
}
