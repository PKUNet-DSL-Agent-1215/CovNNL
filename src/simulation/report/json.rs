//! Ordered JSON encoding shared by reports, plans, and trace exports.
use crate::simulation::{Network, Plan, RunResult};
use crate::tools::parallel_json::{Encoder, WORKERS};
use serde::Serialize;
use std::{
    io::Write,
    thread::{self, Scope},
};

const MAX_CHUNK_ITEMS: usize = 512;
const MAX_CHUNK_WEIGHT: usize = 2048;

struct JsonWriter<'scope, 'env, 'out> {
    writer: &'out mut dyn Write,
    encoder: Encoder<'scope, 'env>,
}

impl<'scope, 'env, 'out> JsonWriter<'scope, 'env, 'out> {
    fn new(scope: &'scope Scope<'scope, 'env>, writer: &'out mut dyn Write) -> Self {
        Self {
            writer,
            encoder: Encoder::new(scope),
        }
    }

    fn raw(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.writer
            .write_all(bytes)
            .map_err(|error| error.to_string())
    }

    fn value(&mut self, value: &(impl Serialize + ?Sized)) -> Result<(), String> {
        serde_json::to_writer(&mut self.writer, value).map_err(|error| error.to_string())
    }

    fn array<T: Serialize + Sync>(&mut self, items: &'env [T]) -> Result<(), String> {
        self.array_by(items, |_| 1)
    }

    fn array_by<T: Serialize + Sync>(
        &mut self,
        items: &'env [T],
        weight: impl Fn(&T) -> usize,
    ) -> Result<(), String> {
        if items.len() <= WORKERS && items.iter().map(&weight).sum::<usize>() <= MAX_CHUNK_WEIGHT {
            return self.value(items);
        }

        self.raw(b"[")?;
        let writer = &mut self.writer;
        let mut first = true;
        let mut commit = |bytes: &[u8]| -> Result<(), String> {
            if !first {
                writer.write_all(b",").map_err(|error| error.to_string())?;
            }
            first = false;
            // Each worker returns a nonempty JSON array. Combine their contents.
            writer
                .write_all(&bytes[1..bytes.len() - 1])
                .map_err(|error| error.to_string())
        };
        let limit = items.len().div_ceil(WORKERS * 2).clamp(32, MAX_CHUNK_ITEMS);
        let mut rest = items;
        while !rest.is_empty() {
            let mut cost = 0usize;
            let mut count = 0;
            for item in rest.iter().take(limit) {
                cost = cost.saturating_add(weight(item));
                count += 1;
                if cost >= MAX_CHUNK_WEIGHT {
                    break;
                }
            }
            let (chunk, remaining) = rest.split_at(count);
            self.encoder.submit(
                move |out| serde_json::to_writer(out, chunk).map_err(|error| error.to_string()),
                &mut commit,
            )?;
            rest = remaining;
        }
        self.encoder.finish(&mut commit)?;
        self.raw(b"]")
    }

    fn network(&mut self, network: &'env Network) -> Result<(), String> {
        match network {
            Network::Dimensions(dimensions) => self.value(dimensions),
            Network::Fabric(fabric) => {
                self.raw(br#"{"devices":"#)?;
                self.array(&fabric.devices)?;
                self.raw(br#","links":"#)?;
                self.array(&fabric.links)?;
                if let Some(ranks) = &fabric.rank_devices {
                    self.raw(br#","rank_devices":"#)?;
                    self.array(ranks)?;
                }
                if let Some(owners) = &fabric.device_nodes {
                    self.raw(br#","device_nodes":"#)?;
                    self.array(owners)?;
                }
                if let Some(nodes) = &fabric.nodes {
                    self.raw(br#","nodes":"#)?;
                    self.array(nodes)?;
                }
                if fabric.op_costs != Default::default() {
                    self.raw(br#","op_costs":"#)?;
                    self.value(&fabric.op_costs)?;
                }
                self.raw(b"}")
            }
        }
    }

    fn plan(&mut self, plan: &'env Plan) -> Result<(), String> {
        self.raw(br#"{"transfers":"#)?;
        self.array(&plan.transfers)?;
        if !plan.events.is_empty() {
            self.raw(br#","events":"#)?;
            self.array(&plan.events)?;
        }
        self.raw(b"}")
    }
}

/// Write the standard RunResult JSON in order, using up to 32 encoder threads.
pub fn write_report(result: &RunResult, writer: &mut dyn Write) -> Result<(), String> {
    write_report_with_field::<()>(result, None, writer)
}

pub(crate) fn write_report_with_field<T: Serialize>(
    result: &RunResult,
    field: Option<(&str, &T)>,
    writer: &mut dyn Write,
) -> Result<(), String> {
    thread::scope(|scope| {
        // Match the field order of RunResult's serde representation.
        let mut output = JsonWriter::new(scope, writer);
        output.raw(br#"{"model":"#)?;
        output.value(&result.model)?;
        output.raw(br#","network":"#)?;
        output.network(&result.network)?;
        output.raw(br#","rank_count":"#)?;
        output.value(&result.rank_count)?;
        output.raw(br#","makespan_ns":"#)?;
        output.value(&result.makespan_ns)?;
        output.raw(br#","payload_bytes":"#)?;
        output.value(&result.payload_bytes)?;
        output.raw(br#","transfers":"#)?;
        output.array_by(&result.transfers, |t| {
            1 + t.hops.as_ref().map_or(0, Vec::len)
        })?;
        output.raw(br#","events":"#)?;
        output.array(&result.events)?;
        output.raw(br#","links":"#)?;
        match &result.links {
            Some(links) => output.array(links)?,
            None => output.raw(b"null")?,
        }
        output.raw(br#","ranks":"#)?;
        output.array(&result.ranks)?;
        output.raw(br#","critical_path":"#)?;
        output.array(&result.critical_path)?;
        if let Some(traffic) = &result.cross_node_traffic {
            output.raw(br#","cross_node_traffic":"#)?;
            output.value(traffic)?;
        }
        if let Some((name, value)) = field {
            output.raw(b",")?;
            output.value(name)?;
            output.raw(b":")?;
            output.value(value)?;
        }
        output.raw(b"}")
    })
}

/// Return a complete report as UTF-8 JSON for callers that need a string.
pub fn report(result: &RunResult) -> Result<String, String> {
    let mut bytes = Vec::new();
    write_report(result, &mut bytes)?;
    String::from_utf8(bytes).map_err(|error| error.to_string())
}

/// Write a Plan as ordered JSON, including local events when present.
pub fn write_plan(plan: &Plan, writer: &mut dyn Write) -> Result<(), String> {
    thread::scope(|scope| JsonWriter::new(scope, writer).plan(plan))
}

pub(crate) fn perfetto(events: &[serde_json::Value]) -> Result<String, String> {
    let mut bytes = Vec::new();
    thread::scope(|scope| {
        let mut output = JsonWriter::new(scope, &mut bytes);
        output.raw(br#"{"displayTimeUnit":"ns","traceEvents":"#)?;
        output.array(events)?;
        output.raw(b"}")
    })?;
    String::from_utf8(bytes).map_err(|error| error.to_string())
}
