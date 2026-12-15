//! Fold event batches into timings, and optionally write ordered JSON Lines.
use super::plan::{ExecutionTask, Plan};
use crate::tools::parallel_json::Encoder;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io::Write, thread::Scope};

// Numeric values and layout are shared with integrations/astra/bridge.hpp.
#[allow(dead_code)] // The native producer constructs these variants.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub(crate) enum EventKind {
    TaskStart,
    TaskFinish,
    LinkRequest,
    Enqueue,
    Dequeue,
    TxStart,
    TxEnd,
    HopArrival,
}
#[repr(C)]
pub(crate) struct EventRecord {
    pub time_ns: u64,
    pub task: usize,
    pub hop: u32,
    pub kind: EventKind,
    pub link_busy: bool,
    pub src: i32,
    pub dst: i32,
    pub queue_depth: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Hop {
    pub src: usize,
    pub dst: usize,
    pub enqueue_ns: u64,
    pub start_ns: u64,
    pub tx_end_ns: u64,
    pub arrival_ns: u64,
    pub queue_wait_ns: u64,
}

#[derive(Default)]
pub(crate) struct Timing {
    pub start: u64,
    pub finish: Option<u64>,
    pub hops: Vec<Hop>,
}

pub(crate) struct Collector {
    pub timings: Vec<Timing>,
    pub queue_peaks: BTreeMap<(usize, usize), usize>,
}

impl Collector {
    pub fn new(tasks: &[ExecutionTask]) -> Self {
        Self {
            timings: tasks
                .iter()
                .map(|t| Timing {
                    hops: Vec::with_capacity(t.route.hop_count),
                    ..Timing::default()
                })
                .collect(),
            queue_peaks: BTreeMap::new(),
        }
    }

    pub fn batch(
        &mut self,
        batch: &[EventRecord],
        mut on_record: impl FnMut(&EventRecord, &[Hop]),
    ) -> Result<(), String> {
        for r in batch {
            let timing = &mut self.timings[r.task];
            let time = r.time_ns;
            let index = r.hop as usize;
            match r.kind {
                EventKind::TaskStart => timing.start = time,
                EventKind::TaskFinish => timing.finish = Some(time),
                EventKind::LinkRequest => {
                    if index != timing.hops.len() {
                        return Err("out-of-order native hop request".into());
                    }
                    timing.hops.push(Hop {
                        src: r.src as usize,
                        dst: r.dst as usize,
                        enqueue_ns: time,
                        start_ns: 0,
                        tx_end_ns: 0,
                        arrival_ns: 0,
                        queue_wait_ns: 0,
                    });
                }
                EventKind::Enqueue => {
                    let h = &timing.hops[index];
                    let peak = self.queue_peaks.entry((h.src, h.dst)).or_default();
                    *peak = (*peak).max(r.queue_depth);
                }
                EventKind::Dequeue => {}
                EventKind::TxStart => {
                    let h = &mut timing.hops[index];
                    h.start_ns = time;
                    h.queue_wait_ns = time - h.enqueue_ns;
                }
                EventKind::TxEnd => timing.hops[index].tx_end_ns = time,
                EventKind::HopArrival => timing.hops[index].arrival_ns = time,
            }
            on_record(r, &timing.hops);
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct LogLine<'a> {
    seq: u64,
    time_ns: u64,
    event: EventKind,
    id: &'a str,
    src: usize,
    dst: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hop: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    queue_depth: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    link_busy: Option<bool>,
}

pub(crate) struct TraceWriter<'scope, 'env, 'out> {
    plan: &'env Plan,
    writer: &'out mut dyn Write,
    encoder: Encoder<'scope, 'env>,
    lines: Vec<LogLine<'env>>,
    sequence: u64,
}

impl<'scope, 'env, 'out> TraceWriter<'scope, 'env, 'out> {
    pub fn new(
        scope: &'scope Scope<'scope, 'env>,
        plan: &'env Plan,
        writer: &'out mut dyn Write,
    ) -> Self {
        Self {
            plan,
            writer,
            encoder: Encoder::new(scope),
            lines: Vec::new(),
            sequence: 0,
        }
    }

    pub fn reserve(&mut self, records: usize) {
        self.lines.reserve_exact(records);
    }

    pub fn record(&mut self, record: &EventRecord, hops: &[Hop]) {
        let (id, mut src, mut dst, bytes) = match self.plan.transfers.get(record.task) {
            Some(t) => (&t.id, t.src, t.dst, Some(t.bytes)),
            None => {
                let e = &self.plan.events[record.task - self.plan.transfers.len()];
                (&e.id, e.rank, e.rank, None)
            }
        };
        let hop = match record.kind {
            EventKind::TaskStart | EventKind::TaskFinish => None,
            _ => {
                let h = &hops[record.hop as usize];
                (src, dst) = (h.src, h.dst);
                Some(record.hop)
            }
        };
        let queue_depth = match record.kind {
            EventKind::TaskStart | EventKind::TaskFinish | EventKind::HopArrival => None,
            _ => Some(record.queue_depth),
        };
        self.lines.push(LogLine {
            seq: self.sequence,
            time_ns: record.time_ns,
            event: record.kind,
            id,
            src,
            dst,
            bytes,
            hop,
            queue_depth,
            link_busy: queue_depth.map(|_| record.link_busy),
        });
        self.sequence += 1;
    }

    pub fn submit(&mut self) -> Result<(), String> {
        let lines = std::mem::take(&mut self.lines);
        let writer = &mut self.writer;
        self.encoder.submit(
            move |out| {
                for line in lines {
                    serde_json::to_writer(&mut *out, &line)
                        .map_err(|e| format!("trace encode: {e}"))?;
                    out.push(b'\n');
                }
                Ok(())
            },
            &mut |bytes| flush_batch(writer, bytes),
        )
    }

    pub fn finish(&mut self) -> Result<(), String> {
        let writer = &mut self.writer;
        self.encoder.finish(&mut |bytes| flush_batch(writer, bytes))
    }
}

fn flush_batch(writer: &mut dyn Write, bytes: &[u8]) -> Result<(), String> {
    writer
        .write_all(bytes)
        .map_err(|e| format!("trace write: {e}"))?;
    writer.flush().map_err(|e| format!("trace flush: {e}"))
}

#[cfg(test)]
mod tests {
    use crate::{
        json,
        simulation::{
            simulate, simulate_summary, simulate_with_trace,
            tests::{broadcast, ring},
            Model, Plan,
        },
    };
    use serde_json::json;

    fn raw_events(bytes: &[u8]) -> Vec<serde_json::Value> {
        std::str::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[test]
    fn native_stream_preserves_fifo_order_and_whole_route_identity() {
        let mut log = vec![];
        let r =
            simulate_with_trace(&ring(), &broadcast(), Model::CongestionAware, &mut log).unwrap();
        let rows = raw_events(&log);
        assert_eq!(rows.len(), 24);
        for (n, e) in rows.iter().enumerate() {
            assert_eq!(e["seq"], n);
        }
        let rows_for_link = rows
            .iter()
            .filter(|e| e["hop"].is_number() && e["src"] == 0 && e["dst"] == 1);
        let transitions: Vec<_> = rows_for_link
            .map(|e| {
                (
                    e["time_ns"].as_u64().unwrap(),
                    e["id"].as_str().unwrap(),
                    e["event"].as_str().unwrap(),
                    e["queue_depth"].as_u64(),
                    e["link_busy"].as_bool(),
                )
            })
            .collect();
        assert_eq!(
            transitions,
            vec![
                (0, "to-1", "link_request", Some(0), Some(false)),
                (0, "to-1", "tx_start", Some(0), Some(true)),
                (0, "to-2", "link_request", Some(0), Some(true)),
                (0, "to-2", "enqueue", Some(1), Some(true)),
                (953, "to-1", "tx_end", Some(1), Some(false)),
                (953, "to-2", "dequeue", Some(0), Some(false)),
                (953, "to-2", "tx_start", Some(0), Some(true)),
                (1053, "to-1", "hop_arrival", None, None),
                (1906, "to-2", "tx_end", Some(0), Some(false)),
                (2006, "to-2", "hop_arrival", None, None),
            ]
        );
        let transfer: Vec<_> = rows
            .iter()
            .filter(|e| e["id"] == "to-2" && e["time_ns"].as_u64().unwrap() >= 2006)
            .map(|e| {
                (
                    e["time_ns"].as_u64().unwrap(),
                    e["event"].as_str().unwrap(),
                    e["hop"].as_u64(),
                )
            })
            .collect();
        assert_eq!(
            transfer,
            vec![
                (2006, "hop_arrival", Some(0)),
                (2006, "link_request", Some(1)),
                (2006, "tx_start", Some(1)),
                (2959, "tx_end", Some(1)),
                (3059, "hop_arrival", Some(1)),
                (3059, "task_finish", None)
            ]
        );
        assert_eq!(r.links.as_ref().unwrap()[0].peak_queue_depth, Some(1));
        assert_eq!(r.makespan_ns, 3059);
    }

    #[test]
    fn batches_preserve_same_tick_release_after_completion() {
        #[derive(Default)]
        struct Output {
            bytes: Vec<u8>,
            batches: usize,
        }
        impl std::io::Write for Output {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.bytes.extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                if self.batches == 0 {
                    let nested = simulate_summary(&ring(), &broadcast(), Model::CongestionAware);
                    assert!(nested.unwrap_err().contains("nested congestion-aware"));
                }
                self.batches += 1;
                Ok(())
            }
        }
        let net = serde_json::from_value(json!({"topology":["Ring"],"npus_count":[4],
            "bandwidth":[1000],"latency":[0]}))
        .unwrap();
        let transfer_count = 3600;
        let plan: Plan = serde_json::from_value(json!({"transfers":(0..transfer_count).map(|i|
            json!({"id":i.to_string(),"src":0,"dst":2,"bytes":1})).collect::<Vec<_>>()}))
        .unwrap();
        let mut log = Output::default();
        let r = simulate_with_trace(&net, &plan, Model::CongestionAware, &mut log).unwrap();
        let rows = raw_events(&log.bytes);
        assert!(rows.len() > 32 * 1024);
        assert_eq!(log.batches, rows.len().div_ceil(1024));
        assert!(rows
            .iter()
            .enumerate()
            .all(|(i, e)| e["seq"] == i && e["time_ns"] == 0));
        let end: Vec<_> = rows
            .iter()
            .filter(|e| {
                e["id"] == "0"
                    && (e["event"] == "task_finish" || e["hop"] == 1 && e["event"] == "tx_end")
            })
            .map(|e| &e["event"])
            .collect();
        assert_eq!(end, vec!["task_finish", "tx_end"]);
        assert_eq!(
            r.links.as_ref().unwrap()[0].peak_queue_depth,
            Some(transfer_count - 1)
        );
        assert_eq!(
            json::report(&r).unwrap(),
            serde_json::to_string(&r).unwrap()
        );
        let mut plan_json = Vec::new();
        json::write_plan(&plan, &mut plan_json).unwrap();
        assert_eq!(plan_json, serde_json::to_vec(&plan).unwrap());
        let compact = simulate_summary(&net, &plan, Model::CongestionAware).unwrap();
        assert_eq!(
            (compact.makespan_ns, compact.transfer_count),
            (0, transfer_count)
        );
    }

    #[test]
    fn invalid_dags_emit_no_records_and_failed_writes_leave_engine_reusable() {
        use std::io::{self, Write};
        struct Broken;
        impl Write for Broken {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut plan = broadcast();
        plan.transfers[1].after = vec!["to-2".into()];
        let mut log = vec![];
        assert!(
            simulate_with_trace(&ring(), &plan, Model::CongestionAware, &mut log)
                .unwrap_err()
                .contains("cycle")
        );
        assert!(log.is_empty());
        assert!(
            simulate_with_trace(&ring(), &broadcast(), Model::CongestionAware, &mut Broken)
                .unwrap_err()
                .contains("trace")
        );
        let r =
            simulate_with_trace(&ring(), &broadcast(), Model::CongestionUnaware, &mut log).unwrap();
        let rows = raw_events(&log);
        assert_eq!(rows.len(), 6);
        assert!(rows
            .iter()
            .all(|e| e.get("hop").is_none() && e.get("queue_depth").is_none()));
        assert_eq!(
            simulate_summary(&ring(), &broadcast(), Model::CongestionUnaware)
                .unwrap()
                .makespan_ns,
            r.makespan_ns
        );
        assert_eq!(
            simulate(&ring(), &broadcast(), Model::CongestionAware)
                .unwrap()
                .makespan_ns,
            3059
        );
    }
}
