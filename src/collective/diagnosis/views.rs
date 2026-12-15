//! Project the same diagnosed run into bounded JSON views or a text summary.
use super::{
    dataflow_locations, number, percent, playbook, wait_location, AdviceScope, DiagnosedRun,
    Diagnosis, FindingKind, SourceLocation,
};
use crate::simulation::{
    analysis::{self, threadblock_prefix, SegmentTime, WhatIf},
    Activity, Network, Plan,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    cmp::Reverse,
    collections::{BTreeSet, HashMap},
    fmt::Write,
};

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ViewParams {
    pub rank: Option<usize>,
    pub tb: Option<usize>,
    pub src: Option<usize>,
    pub dst: Option<usize>,
    pub id_prefix: Option<String>,
    pub from_ns: Option<u64>,
    pub to_ns: Option<u64>,
    pub kind: Option<String>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub latency_scale: Option<f64>,
    pub bandwidth_scale: Option<f64>,
    pub sync_latency_ns: Option<u64>,
}

impl ViewParams {
    pub fn whatif(&self) -> WhatIf {
        WhatIf {
            latency_scale: self.latency_scale.unwrap_or(1.0),
            bandwidth_scale: self.bandwidth_scale.unwrap_or(1.0),
            sync_latency_ns: self.sync_latency_ns.unwrap_or(0),
        }
    }

    fn page<T: Serialize>(&self, values: &[T]) -> Value {
        self.page_with(values, |page| json!(page))
    }

    fn page_with<T>(&self, values: &[T], encode: impl FnOnce(&[T]) -> Value) -> Value {
        let start = self.offset.min(values.len());
        let end = (start + self.limit.unwrap_or(10).clamp(1, 50)).min(values.len());
        json!({
            "rows": encode(&values[start..end]),
            "total": values.len(),
            "next_offset": (end < values.len()).then_some(end)
        })
    }
}

pub fn whatif_view(
    network: &Network,
    plan: &Plan,
    model: crate::simulation::Model,
    options: WhatIf,
) -> Result<Value, String> {
    let makespan_ns = options.run(network, plan, model)?;
    Ok(json!({
        "whatif": {
            "latency_scale": options.latency_scale, "bandwidth_scale": options.bandwidth_scale,
            "sync_latency_ns": options.sync_latency_ns, "makespan_ns": makespan_ns
        }
    }))
}

#[derive(Serialize)]
struct PathRow<'a> {
    prefix: &'a str,
    first_id: &'a str,
    last_id: &'a str,
    first_instruction: Option<usize>,
    last_instruction: Option<usize>,
    segments: usize,
    transfers: usize,
    sizes_bytes: BTreeSet<u64>,
    #[serde(flatten)]
    source: SourceLocation<'a>,
    sources: BTreeSet<SourceLocation<'a>>,
    #[serde(flatten)]
    timing: SegmentTime,
}

impl DiagnosedRun {
    pub fn view(&self, name: &str, params: &ViewParams) -> Result<Value, String> {
        match name {
            "summary" => serde_json::to_value(&self.summary).map_err(|error| error.to_string()),
            "path" => Ok(self.path(params)),
            "chains" => self.chains(params),
            "links" => self.links(params),
            "dependencies" => self.dependencies(),
            "races" => {
                let races = self.summary.races.as_ref().ok_or("竞争检查需要一个已编译的任务候选。")?;
                Ok(json!(races))
            }
            "whatif" => whatif_view(
                &self.report.network, &analysis::plan_from_report(&self.report),
                self.report.model, params.whatif(),
            ),
            "ops" => Ok(self.ops(params)),
            name => Err(format!("unknown view {name:?}; use summary, path, chains, links, dependencies, races, whatif, or ops")),
        }
    }

    fn dependencies(&self) -> Result<Value, String> {
        let flow = self
            .summary
            .dataflow
            .as_ref()
            .ok_or("dependencies requires a compiled Task candidate")?;
        let mut view = json!(flow);
        view["excess_waits"] = Value::Array(
            flow.excess_waits
                .iter()
                .map(|wait| wait_location(wait, &self.source_map))
                .collect(),
        );
        view["by_source"] = json!(dataflow_locations(flow, &self.source_map));
        Ok(view)
    }

    fn path(&self, params: &ViewParams) -> Value {
        let bytes: HashMap<_, _> = self
            .report
            .transfers
            .iter()
            .map(|t| (t.transfer.id.as_str(), t.transfer.bytes))
            .collect();
        let mut rows: Vec<PathRow<'_>> = Vec::new();
        for (segment, &timing) in self
            .report
            .critical_path
            .iter()
            .zip(&self.summary.analysis.segment_times)
        {
            let prefix = threadblock_prefix(&segment.id).unwrap_or(&segment.id);
            let instruction = segment
                .id
                .rsplit_once('/')
                .and_then(|(_, i)| i.parse().ok());
            let source = SourceLocation::at(&self.source_map, &segment.id);
            if rows.last().is_none_or(|row| row.prefix != prefix) {
                rows.push(PathRow {
                    prefix,
                    first_id: &segment.id,
                    last_id: &segment.id,
                    first_instruction: instruction,
                    last_instruction: instruction,
                    segments: 0,
                    transfers: 0,
                    sizes_bytes: BTreeSet::new(),
                    source,
                    sources: BTreeSet::new(),
                    timing: SegmentTime::default(),
                });
            }
            let row = rows.last_mut().expect("a segment has a path row");
            if source != SourceLocation::default() {
                row.sources.insert(source);
            }
            if let Some(&bytes) = bytes.get(segment.id.as_str()) {
                row.transfers += usize::from(row.segments == 0 || row.last_id != segment.id);
                row.sizes_bytes.insert(bytes);
            }
            row.last_id = &segment.id;
            row.last_instruction = instruction;
            row.segments += 1;
            row.timing += timing;
        }
        params.page(&rows)
    }

    fn chains(&self, params: &ViewParams) -> Result<Value, String> {
        match (params.rank, params.tb) {
            (None, None) => Ok(params.page(&self.summary.analysis.chains)),
            (Some(rank), Some(tb)) => {
                let prefix = format!("r{rank}/tb{tb}/");
                let mut ops: Vec<_> = self
                    .report
                    .activities()
                    .into_iter()
                    .filter(|op| op.id.starts_with(&prefix))
                    .collect();
                ops.sort_by_key(|op| op.id[prefix.len()..].parse::<usize>().unwrap_or(usize::MAX));
                Ok(self.op_rows(&ops, params))
            }
            _ => Err("chains needs both rank and tb".into()),
        }
    }

    fn links(&self, params: &ViewParams) -> Result<Value, String> {
        let summary = &self.summary.analysis.links;
        match (params.src, params.dst) {
            (None, None) => {
                let mut links: Vec<_> = self.report.links.iter().flatten().collect();
                links.sort_by_key(|link| Reverse(link.busy_ns));
                let mut page = params.page_with(&links, |page| {
                    Value::Array(
                        page.iter()
                            .map(|link| {
                                let mut row = json!(link);
                                if let Some((bandwidth, latency)) =
                                    self.link_capacity(link.src, link.dst, true)
                                {
                                    row["bandwidth_gib_s"] = json!(bandwidth);
                                    row["latency_ns"] = json!(latency);
                                }
                                row
                            })
                            .collect(),
                    )
                });
                page["summary"] = json!(summary);
                Ok(page)
            }
            (Some(src), Some(dst)) => {
                let mut rows: Vec<_> = self
                    .report
                    .transfers
                    .iter()
                    .flat_map(|t| t.hops.iter().flatten().map(move |hop| (&t.transfer, hop)))
                    .filter(|(_, hop)| hop.src == src && hop.dst == dst)
                    .collect();
                rows.sort_by_key(|(transfer, hop)| (hop.start_ns, transfer.id.as_str()));
                let mut page = params.page_with(&rows, |page| {
                    Value::Array(page.iter().map(|(transfer, hop)| {
                    json!({"id": transfer.id, "bytes": transfer.bytes, "hop": hop})
                }).collect())
                });
                page["link"] = self.link_capacity(src, dst, !rows.is_empty()).map_or(Value::Null, |(bandwidth, latency)| {
                    json!({"src": src, "dst": dst, "bandwidth_gib_s": bandwidth, "latency_ns": latency})
                });
                Ok(page)
            }
            _ => Err("links needs both src and dst".into()),
        }
    }

    fn link_capacity(&self, src: usize, dst: usize, has_traffic: bool) -> Option<(f64, f64)> {
        match &self.report.network {
            Network::Fabric(fabric) => fabric
                .links
                .iter()
                .find(|edge| edge.src == src && edge.dst == dst)
                .map(|edge| (edge.bandwidth, edge.latency)),
            Network::Dimensions(dimensions) if has_traffic && dimensions.topology.len() == 1 => {
                Some((dimensions.bandwidth[0], dimensions.latency[0]))
            }
            _ => None,
        }
    }

    fn ops(&self, params: &ViewParams) -> Value {
        let mut ops: Vec<_> = self
            .report
            .activities()
            .into_iter()
            .filter(|op| {
                params
                    .id_prefix
                    .as_ref()
                    .is_none_or(|prefix| op.id.starts_with(prefix))
                    && params.from_ns.is_none_or(|start| op.start_ns >= start)
                    && params.to_ns.is_none_or(|end| op.start_ns <= end)
                    && params.kind.as_ref().is_none_or(|kind| op.kind == kind)
            })
            .collect();
        ops.sort_by_key(|op| op.start_ns);
        self.op_rows(&ops, params)
    }

    fn op_rows(&self, ops: &[Activity<'_>], params: &ViewParams) -> Value {
        params.page_with(ops, |page| Value::Array(page.iter().map(|op| {
            let source = SourceLocation::at(&self.source_map, op.id);
            json!({
                "id": op.id, "kind": op.kind, "src": op.src, "dst": op.dst,
                "start_ns": op.start_ns, "finish_ns": op.finish_ns,
                "bytes": op.bytes, "queue_wait_ns": op.queue_wait_ns, "hops": op.hops, "after": op.after,
                "line": source.line, "stage": source.stage
            })
        }).collect()))
    }
}

pub fn render_summary(diagnosis: &Diagnosis, header: &str) -> String {
    let time = diagnosis.analysis.makespan_ns;
    let mut text = String::new();
    if let Some(races) = diagnosis.races.as_ref().filter(|races| races.total != 0) {
        let _ = writeln!(text, "{}", races.text());
    }
    if !header.is_empty() {
        let _ = writeln!(text, "{header}");
    }
    let costs = &diagnosis.op_costs;
    let port = costs.port_channel.map_or_else(
        || "关闭".to_owned(),
        |port| format!("发出开销 {} ns", port.issue_ns),
    );
    let _ = writeln!(
        text,
        "代价设置 · signal {} ns · PortChannel {port} · LL ×{}",
        costs.signal_ns, costs.ll_byte_factor
    );
    let _ = writeln!(text, "时间去向（合计 {} ns）", number(time));
    for part in &diagnosis.waterfall {
        let name = match part.part {
            "reference" => "参考值",
            "dataflow_excess" => "数据流超出",
            "over_serialization" => "多余串行依赖",
            "contention" => "链路争用",
            _ => "无争用调度",
        };
        let _ = writeln!(
            text,
            "  {name}  {} ns  {:.1}%",
            number(part.ns),
            percent(part.ns, time)
        );
    }
    if let Some(bounds) = &diagnosis.bounds {
        let bandwidth = bounds.bandwidth_ns.map_or_else(|| "—".into(), number);
        let ratio = bounds
            .ratio
            .map_or_else(|| "—".into(), |ratio| format!("{ratio:.2} 倍"));
        let _ = writeln!(text, "带宽下界 {bandwidth} ns · 当前为参考值的 {ratio}");
        if let Some((slots, uses)) = diagnosis.scratch_assumption {
            let _ = writeln!(text, "scratch 参考按 {slots} 槽位 × {uses} 轮及 1 次分发估算，假定归约输入先写入 scratch");
        }
    }
    let path = &diagnosis.analysis.critical_path;
    let _ = writeln!(
        text,
        "关键路径  传播 {:.1}% · 串行化 {:.1}% · 排队 {:.1}% · 本地 {:.1}% · {} 笔传输",
        percent(path.propagation_ns, time),
        percent(path.serialization_ns, time),
        percent(path.queueing_ns, time),
        percent(path.local_ns, time),
        path.transfers,
    );
    if path.transfer_ns > 0 {
        let _ = writeln!(text, "  未拆分传输耗时 {} ns", number(path.transfer_ns));
    }
    let changes = &diagnosis.sensitivity;
    let delta = |ns: u64| percent(ns, time) - if time == 0 { 0.0 } else { 100.0 };
    let _ = writeln!(
        text,
        "敏感度  α 置零 {:+.1}% · 带宽加倍 {:+.1}%",
        delta(changes.latency_zero_ns),
        delta(changes.bandwidth_x2_ns)
    );
    if let Some(time) = changes.port_issue_x2_ns {
        let _ = writeln!(text, "PortChannel 发出开销加倍后为 {} ns", number(time));
    }
    if costs.port_channel.is_some()
        && path.propagation_ns as f64 > time as f64 * super::THRESHOLDS.port_propagation
    {
        if let Some(tip) = &playbook()[&FindingKind::DataflowExcess].port_fanout {
            let _ = writeln!(text, "{tip}");
        }
    }
    if diagnosis.findings.is_empty() {
        let _ = writeln!(text, "未发现达到阈值的瓶颈");
    }
    let run_id = header
        .strip_prefix('#')
        .and_then(|s| s.split_whitespace().next())
        .and_then(|s| s.parse::<usize>().ok());
    for finding in diagnosis.findings.iter().take(3) {
        let advice = &playbook()[&finding.kind];
        let _ = writeln!(
            text,
            "{} {}（{}） ≤{} ns  {}",
            finding.id,
            finding.kind.title(),
            finding.key,
            number(finding.saving_ns),
            finding.detail
        );
        let actions = match diagnosis.scope {
            AdviceScope::Ring if !advice.ring.is_empty() => &advice.ring,
            AdviceScope::Fabric if !advice.fabric.is_empty() => &advice.fabric,
            _ => &advice.actions,
        };
        let actions = actions[..actions.len().min(2)].join(" · ");
        if let (Some(id), Some(view)) = (run_id, finding.kind.view()) {
            let _ = writeln!(
                text,
                "  {actions} · 细看 analyze {}",
                json!({"run_id": id, "view": view})
            );
        } else {
            let _ = writeln!(text, "  {actions}");
        }
    }
    for warning in &diagnosis.warnings {
        let _ = writeln!(text, "提示  {warning}");
    }
    text
}
