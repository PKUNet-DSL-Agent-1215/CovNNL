//! Assemble bottleneck findings and expose bounded views of a simulation.
pub mod bounds;
mod dependency;
pub(crate) mod plan_diff;
mod race;
mod views;
pub use self::views::{render_summary, whatif_view, ViewParams};

pub use self::race::RaceReport;
use self::{
    bounds::{scratch_rounds, Bounds},
    dependency::{Dataflow, ExcessWait, Operations},
};
use super::{contract::TaskSpec, SourceMap};
use crate::simulation::{
    analysis::{self, threadblock_prefix, Analysis, Sensitivity},
    topology::{OpCosts, Topology},
    Network, Plan, RunResult,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    cmp::Reverse,
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

struct Thresholds {
    contention: f64,
    hotspot_time: f64,
    hotspot_skew: f64,
    serialization: f64,
    dataflow: f64,
    used_links: f64,
    near_bound: f64,
    port_propagation: f64,
}

const THRESHOLDS: Thresholds = Thresholds {
    contention: 0.05,
    hotspot_time: 0.60,
    hotspot_skew: 1.50,
    serialization: 0.05,
    dataflow: 0.10,
    used_links: 0.50,
    near_bound: 1.05,
    port_propagation: 0.60,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingKind {
    Contention,
    LinkHotspot,
    OverSerialization,
    DataflowExcess,
    TopologyIdle,
    NearBound,
}

impl FindingKind {
    pub(crate) fn title(self) -> &'static str {
        &playbook()[&self].title
    }

    fn view(self) -> Option<&'static str> {
        match self {
            Self::Contention | Self::LinkHotspot | Self::TopologyIdle => Some("links"),
            Self::OverSerialization | Self::DataflowExcess => Some("dependencies"),
            Self::NearBound => None,
        }
    }
}

#[derive(Clone, Serialize)]
pub struct Finding {
    pub id: String,
    pub key: String,
    pub kind: FindingKind,
    pub saving_ns: u64,
    #[serde(rename = "where")]
    pub locations: Vec<Value>,
    pub detail: String,
}

impl Finding {
    fn new(kind: FindingKind, saving_ns: u64, detail: String, locations: Vec<Value>) -> Self {
        Self {
            id: String::new(),
            key: String::new(),
            kind,
            saving_ns,
            locations,
            detail,
        }
    }
}

#[derive(Clone, Copy, Default, Serialize)]
pub struct Metrics {
    pub contention_ns: u64,
    pub hotspot_busy_ns: u64,
    pub over_serialization_ns: u64,
    pub dataflow_excess_ns: u64,
    pub used_link_ratio: Option<f64>,
}

#[derive(Serialize)]
pub struct WaterfallPart {
    pub part: &'static str,
    pub ns: u64,
}

#[derive(Serialize)]
pub struct Diagnosis {
    pub schema: &'static str,
    pub op_costs: OpCosts,
    #[serde(flatten)]
    pub analysis: Analysis,
    pub bounds: Option<Bounds>,
    pub waterfall: Vec<WaterfallPart>,
    pub metrics: Metrics,
    pub sensitivity: Sensitivity,
    pub findings: Vec<Finding>,
    pub warnings: Vec<String>,
    pub dataflow: Option<Dataflow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub races: Option<RaceReport>,
    #[serde(skip)]
    scratch_assumption: Option<(u64, u64)>,
    #[serde(skip)]
    scope: AdviceScope,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AdviceScope {
    Ring,
    Clique,
    Fabric,
    Other,
}

impl From<&Network> for AdviceScope {
    fn from(network: &Network) -> Self {
        match network {
            Network::Dimensions(d) if d.topology == [Topology::Ring] => Self::Ring,
            Network::Dimensions(d) if d.topology == [Topology::FullyConnected] => Self::Clique,
            Network::Fabric(_) => Self::Fabric,
            _ => Self::Other,
        }
    }
}

/// Full report retained for detailed views. The summary is serialized independently.
pub struct DiagnosedRun {
    pub report: RunResult,
    pub summary: Diagnosis,
    pub(super) source_map: Arc<SourceMap>,
    pub(super) schedule: analysis::NoContention,
}

#[derive(Clone, Copy, Default, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct SourceLocation<'a> {
    line: Option<u32>,
    stage: Option<&'a str>,
}

impl<'a> SourceLocation<'a> {
    fn at(map: &'a SourceMap, id: &str) -> Self {
        source_at(map, id).map_or_else(Self::default, |(line, stage)| Self {
            line: *line,
            stage: stage.as_deref(),
        })
    }

    fn label(self) -> String {
        match (self.stage, self.line) {
            (Some(stage), Some(line)) => format!("（阶段 {stage}，第 {line} 行）"),
            (Some(stage), None) => format!("（阶段 {stage}）"),
            (None, Some(line)) => format!("（第 {line} 行）"),
            (None, None) => String::new(),
        }
    }
}

fn source_at<'a>(map: &'a SourceMap, id: &str) -> Option<&'a (Option<u32>, Option<String>)> {
    map.get(id).or_else(|| map.get(id.split_once('#')?.0))
}

impl DiagnosedRun {
    pub fn manual(report: RunResult, plan: &Plan) -> Result<Self, String> {
        Self::build(report, plan, None, Arc::default())
    }

    pub(crate) fn native(
        report: RunResult,
        plan: &Plan,
        source_map: Arc<SourceMap>,
    ) -> Result<Self, String> {
        let mut diagnosis = Self::build(report, plan, None, source_map)?;
        diagnosis.summary.races = Some(RaceReport::interval_verified());
        Ok(diagnosis)
    }

    fn build(
        report: RunResult,
        plan: &Plan,
        candidate: Option<(&TaskSpec, usize, &Operations)>,
        source_map: Arc<SourceMap>,
    ) -> Result<Self, String> {
        let schedule = analysis::no_contention_schedule(&report.network, plan)?;
        let analysis = analysis::analyze_scheduled(&report, &schedule)?;
        let (bounds, dataflow, races, chunk_bytes, scratch_assumption) = match candidate {
            Some((task, chunks, ops)) => {
                let bounds = Bounds::new(task, &report.network, chunks, report.makespan_ns);
                let accesses = dependency::ordered_accesses(ops, &report, &schedule);
                let dataflow = dependency::dataflow(&accesses, &schedule);
                let races = race::races(&accesses, &schedule, &source_map)?;
                let bytes = task.message_bytes / chunks as u64;
                let scratch = bounds.scratch_reference_ns.and_then(|_| {
                    Some((
                        task.max_scratch_bytes_per_rank? / bytes,
                        scratch_rounds(task, bytes)?,
                    ))
                });
                (
                    Some(bounds),
                    Some(dataflow),
                    Some(races),
                    Some(bytes),
                    scratch,
                )
            }
            None => (None, None, None, None, None),
        };
        let mut warnings = dataflow
            .as_ref()
            .map(|flow| flow.warnings.clone())
            .unwrap_or_default();
        let reference = bounds.as_ref().and_then(|b| b.reference_ns);
        let waterfall = waterfall(
            report.makespan_ns,
            analysis.no_contention_ns,
            reference.zip(dataflow.as_ref().map(|f| f.dataflow_ns)),
            &mut warnings,
        )?;
        let schedule_ns = analysis.no_contention_ns.min(report.makespan_ns);
        let flow_ns = dataflow
            .as_ref()
            .map_or(schedule_ns, |flow| flow.dataflow_ns.min(schedule_ns));
        let mut metrics = Metrics {
            contention_ns: report.makespan_ns - schedule_ns,
            over_serialization_ns: schedule_ns - flow_ns,
            dataflow_excess_ns: reference.map_or(0, |reference| flow_ns.saturating_sub(reference)),
            ..Metrics::default()
        };
        if let Some(links) = &analysis.links {
            metrics.hotspot_busy_ns = links.busiest.as_ref().map_or(0, |link| link.busy_ns);
            metrics.used_link_ratio =
                (links.available > 0).then(|| links.used as f64 / links.available as f64);
        }
        let scope = AdviceScope::from(&report.network);
        let findings = findings(
            &report,
            &analysis,
            &metrics,
            bounds.as_ref(),
            dataflow.as_ref(),
            chunk_bytes,
            &source_map,
        );
        let sensitivity = analysis::sensitivity(&report.network, plan, report.model)?;
        let op_costs = *report.network.op_costs();
        Ok(Self {
            report,
            source_map,
            schedule,
            summary: Diagnosis {
                schema: "covnnl.diagnosis.v1",
                op_costs,
                analysis,
                bounds,
                waterfall,
                metrics,
                sensitivity,
                findings,
                warnings,
                dataflow,
                races,
                scratch_assumption,
                scope,
            },
        })
    }
}

fn waterfall(
    makespan: u64,
    no_contention: u64,
    reference_flow: Option<(u64, u64)>,
    warnings: &mut Vec<String>,
) -> Result<Vec<WaterfallPart>, String> {
    let schedule = makespan.min(no_contention);
    if schedule < no_contention {
        warnings.push("无争用模型的计时为估计值，瀑布按实测总耗时封顶".into());
    }
    let contention = WaterfallPart {
        part: "contention",
        ns: makespan - schedule,
    };
    let mut parts = match reference_flow {
        Some((reference, flow)) => {
            if flow < reference {
                warnings.push("数据依赖耗时低于参考值，参考值的前提需要单独核对".into());
            }
            let effective_flow = flow.min(schedule);
            let baseline = reference.min(effective_flow);
            vec![
                WaterfallPart {
                    part: "reference",
                    ns: baseline,
                },
                WaterfallPart {
                    part: "dataflow_excess",
                    ns: effective_flow - baseline,
                },
                WaterfallPart {
                    part: "over_serialization",
                    ns: schedule - effective_flow,
                },
            ]
        }
        None => vec![WaterfallPart {
            part: "schedule",
            ns: schedule,
        }],
    };
    parts.push(contention);
    if parts.iter().map(|part| part.ns).sum::<u64>() != makespan {
        return Err("time waterfall does not add up to the makespan".into());
    }
    Ok(parts)
}

fn rank_findings(findings: &mut Vec<Finding>) {
    findings.sort_by_key(|finding| Reverse(finding.saving_ns));
    findings.truncate(5);
    let mut counts = BTreeMap::new();
    for finding in findings.iter() {
        *counts.entry(finding.kind).or_insert(0) += 1;
    }
    for (i, finding) in findings.iter_mut().enumerate() {
        finding.id = format!("F{}", i + 1);
        let name = json!(finding.kind);
        let name = name.as_str().expect("finding kinds serialize as names");
        finding.key = match finding
            .locations
            .first()
            .filter(|_| counts[&finding.kind] > 1)
        {
            Some(location) => {
                let position = location["src"]
                    .as_u64()
                    .zip(location["dst"].as_u64())
                    .map(|(src, dst)| format!("{src}->{dst}"))
                    .or_else(|| {
                        let prefix = threadblock_prefix(location["id"].as_str()?)?;
                        Some(prefix.trim_end_matches('/').to_owned())
                    });
                position.map_or_else(|| name.to_owned(), |position| format!("{name}:{position}"))
            }
            None => name.to_owned(),
        };
    }
}

fn findings(
    report: &RunResult,
    analysis: &Analysis,
    metrics: &Metrics,
    bounds: Option<&Bounds>,
    dataflow: Option<&Dataflow>,
    chunk_bytes: Option<u64>,
    source_map: &SourceMap,
) -> Vec<Finding> {
    use FindingKind::*;
    let span = report.makespan_ns as f64;
    let clears = |ns: u64, ratio| ns != 0 && ns as f64 >= ratio * span;
    let mut findings = Vec::new();
    if clears(metrics.contention_ns, THRESHOLDS.contention) {
        let mut links: Vec<_> = report
            .links
            .iter()
            .flatten()
            .filter(|l| l.queue_wait_ns != 0)
            .collect();
        links.sort_by_key(|l| Reverse(l.queue_wait_ns));
        let mut segments: Vec<_> = report
            .critical_path
            .iter()
            .zip(&analysis.segment_times)
            .filter(|(_, t)| t.queueing_ns > 0)
            .collect();
        segments.sort_by_key(|(_, t)| Reverse(t.queueing_ns));
        let locations = links
            .iter()
            .take(3)
            .map(|link| json!(link))
            .chain(segments.iter().take(3).map(|(seg, t)| {
                json!({
                    "id": seg.id, "src": seg.src, "dst": seg.dst, "queueing_ns": t.queueing_ns
                })
            }))
            .collect();
        let detail = links.first().map_or_else(
            || "空闲链路重排可缩短执行链".into(),
            |link| {
                format!(
                    "{}→{} 累计排队 {} ns",
                    link.src,
                    link.dst,
                    number(link.queue_wait_ns)
                )
            },
        );
        findings.push(Finding::new(
            Contention,
            metrics.contention_ns,
            detail,
            locations,
        ));
    }
    if let Some(links) = &analysis.links {
        let busy = metrics.hotspot_busy_ns;
        if clears(busy, THRESHOLDS.hotspot_time)
            && busy as f64 >= THRESHOLDS.hotspot_skew * links.mean_busy_ns as f64
        {
            let mut ranked: Vec<_> = report.links.iter().flatten().collect();
            ranked.sort_by_key(|link| Reverse(link.busy_ns));
            let mut locations: Vec<_> = ranked
                .iter()
                .take(3)
                .map(|link| {
                    json!({
                        "src": link.src, "dst": link.dst, "busy_ns": link.busy_ns,
                        "bytes": link.bytes, "chunks": chunk_bytes.map(|bytes| link.bytes / bytes)
                    })
                })
                .collect();
            locations.push(json!({"unused_count": links.unused_count}));
            let hotspot = ranked[0];
            findings.push(Finding::new(
                LinkHotspot,
                busy.saturating_sub(
                    links
                        .mean_busy_ns
                        .max(bounds.and_then(|b| b.bandwidth_ns).unwrap_or(0)),
                ),
                format!(
                    "{}→{} 占用 {} ns（{:.1}%），{} 条链路未用",
                    hotspot.src,
                    hotspot.dst,
                    number(busy),
                    percent(busy, report.makespan_ns),
                    links.unused_count
                ),
                locations,
            ));
        }
        let enumerable = matches!(&report.network, Network::Fabric(_))
            || matches!(&report.network, Network::Dimensions(d) if d.topology == [Topology::FullyConnected]);
        if enumerable
            && metrics
                .used_link_ratio
                .is_some_and(|ratio| ratio < THRESHOLDS.used_links)
        {
            findings.push(Finding::new(
                TopologyIdle,
                0,
                format!(
                    "已用 {}/{} 条链路，{} 条链路未用",
                    links.used, links.available, links.unused_count
                ),
                links
                    .unused
                    .iter()
                    .take(10)
                    .map(|&(src, dst)| json!({"src": src, "dst": dst}))
                    .collect(),
            ));
        }
    }
    if let Some(flow) = dataflow {
        if clears(metrics.over_serialization_ns, THRESHOLDS.serialization) {
            let detail = flow.excess_waits.first().map_or_else(
                || "调度关键路径长于数据依赖路径".into(),
                |wait| {
                    format!(
                        "{}（写 {}）{} 到 {}（写 {}）{} 多等 {} ns{}",
                        wait.previous_id,
                        wait.previous_destination_buffer,
                        SourceLocation::at(source_map, &wait.previous_id).label(),
                        wait.id,
                        wait.destination_buffer,
                        SourceLocation::at(source_map, &wait.id).label(),
                        number(wait.extra_ns),
                        if wait.shared_buffer {
                            "，两条指令访问同一缓冲区"
                        } else {
                            "，可并行访问缓冲区"
                        },
                    )
                },
            );
            findings.push(Finding::new(
                OverSerialization,
                metrics.over_serialization_ns,
                detail,
                flow.excess_waits
                    .iter()
                    .map(|wait| wait_location(wait, source_map))
                    .collect(),
            ));
        }
        if clears(metrics.dataflow_excess_ns, THRESHOLDS.dataflow) {
            let reference = bounds.and_then(|b| b.reference_ns).unwrap_or_default();
            let duration_by_source = dataflow_locations(flow, source_map);
            let label = duration_by_source
                .first()
                .map_or_else(String::new, |(loc, _)| loc.label());
            let mut locations =
                vec![json!({"dataflow_ns": flow.dataflow_ns, "reference_ns": reference})];
            locations.extend(duration_by_source.into_iter().map(
                |(loc, idle_ns)| json!({"stage": loc.stage, "line": loc.line, "idle_ns": idle_ns}),
            ));
            findings.push(Finding::new(
                DataflowExcess,
                metrics.dataflow_excess_ns,
                format!(
                    "数据依赖链 {} ns，参考值 {} ns{label}",
                    number(flow.dataflow_ns),
                    number(reference)
                ),
                locations,
            ));
        }
    }
    if bounds
        .and_then(|b| b.reference_ns)
        .is_some_and(|r| r > 0 && report.makespan_ns as f64 <= THRESHOLDS.near_bound * r as f64)
    {
        findings.push(Finding::new(
            NearBound,
            0,
            "总耗时已在参考值的 1.05 倍以内".into(),
            vec![],
        ));
    }
    rank_findings(&mut findings);
    findings
}

fn wait_location(wait: &ExcessWait, map: &SourceMap) -> Value {
    let current = SourceLocation::at(map, &wait.id);
    let previous = SourceLocation::at(map, &wait.previous_id);
    let mut location = json!(wait);
    location["line"] = json!(current.line);
    location["stage"] = json!(current.stage);
    location["previous_line"] = json!(previous.line);
    location["previous_stage"] = json!(previous.stage);
    location
}

fn dataflow_locations<'a>(flow: &Dataflow, map: &'a SourceMap) -> Vec<(SourceLocation<'a>, u64)> {
    let mut durations = BTreeMap::new();
    for step in &flow.critical_path {
        let location = SourceLocation::at(map, &step.id);
        if step.idle_ns > 0 && location != SourceLocation::default() {
            *durations.entry(location).or_insert(0) += step.idle_ns;
        }
    }
    let mut durations: Vec<_> = durations.into_iter().collect();
    durations.sort_by_key(|(_, ns)| Reverse(*ns));
    durations.truncate(5);
    durations
}

#[derive(Deserialize)]
struct Advice {
    title: String,
    actions: Vec<String>,
    port_fanout: Option<String>,
    #[serde(default)]
    ring: Vec<String>,
    #[serde(default)]
    fabric: Vec<String>,
}

fn playbook() -> &'static BTreeMap<FindingKind, Advice> {
    static PLAYBOOK: OnceLock<BTreeMap<FindingKind, Advice>> = OnceLock::new();
    PLAYBOOK.get_or_init(|| {
        serde_yaml_ng::from_str(include_str!("playbook.yaml"))
            .expect("the diagnosis playbook must match its finding kinds")
    })
}

pub fn number(value: u64) -> String {
    let s = value.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, digit) in s.bytes().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(char::from(digit));
    }
    out
}

fn percent(value: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        100.0 * value as f64 / total as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::{simulate, Model};

    #[test]
    fn waterfall_totals_are_preserved_even_with_analytical_rounding() {
        let mut warnings = Vec::new();
        let parts = waterfall(100, 90, Some((45, 65)), &mut warnings).unwrap();
        assert_eq!(
            parts.iter().map(|part| part.ns).collect::<Vec<_>>(),
            [45, 20, 25, 10]
        );
        let parts = waterfall(100, 102, None, &mut warnings).unwrap();
        assert_eq!(
            parts.iter().map(|part| part.ns).collect::<Vec<_>>(),
            [100, 0]
        );
        assert_eq!(warnings.len(), 1);
    }

    #[test]
    fn findings_are_ranked_by_potential_savings() {
        let mut input = [10, 30, 20]
            .map(|n| Finding::new(FindingKind::Contention, n, String::new(), vec![]))
            .to_vec();
        rank_findings(&mut input);
        assert_eq!(
            input
                .iter()
                .map(|f| (f.id.as_str(), f.saving_ns))
                .collect::<Vec<_>>(),
            [("F1", 30), ("F2", 20), ("F3", 10)]
        );
    }

    #[test]
    fn broadcast_summary_and_ops_page() {
        let network = serde_yaml_ng::from_str(include_str!(
            "../../../work/project/demo/topologies/ring4.yml"
        ))
        .unwrap();
        let plan = serde_json::from_str(include_str!(
            "../../../work/project/demo/plans/broadcast.json"
        ))
        .unwrap();
        let report = simulate(&network, &plan, Model::CongestionAware).unwrap();
        let diagnosis = DiagnosedRun::manual(report, &plan).unwrap();
        let parts = &diagnosis.summary.waterfall;
        assert_eq!(
            parts.iter().map(|p| (p.part, p.ns)).collect::<Vec<_>>(),
            [("schedule", 2106), ("contention", 953)]
        );
        let page = diagnosis
            .view(
                "ops",
                &ViewParams {
                    limit: Some(2),
                    ..ViewParams::default()
                },
            )
            .unwrap();
        assert_eq!(page["rows"].as_array().unwrap().len(), 2);
        assert_eq!(
            (page["total"].as_u64(), page["next_offset"].as_u64()),
            (Some(3), Some(2))
        );
        let text = render_summary(&diagnosis.summary, "#1 broadcast");
        assert!(text.lines().count() <= 25);
        assert!(text.contains("F1"));
    }
}
