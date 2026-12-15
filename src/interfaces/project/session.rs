//! A project-bound tool session and its model-facing context.
use super::{
    decode,
    evaluate::VERIFY,
    runs::{Lookup, Run, VerifiedEdit},
};
use crate::{
    collective::{
        self,
        diagnosis::{DiagnosedRun, FindingKind},
        BoundTask,
    },
    interfaces::arguments::{self, Arguments},
    simulation::{analysis, Model, Network},
    tools::{
        output_files::Outputs,
        project_files::{self, Catalog},
    },
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{HashSet, VecDeque},
    io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Completion {
    model: String,
    exit_status: String,
    submission: String,
}

pub(super) struct Session {
    pub(super) catalog: Catalog,
    project: String,
    topology: Option<String>,
    pub(super) network: Arc<Network>,
    pub(super) task: Option<BoundTask>,
    pub(super) optimize: bool,
    pub(super) default_plan: Option<String>,
    pub(super) model: Model,
    pub(super) cache: PathBuf,
    pub(super) outputs: Outputs,
    pub(super) drafts: HashSet<String>,
    pub(super) runs: Vec<Run>,
    pub(super) verified_edits: VecDeque<VerifiedEdit>,
    pub(super) best_run_id: Option<usize>,
    pub(super) stagnant: usize,
    diagnostics: VecDeque<(String, Rc<DiagnosedRun>)>,
}

impl Session {
    pub(super) fn open(args: &[String]) -> crate::interfaces::Result<Self> {
        let options = Arguments::parse_project(
            args,
            &[
                "--task",
                "--topology",
                "--plan",
                "--network",
                "--model",
                "--cache-dir",
                "--output",
            ],
            &["--optimize"],
        )?;
        if !options.positional.is_empty() {
            return Err("project-tools expects named options".into());
        }
        let catalog = options.catalog()?;
        let task_name = options.value("--task");
        let optimize = options.has("--optimize");
        if optimize && task_name.is_none() {
            return Err("--optimize requires --task".into());
        }
        let default_plan = options.value("--plan");
        let external = options.value("--network");
        if task_name.is_some() && (default_plan.is_some() || external.is_some())
            || external.is_some() && options.has("--topology")
        {
            return Err("choose a named task and topology, or a manual plan workflow".into());
        }
        let task = task_name
            .map(|name| {
                BoundTask::open(
                    &catalog,
                    name,
                    options.value("--topology").unwrap_or_default(),
                )
            })
            .transpose()?;
        let topology = external.is_none().then(|| {
            task.as_ref().map_or_else(
                || options.value("--topology").unwrap_or("ring4"),
                |bound| bound.topology.as_str(),
            )
        });
        let network_file = match topology {
            Some(name) => catalog.topology_path(name)?,
            None => Path::new(external.unwrap()),
        };
        if let Some(plan) = default_plan {
            catalog.plan_path(plan)?;
        }
        let network = match &task {
            Some(task) => Arc::clone(&task.network),
            None => Arc::new(project_files::read_yaml::<Network>(network_file)?),
        };
        let protected: Vec<_> = [network_file]
            .into_iter()
            .chain(
                task.iter()
                    .flat_map(|bound| bound.files.iter().map(PathBuf::as_path)),
            )
            .chain(
                catalog
                    .topologies
                    .values()
                    .chain(catalog.plans.values())
                    .chain(catalog.tasks.values())
                    .chain(catalog.algorithms.values())
                    .map(PathBuf::as_path),
            )
            .collect();
        let outputs = Outputs::new(options.value("--output"), None, &protected)?;
        let project = options
            .value("--project")
            .or_else(|| {
                catalog
                    .config_dir
                    .file_name()
                    .and_then(|name| name.to_str())
            })
            .unwrap_or(project_files::DEFAULT_PROJECT)
            .to_owned();
        Ok(Self {
            catalog,
            project,
            topology: topology.map(str::to_owned),
            network,
            task,
            optimize,
            default_plan: default_plan.map(str::to_owned),
            model: arguments::model(options.value("--model"))?,
            cache: options
                .value("--cache-dir")
                .unwrap_or(collective::CACHE_DIR)
                .into(),
            outputs,
            drafts: HashSet::new(),
            runs: Vec::new(),
            verified_edits: VecDeque::new(),
            best_run_id: None,
            stagnant: 0,
            diagnostics: VecDeque::new(),
        })
    }

    pub(super) fn best_score(&self) -> Option<u64> {
        self.best_run_id.and_then(|id| self.runs[id - 1].makespan())
    }

    pub(super) fn verification_for(&self, id: &str) -> Option<&Value> {
        self.runs
            .iter()
            .find(|run| run.kind == "verify" && run.result["candidate_id"].as_str() == Some(id))
            .map(|run| &run.result)
    }

    pub(super) fn cache_diagnosis(&mut self, key: String, diagnosis: Rc<DiagnosedRun>) {
        self.diagnostics.retain(|(id, _)| id != &key);
        self.diagnostics.push_front((key, diagnosis));
        self.diagnostics.truncate(8);
    }

    pub(super) fn get_diagnosis(&mut self, key: &str) -> Option<Rc<DiagnosedRun>> {
        let index = self.diagnostics.iter().position(|(id, _)| id == key)?;
        let entry = self.diagnostics.remove(index)?;
        let result = Rc::clone(&entry.1);
        self.diagnostics.push_front(entry);
        Some(result)
    }

    pub(super) fn progress(&self) -> Value {
        let Some(id) = self.best_run_id else {
            return json!({"best_run_id": null, "targets": ["explore"]});
        };
        let run = &self.runs[id - 1].result;
        let active = run.pointer("/diagnosis/findings").and_then(Value::as_array);
        let targets: Vec<_> = active
            .into_iter()
            .flatten()
            .flat_map(|finding| [finding["id"].as_str(), finding["key"].as_str()])
            .flatten()
            .chain(std::iter::once("explore"))
            .collect();
        let findings = active.into_iter().flatten().take(3).collect::<Vec<_>>();
        let reference = run["reference_ns"].as_u64();
        let close = reference.is_some_and(|reference| {
            reference > 0
                && u128::from(run["makespan_ns"].as_u64().unwrap_or_default()) * 100
                    <= u128::from(reference) * 105
        });
        let attempted = self.stagnant >= 5
            && findings.len() == 3
            && findings.iter().all(|finding| {
                self.runs.iter().any(|trial| {
                    trial.result["parent_run_id"].as_u64() == Some(id as u64)
                        && (trial.result["target"] == finding["id"]
                            || trial.result["target"] == finding["key"])
                })
            });
        let stop = match (close, attempted) {
            (true, _) => Some("当前最优已在参考值的 1.05 倍以内"),
            (_, true) => Some("最近 5 次评估未刷新已验证最优，前三个发现均已尝试"),
            _ => None,
        };
        let next_findings: Vec<_> = if self.stagnant >= 3 {
            findings
                .iter()
                .filter_map(|finding| {
                    let id = finding["id"].as_str()?;
                    let kind = FindingKind::deserialize(&finding["kind"]).ok()?;
                    Some(format!("{id} {}", kind.title()))
                })
                .collect()
        } else {
            vec![]
        };
        json!({
            "best_run_id": id, "makespan_ns": run["makespan_ns"], "ratio": run["bounds_ratio"],
            "stagnant": self.stagnant,
            "next_findings": next_findings,
            "targets": targets,
            "stop_reason": stop,
        })
    }

    pub(super) fn context(&self) -> Result<Value, String> {
        let shape = match self.network.as_ref() {
            Network::Dimensions(network) => {
                json!({"kind": "dimensions", "layout": network.topology, "npus_count": network.npus_count})
            }
            Network::Fabric(network) => {
                let mut shape = json!({"kind": "fabric", "device_count": network.devices.len(), "link_count": network.links.len()});
                if let Some(devices) = &network.rank_devices {
                    shape["rank_devices"] = json!(devices);
                }
                if let Some(nodes) = &network.device_nodes {
                    shape["device_nodes"] = json!(nodes);
                }
                if network.links.len() <= 32 && network.devices.len() <= 32 {
                    shape["devices"] = json!(network.devices);
                    shape["links"] = json!(network.links);
                }
                shape
            }
        };
        Ok(json!({
            "project": self.project,
            "topology": {"name": self.topology, "shape": shape},
            "op_costs": self.network.op_costs(),
            "task_spec": self.task.as_ref().map(|bound| &bound.task),
            "task_identity": self.task.as_ref().map(|bound| &bound.identity),
            "native_collectives": self.task.is_some(),
            "unchecked_constraints": self.task.as_ref().map(|bound| &bound.unchecked_constraints),
            "algorithm_names": self.catalog.algorithms.keys().collect::<Vec<_>>(),
            "plan_names": self.catalog.plans.keys().collect::<Vec<_>>(),
            "default_plan": self.default_plan,
            "tools": self.tools().map(|entry| entry.name).collect::<Vec<_>>(),
        }))
    }

    pub(super) fn finish(&mut self, input: &Value) -> Result<Value, String> {
        let done: Completion = decode(input)?;
        let best = if self.optimize {
            self.outputs
                .protect(&[])
                .map_err(|error| error.to_string())?;
            self.select_best()?
        } else {
            None
        };
        let selection = match &self.task {
            Some(task) => json!({"topology": self.topology, "task": task.name, "target": "sim"}),
            None => json!({"topology": self.topology, "plan": self.default_plan}),
        };
        let mut report = json!({
            "project": self.project, "model": done.model, "network": self.network,
            "configuration": selection, "exit_status": done.exit_status,
            "submission": done.submission, "runs": self.runs,
        });
        if self.optimize {
            report["best_candidate"] = json!(best);
        }
        if self.outputs.document.is_some() {
            self.outputs
                .write(&mut io::sink(), |writer| {
                    Ok(serde_json::to_writer_pretty(writer, &report)?)
                })
                .map_err(|error| error.to_string())?;
            Ok(if self.optimize {
                json!({"exit_status": done.exit_status, "best_candidate": best, "report_path": self.outputs.document})
            } else {
                Value::Null
            })
        } else {
            Ok(report)
        }
    }

    fn select_best(&mut self) -> Result<Option<Value>, String> {
        let mut candidates: Vec<_> = self
            .runs
            .iter()
            .enumerate()
            .filter_map(|(index, run)| {
                if run.result["data_race"] == true {
                    return None;
                }
                Some((
                    run.result["makespan_ns"].as_u64()?,
                    index,
                    run.candidate_id()?.to_owned(),
                ))
            })
            .collect();
        candidates.sort_unstable();
        let mut checked_ids = HashSet::new();
        for (makespan_ns, index, id) in &candidates {
            if !checked_ids.insert(id) {
                continue;
            }
            let score_run_id = index + 1;
            let result = if let Some(checked) = self.verification_for(id) {
                checked.clone()
            } else {
                let checked = match collective::verify_candidate(id, &self.cache, self.model) {
                    Ok(checked) => json!(checked),
                    Err(issue) => {
                        json!({"candidate_id": id, "data_check": "error", "issue": issue})
                    }
                };
                self.record(VERIFY.name, json!({"run_id": score_run_id}), checked)
            };
            if result["data_check"] == "sampled_match" {
                let run = self.lookup(Lookup {
                    run_id: score_run_id,
                })?;
                let evaluation = &run.result["evaluation"];
                let (source, program) = collective::candidate_artifacts(id, &self.cache)?;
                let sync_sensitivity = collective::diagnosis::bounds::uniform_link(&self.network)
                    .filter(|&(_, latency)| latency >= 1.0)
                    .map(|(_, latency)| {
                        let latency = latency.round() as u64;
                        let candidate = collective::Candidate::load(id, &self.cache)?;
                        let time = analysis::whatif(
                            &self.network,
                            &candidate.plan,
                            self.model,
                            1.0,
                            1.0,
                            latency,
                        )?;
                        Ok::<_, String>(json!({"sync_latency_ns": latency, "makespan_ns": time}))
                    })
                    .transpose()?;
                return Ok(Some(json!({
                    "candidate_id": id, "algorithm": evaluation["algorithm"],
                    "level": evaluation["level"],
                    "chunks_per_rank": evaluation["chunks_per_rank"], "model": self.model,
                    "makespan_ns": makespan_ns, "score_run_id": score_run_id,
                    "verification_run_id": result["run_id"], "data_check": result["data_check"],
                    "samples_checked": result["samples_checked"],
                    "bounds_ratio": run.result["bounds_ratio"],
                    "reference_ns": run.result["reference_ns"],
                    "first_finding": run.result["diagnosis"]["findings"].get(0),
                    "sync_sensitivity": sync_sensitivity,
                    "source_path": source, "program_path": program,
                })));
            }
        }
        Ok(None)
    }
}
