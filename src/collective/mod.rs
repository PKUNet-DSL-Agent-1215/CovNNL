//! Bind tasks, compile and replay candidates, and run final verification.
mod compiler;
mod contract;
pub mod diagnosis;
mod ir;
pub(crate) mod schedule;
pub mod task;
pub(crate) mod transport;

use self::{
    compiler::{Cache, Compiled},
    contract::TaskSpec,
};
use crate::{
    simulation::{json::write_report_with_field, simulate, Model, Network, Plan, RunResult},
    tools::project_files::{load_source, Catalog},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

pub(crate) use self::compiler::Algorithm;
pub use self::compiler::CACHE_DIR;
pub use self::diagnosis::DiagnosedRun as CandidateAnalysis;
pub use self::ir::ResourceVerification;

pub(crate) type SourceMap = HashMap<String, (Option<u32>, Option<String>)>;

#[derive(Debug, Serialize)]
pub struct Verification {
    pub candidate_id: String,
    pub model: Model,
    pub data_check: &'static str,
    pub samples_checked: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elements_checked: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_method: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_verification: Option<ResourceVerification>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issue: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Evaluation {
    pub candidate_id: String,
    pub plan_fingerprint: String,
    pub ir_semantic_hash: String,
    pub projection_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_identity: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unchecked_constraints: Vec<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_verification: Option<ResourceVerification>,
    pub task: String,
    pub algorithm: String,
    pub level: AlgorithmLevel,
    pub topology: String,
    pub chunks_per_rank: usize,
    pub cache_hit: bool,
    pub data_check: &'static str,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AlgorithmLevel {
    Primitive,
}

/// Write a simulation report with the candidate metadata used by evaluation.
pub(crate) fn write_evaluation_report(
    result: &RunResult,
    evaluation: Option<&Evaluation>,
    writer: &mut dyn Write,
) -> Result<(), String> {
    write_report_with_field(result, evaluation.map(|info| ("evaluation", info)), writer)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CandidateInputs {
    task_name: String,
    algorithm_name: String,
    topology_name: String,
    task: Arc<TaskSpec>,
    chunks_per_rank: usize,
    network: Arc<Network>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_identity: Option<String>,
    native: Arc<ir::Contract>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    unchecked_constraints: Vec<serde_json::Value>,
    level: AlgorithmLevel,
}

pub struct Candidate {
    pub evaluation: Evaluation,
    pub network: Arc<Network>,
    pub plan: Plan,
    source_map: Arc<SourceMap>,
    program: ir::Program,
    certificate: ir::Certificate,
    pub input_files: Vec<PathBuf>,
}

/// Bind the inputs once for all candidates compared in the same session.
pub struct BoundTask {
    pub name: String,
    pub(crate) topology: String,
    pub task: Arc<TaskSpec>,
    pub network: Arc<Network>,
    pub(crate) identity: String,
    native: Arc<ir::Contract>,
    pub(crate) unchecked_constraints: Vec<serde_json::Value>,
    pub(crate) files: [PathBuf; 3],
}

impl BoundTask {
    pub fn open(catalog: &Catalog, name: &str, topology: &str) -> Result<Self, String> {
        let definition = task::definition(catalog, name, topology, false)?;
        Self::from_definition(name, definition)
    }

    pub(crate) fn from_definition(
        name: &str,
        definition: task::Definition,
    ) -> Result<Self, String> {
        let binding = definition
            .binding
            .ok_or_else(|| definition.unsupported.unwrap_or_default())?;
        let network = Arc::new(definition.network);
        Ok(Self {
            name: name.into(),
            topology: definition.topology_name,
            task: Arc::new(binding.task),
            network,
            identity: definition.task_identity,
            native: Arc::new(binding.native),
            unchecked_constraints: binding.unchecked_constraints,
            files: definition.files,
        })
    }

    pub(crate) fn algorithm_spec(&self) -> serde_json::Value {
        let mut value = serde_json::to_value(&*self.task).expect("serializable task");
        value["native"] =
            serde_json::to_value(&*self.native).expect("serializable native contract");
        value
    }

    pub(crate) fn seed_strategies(&self) -> Vec<schedule::Strategy> {
        use schedule::Strategy::{Direct, Reuse, Ring, Tree, TwoShot};
        let phases = &self.native.phases;
        if self.task.operation == "allreduce" {
            let first = &phases[0];
            let ranks = first.ranks.len() as u128;
            let inbox = self.task.message_bytes as u128 * (ranks - 1) / ranks;
            if first
                .scratch_bytes
                .is_some_and(|bytes| (bytes as u128) < inbox)
            {
                return vec![Ring];
            }
        }
        if phases
            .iter()
            .any(|phase| phase.reference.iter().any(|step| step.reduce.is_some()))
        {
            vec![Direct, Tree, Reuse, Ring, TwoShot]
        } else {
            vec![Direct, Tree]
        }
    }

    pub fn compile(
        &self,
        catalog: &Catalog,
        algorithm: &str,
        requested_chunks: Option<usize>,
        cache_dir: &Path,
    ) -> Result<Candidate, String> {
        let algorithm_file = catalog.algorithm_path(algorithm)?;
        let source = load_source(algorithm_file)?;
        self.compile_source(
            algorithm,
            algorithm_file,
            &source,
            requested_chunks,
            cache_dir,
        )
    }

    pub(crate) fn compile_source(
        &self,
        algorithm: &str,
        algorithm_file: &Path,
        algorithm_source: &str,
        requested_chunks: Option<usize>,
        cache_dir: &Path,
    ) -> Result<Candidate, String> {
        let chunks_per_rank = self.task.chunk_count(requested_chunks)?;
        let document = Algorithm::parse(algorithm_source).map_err(|(line, detail)| match line {
            Some(line) => format!("{algorithm}:{line}: {detail}"),
            None => detail,
        })?;
        let inputs = CandidateInputs {
            task_name: self.name.clone(),
            algorithm_name: algorithm.into(),
            topology_name: self.topology.clone(),
            task: Arc::clone(&self.task),
            chunks_per_rank,
            network: Arc::clone(&self.network),
            task_identity: Some(self.identity.clone()),
            native: self.native.clone(),
            unchecked_constraints: self.unchecked_constraints.clone(),
            level: AlgorithmLevel::Primitive,
        };
        let id = compiler::fingerprint(&inputs, &self.identity, algorithm_source)?;
        let cache = Cache::open(cache_dir, &id)?;
        let mut input_files = self.files.to_vec();
        input_files.push(algorithm_file.to_path_buf());
        input_files.extend(cache.files());
        let (lowered, cache_hit) = cache.compile(&inputs, document, algorithm_source)?;
        Candidate::new(inputs, lowered, id, cache_hit, input_files)
    }
}

impl Candidate {
    pub(crate) fn inspect_races(&self, _model: Model) -> Result<diagnosis::RaceReport, String> {
        Ok(diagnosis::RaceReport::interval_verified())
    }

    pub fn load(id: &str, cache_dir: &Path) -> Result<Self, String> {
        let cache = Cache::open(cache_dir, id)?;
        let (inputs, lowered) = cache.load()?;
        Self::new(inputs, lowered, id.into(), true, cache.files().into())
    }

    pub(crate) fn from_ir(bytes: &[u8], input_files: Vec<PathBuf>) -> Result<Self, String> {
        let (inputs, compiled) = Compiled::replay(bytes)?;
        let id = format!("{:x}", Sha256::digest(bytes));
        Self::new(inputs, compiled, id, false, input_files)
    }

    fn new(
        inputs: CandidateInputs,
        compiled: Compiled,
        candidate_id: String,
        cache_hit: bool,
        input_files: Vec<PathBuf>,
    ) -> Result<Self, String> {
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, &compiled.plan).map_err(|error| error.to_string())?;
        let fingerprint = format!("{:x}", hash.finalize());
        Ok(Self {
            evaluation: Evaluation {
                candidate_id,
                plan_fingerprint: fingerprint[..16].to_owned(),
                ir_semantic_hash: compiled.semantic_hash,
                projection_key: compiled.projection_key,
                task_identity: inputs.task_identity,
                unchecked_constraints: inputs.unchecked_constraints,
                resource_verification: Some(compiled.resource_verification),
                task: inputs.task_name,
                algorithm: inputs.algorithm_name,
                level: inputs.level,
                topology: inputs.topology_name,
                chunks_per_rank: inputs.chunks_per_rank,
                cache_hit,
                data_check: "not_run",
            },
            network: inputs.network,
            plan: compiled.plan,
            source_map: compiled.source_map,
            program: compiled.program,
            certificate: compiled.certificate,
            input_files,
        })
    }

    pub fn analyze(&self, model: Model) -> Result<CandidateAnalysis, String> {
        let result = simulate(&self.network, &self.plan, model)?;
        CandidateAnalysis::native(result, &self.plan, Arc::clone(&self.source_map))
    }

    pub(crate) fn write_ir(&self, writer: &mut dyn Write) -> Result<(), serde_json::Error> {
        #[derive(Serialize)]
        struct Document<'a> {
            #[serde(flatten)]
            program: &'a ir::Program,
            source_map: &'a SourceMap,
        }
        serde_json::to_writer(
            writer,
            &Document {
                program: &self.program,
                source_map: &self.source_map,
            },
        )
    }

    pub fn verify(&self, model: Model) -> Result<Verification, String> {
        if !self.evaluation.unchecked_constraints.is_empty() {
            return Err(
                "historical candidate has resource constraints outside the verification model"
                    .into(),
            );
        }
        let check = self.certificate;
        crate::simulation::simulate_summary(&self.network, &self.plan, model)?;
        Ok(Verification {
            candidate_id: self.evaluation.candidate_id.clone(),
            model,
            data_check: "sampled_match",
            samples_checked: check.samples,
            elements_checked: Some(check.elements),
            verification_method: Some("interval_provenance_and_integer_samples"),
            resource_verification: self.evaluation.resource_verification.clone(),
            issue: None,
        })
    }
}

pub fn analyze_candidate(
    id: &str,
    cache_dir: &Path,
    model: Model,
) -> Result<CandidateAnalysis, String> {
    Candidate::load(id, cache_dir)?.analyze(model)
}

/// Cache files reserved for a compiled candidate.
pub fn candidate_files(id: &str, cache_dir: &Path) -> Result<[PathBuf; 7], String> {
    Ok(Cache::open(cache_dir, id)?.files())
}

pub(crate) fn candidate_artifacts(
    id: &str,
    cache_dir: &Path,
) -> Result<(PathBuf, PathBuf), String> {
    let cache = Cache::open(cache_dir, id)?;
    Ok((cache.source_path(), cache.program_path()))
}

pub fn verify_candidate(id: &str, cache_dir: &Path, model: Model) -> Result<Verification, String> {
    Candidate::load(id, cache_dir)?.verify(model)
}
