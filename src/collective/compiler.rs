//! Compile candidate sources and persist validated collective IR.
use super::{ir, schedule::Template, CandidateInputs, SourceMap};
use crate::{
    simulation::{analysis::with_sync_latency, topology::EndpointSources, Plan},
    tools::output_files::write_atomic,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::{self, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub const CACHE_DIR: &str = ".cache/covnnl/compiled";

#[derive(Serialize)]
#[serde(untagged)]
enum Document {
    Template(Template),
    Ir(Box<ir::Program>),
}

#[derive(Serialize)]
#[serde(transparent)]
pub(crate) struct Algorithm(Document);

impl Algorithm {
    pub(crate) fn parse(source: &str) -> Result<Self, (Option<usize>, String)> {
        #[derive(Deserialize)]
        struct Header {
            format: String,
        }

        let header: Header = serde_json::from_str(source)
            .map_err(|error| issue("expected a JSON algorithm document", error))?;
        let document = match header.format.as_str() {
            "collective-schedule/v1" => serde_json::from_str(source).map(Document::Template),
            "collective-ir/v2" => serde_json::from_str(source).map(Document::Ir),
            format => {
                return Err((
                    None,
                    format!(
                        "unknown algorithm format {format:?}. Expected collective-schedule/v1 or collective-ir/v2"
                    ),
                ));
            }
        }
        .map_err(|error| issue(&header.format, error))?;
        Ok(Self(document))
    }

    fn lower(self, contract: &ir::Contract, chunks: usize) -> Result<ir::Program, String> {
        match self.0 {
            Document::Template(template) => template.lower(contract, chunks),
            Document::Ir(program) => Ok(*program),
        }
    }
}

fn issue(context: &str, error: serde_json::Error) -> (Option<usize>, String) {
    let line = (error.line() != 0).then_some(error.line());
    (line, format!("{context}: {error}"))
}

pub(super) struct Compiled {
    pub plan: Plan,
    pub source_map: Arc<SourceMap>,
    pub program: ir::Program,
    pub certificate: ir::Certificate,
    pub resource_verification: ir::ResourceVerification,
    pub semantic_hash: String,
    pub projection_key: String,
}

impl Compiled {
    pub(super) fn replay(bytes: &[u8]) -> Result<(CandidateInputs, Self), String> {
        let mut program: ir::Program = serde_json::from_slice(bytes)
            .map_err(|error| format!("invalid collective IR: {error}"))?;
        let ir::ReplayContract {
            mut inputs,
            endpoint_sources,
        } = program
            .contract
            .take()
            .ok_or("collective IR has no bound contract")?;
        let source_map = program.source_map.take().unwrap_or_default();
        if let Some(sources) = endpoint_sources {
            Arc::make_mut(&mut inputs.network).restore_endpoint_sources(sources)?;
        }
        inputs.task.chunk_count(Some(inputs.chunks_per_rank))?;
        let rank_count = inputs.network.rank_count()?;
        let ranks: std::collections::HashSet<_> = inputs.task.ranks.iter().copied().collect();
        if ranks.is_empty()
            || ranks.len() != inputs.task.ranks.len()
            || ranks.iter().any(|&r| r >= rank_count)
        {
            return Err("IR contract ranks lie outside its topology".into());
        }
        inputs.native.check_replay(rank_count)?;
        let compiled = Self::lower(program, &inputs, source_map)?;
        Ok((inputs, compiled))
    }

    fn lower(
        mut program: ir::Program,
        inputs: &CandidateInputs,
        source_map: SourceMap,
    ) -> Result<Self, String> {
        if source_map.values().any(|(line, _)| *line == Some(0)) {
            return Err("IR source locations require positive line numbers".into());
        }
        // The task loader supplies the binding for project candidates.
        program.contract = Some(ir::ReplayContract {
            inputs: inputs.clone(),
            endpoint_sources: inputs.network.endpoint_sources(),
        });
        program.source_map = None;
        let contract = &inputs.native;
        let (mut plan, certificate, resource_verification) = ir::lower(
            contract,
            &mut program,
            inputs.chunks_per_rank,
            inputs.network.op_costs(),
        )?;
        let sync_ns = inputs.network.op_costs().signal_ns.round() as u64;
        if sync_ns != 0 {
            plan = with_sync_latency(&plan, sync_ns);
        }
        let semantic_hash = digest(&(
            "collective-ir/v2-stages",
            program.schedules(),
            contract.semantics(),
        ))?;
        let projection_key = digest(&(
            "astra-collective-ir-v2-stages",
            &semantic_hash,
            &inputs.task_identity,
            &inputs.network,
            inputs.network.endpoint_sources(),
            inputs.chunks_per_rank,
        ))?;
        Ok(Self {
            plan,
            source_map: Arc::new(source_map),
            program,
            certificate,
            resource_verification,
            semantic_hash,
            projection_key,
        })
    }
}

fn digest(value: &impl Serialize) -> Result<String, String> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, value).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", hash.finalize()))
}

pub(super) fn fingerprint(
    inputs: &CandidateInputs,
    task_source: &str,
    algorithm_source: &str,
) -> Result<String, String> {
    let mut hash = Sha256::new();
    field(&mut hash, b"covnnl-collective-ir-v2-stages");
    field(&mut hash, b"rust-collective-schedule-v1");
    field(&mut hash, task_source.as_bytes());
    field(&mut hash, algorithm_source.as_bytes());
    serde_json::to_writer(&mut hash, inputs).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", hash.finalize()))
}

fn field(hash: &mut Sha256, data: &[u8]) {
    hash.update((data.len() as u64).to_be_bytes());
    hash.update(data);
}

const MANIFEST: &str = "request.json";
const ARTIFACT: &str = "collective-ir.json";
const SOURCE: &str = "algorithm.json";
const SOURCE_MAP: &str = "source_map.json";
const LOCK: &str = "compile.lock";
const MANIFEST_TEMP: &str = ".request.tmp";
const ARTIFACT_TEMP: &str = ".collective-ir.tmp";

#[derive(Deserialize, Serialize)]
struct Manifest<T> {
    artifact_hash: String,
    inputs: T,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint_sources: Option<EndpointSources>,
    source_map_hash: String,
}

pub(super) struct Cache<'a> {
    folder: PathBuf,
    id: &'a str,
}

impl<'a> Cache<'a> {
    pub fn open(root: &Path, id: &'a str) -> Result<Self, String> {
        if id.len() != 64 || !id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err("candidate_id must be a 64-character lowercase SHA-256 hex string".into());
        }
        Ok(Self {
            folder: root.join(id),
            id,
        })
    }

    pub fn files(&self) -> [PathBuf; 7] {
        [
            MANIFEST,
            ARTIFACT,
            SOURCE,
            SOURCE_MAP,
            LOCK,
            MANIFEST_TEMP,
            ARTIFACT_TEMP,
        ]
        .map(|name| self.folder.join(name))
    }

    fn read_source_map(&self, expected: &str) -> Result<SourceMap, String> {
        let bytes = self
            .read(SOURCE_MAP)?
            .ok_or_else(|| self.error("missing source_map.json"))?;
        if checksum(&bytes) != expected {
            return Err(self.error("source_map.json checksum mismatch"));
        }
        serde_json::from_slice(&bytes).map_err(|error| self.error(error))
    }

    pub fn source_path(&self) -> PathBuf {
        self.folder.join(SOURCE)
    }

    pub fn program_path(&self) -> PathBuf {
        self.folder.join(ARTIFACT)
    }

    fn retain_source(&self, source: &str) -> Result<(), String> {
        let path = self.source_path();
        if !path.is_file() {
            write_atomic(&path, true, |writer| {
                Ok(writer.write_all(source.as_bytes())?)
            })
            .map_err(|error| self.error(error))?;
        }
        Ok(())
    }

    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, String> {
        match fs::read(self.folder.join(name)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(self.error(error)),
        }
    }

    fn load_current(&self) -> Result<Option<(CandidateInputs, Compiled)>, String> {
        self.read(ARTIFACT)?
            .map(|bytes| self.load_entry(&bytes))
            .transpose()
    }

    pub fn load(&self) -> Result<(CandidateInputs, Compiled), String> {
        let compiled = self
            .load_current()?
            .ok_or_else(|| format!("candidate {} has no {ARTIFACT}", self.id))?;
        if !self.source_path().is_file() {
            return Err(self.error(format!("missing {SOURCE}")));
        }
        Ok(compiled)
    }

    pub fn compile(
        &self,
        inputs: &CandidateInputs,
        algorithm: Algorithm,
        source: &str,
    ) -> Result<(Compiled, bool), String> {
        let cached_plan = || -> Result<Option<Compiled>, String> {
            let Some((_, plan)) = self.load_current()? else {
                return Ok(None);
            };
            self.retain_source(source)?;
            Ok(Some(plan))
        };
        if let Some(plan) = cached_plan()? {
            return Ok((plan, true));
        }

        let _lock = self.lock().map_err(|error| self.error(error))?;
        // Another process may have compiled this candidate while we waited.
        if let Some(plan) = cached_plan()? {
            return Ok((plan, true));
        }
        let mut program = algorithm.lower(&inputs.native, inputs.chunks_per_rank)?;
        let source_map = program.source_map.take().unwrap_or_default();
        let plan = Compiled::lower(program, inputs, source_map)?;
        self.retain_source(source)?;
        self.publish(inputs, &plan.program, &plan.source_map)?;
        Ok((plan, false))
    }

    fn load_entry(&self, bytes: &[u8]) -> Result<(CandidateInputs, Compiled), String> {
        let manifest =
            fs::File::open(self.folder.join(MANIFEST)).map_err(|error| self.error(error))?;
        let manifest: Manifest<CandidateInputs> =
            serde_json::from_reader(BufReader::new(manifest)).map_err(|error| self.error(error))?;
        if checksum(bytes) != manifest.artifact_hash {
            return Err(self.error(format!("{ARTIFACT} checksum mismatch")));
        }
        let mut inputs = manifest.inputs;
        if let Some(sources) = manifest.endpoint_sources {
            Arc::make_mut(&mut inputs.network).restore_endpoint_sources(sources)?;
        }
        inputs.task.chunk_count(Some(inputs.chunks_per_rank))?;
        let source_map = self.read_source_map(&manifest.source_map_hash)?;
        let program = serde_json::from_slice(bytes).map_err(|error| self.error(error))?;
        let compiled = Compiled::lower(program, &inputs, source_map)?;
        Ok((inputs, compiled))
    }

    fn lock(&self) -> io::Result<fs::File> {
        fs::create_dir_all(&self.folder)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.folder.join(LOCK))?;
        lock.lock()?;
        Ok(lock)
    }

    fn publish(
        &self,
        inputs: &CandidateInputs,
        program: &ir::Program,
        source_map: &SourceMap,
    ) -> Result<(), String> {
        let artifact = serde_json::to_vec(program).map_err(|error| self.error(error))?;
        let positions = serde_json::to_vec(source_map).map_err(|error| self.error(error))?;
        let manifest = Manifest {
            artifact_hash: checksum(&artifact),
            inputs,
            endpoint_sources: inputs.network.endpoint_sources(),
            source_map_hash: checksum(&positions),
        };
        write_atomic(&self.folder.join(SOURCE_MAP), true, |writer| {
            Ok(writer.write_all(&positions)?)
        })
        .map_err(|error| self.error(error))?;
        let publish = || -> io::Result<()> {
            let request_path = self.folder.join(MANIFEST_TEMP);
            let mut writer = BufWriter::new(fs::File::create(&request_path)?);
            serde_json::to_writer(&mut writer, &manifest)?;
            writer.flush()?;
            fs::rename(request_path, self.folder.join(MANIFEST))?;
            let artifact_path = self.folder.join(ARTIFACT_TEMP);
            fs::write(&artifact_path, &artifact)?;
            // Commit only after the manifest and source map are visible.
            fs::rename(artifact_path, self.folder.join(ARTIFACT))
        };
        publish().map_err(|error| self.error(error))
    }

    fn error(&self, error: impl std::fmt::Display) -> String {
        format!("{}: {error}", self.folder.display())
    }
}

fn checksum(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}
