//! Rank distinct verified candidates and persist the fastest verified result.

use super::parameters::{digest, Point};
use crate::{simulation::Model, tools::output_files::write_atomic};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Winner {
    pub source: String,
    pub execution_source: String,
    pub origin: String,
    pub identity: String,
    pub structure_id: String,
    pub sketch_id: String,
    pub point: Point,
    pub makespan_ns: u64,
    pub receipt: Receipt,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Receipt {
    pub identity: String,
    pub source_sha256: String,
    pub execution_source_sha256: String,
    pub point: Point,
    pub makespan_ns: u64,
    pub candidate_id: String,
    pub plan_fingerprint: String,
    pub ir_semantic_hash: String,
    pub task_identity: Option<String>,
    pub projection_key: String,
    pub data_check: String,
    pub samples_checked: u64,
    pub elements_checked: Option<u64>,
    pub verification_method: String,
    pub resource_verification: Value,
    pub race_count: u64,
    pub profile: Value,
}

impl Receipt {
    pub fn key(&self) -> (String, String) {
        (self.plan_fingerprint.clone(), self.ir_semantic_hash.clone())
    }
}

#[derive(Clone)]
pub(super) struct Pool {
    pub limit: usize,
    pub ranked: Vec<Arc<Winner>>,
    pub structures: BTreeSet<String>,
    pub sketches: BTreeSet<String>,
    pub plans: BTreeSet<(String, String)>,
}

impl Pool {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            ranked: Vec::new(),
            structures: BTreeSet::new(),
            sketches: BTreeSet::new(),
            plans: BTreeSet::new(),
        }
    }

    pub fn add(&mut self, winner: Arc<Winner>) -> bool {
        self.structures.insert(winner.structure_id.clone());
        self.sketches.insert(winner.sketch_id.clone());
        let fresh = self.plans.insert(winner.receipt.key());
        self.ranked.push(winner);
        self.rank();
        fresh
    }

    pub fn merge(&mut self, other: &Self) {
        self.structures.extend(other.structures.iter().cloned());
        self.sketches.extend(other.sketches.iter().cloned());
        self.plans.extend(other.plans.iter().cloned());
        self.ranked.extend(other.ranked.iter().cloned());
        self.rank();
    }

    fn rank(&mut self) {
        self.ranked.sort_by_key(|result| result.makespan_ns);
        let mut structures = BTreeSet::new();
        let mut plans = BTreeSet::new();
        self.ranked.retain(|result| {
            if structures.contains(&result.structure_id) || plans.contains(&result.receipt.key()) {
                return false;
            }
            structures.insert(result.structure_id.clone());
            plans.insert(result.receipt.key());
            true
        });
        self.ranked.truncate(self.limit);
    }
}

pub(super) struct Store {
    pub directory: PathBuf,
    pub identity: String,
}

impl Store {
    pub fn new(root: &Path, task: &str, model: Model) -> Self {
        let identity = digest(&("verified-rust-search-v1", task, model));
        Self {
            directory: root.join(&identity),
            identity,
        }
    }

    pub fn winner_path(&self) -> PathBuf {
        self.directory.join("winner.json")
    }

    fn check(&self, winner: &Winner) -> Result<(), String> {
        use sha2::{Digest, Sha256};
        let proof = &winner.receipt;
        if winner.identity != self.identity
            || proof.identity != self.identity
            || proof.data_check != "sampled_match"
            || proof.samples_checked == 0
            || proof.race_count != 0
            || winner.makespan_ns != proof.makespan_ns
            || proof.point.chunks != winner.point.chunks
            || proof.point.params != winner.point.params
            || proof.source_sha256 != format!("{:x}", Sha256::digest(winner.source.as_bytes()))
            || proof.execution_source_sha256
                != format!("{:x}", Sha256::digest(winner.execution_source.as_bytes()))
        {
            return Err("saved winner does not match its verified receipt".into());
        }
        Ok(())
    }

    pub fn load(&self) -> Result<Option<Arc<Winner>>, String> {
        let file = match File::open(self.winner_path()) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.to_string()),
        };
        let winner =
            serde_json::from_reader(file).map_err(|error| format!("read saved winner: {error}"))?;
        self.check(&winner)?;
        Ok(Some(Arc::new(winner)))
    }

    pub fn consider(&self, winner: &Winner) -> Result<bool, String> {
        self.check(winner)?;
        fs::create_dir_all(&self.directory).map_err(|e| e.to_string())?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.directory.join(".lock"))
            .map_err(|e| e.to_string())?;
        lock.lock().map_err(|e| e.to_string())?;
        if self
            .load()?
            .is_some_and(|prior| prior.makespan_ns <= winner.makespan_ns)
        {
            return Ok(false);
        }
        write_atomic(&self.winner_path(), true, |writer| {
            Ok(serde_json::to_writer(writer, winner)?)
        })
        .map_err(|error| format!("save winner: {error}"))?;
        Ok(true)
    }
}
