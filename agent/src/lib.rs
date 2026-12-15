//! Model-guided search over a caller-owned collective search session.
//! The kernel owns validation, scoring and storage. Only the client performs I/O with a model.
#![forbid(unsafe_code)]

mod client;
mod cold_start;
mod config;
mod prompt;
mod workflow;

pub use config::Config;
pub use workflow::{Report, run};

use serde::Serialize;
use serde_json::Value;

/// Verified data available to one island. Only the summary goes into stage reports.
#[derive(Clone, Serialize)]
pub struct Plan {
    pub candidate_id: String,
    pub structure_id: String,
    pub plan_fingerprint: String,
    pub origin: String,
    pub makespan_ns: u64,
    pub point: Value,
    #[serde(skip)]
    pub source: String,
    #[serde(skip)]
    pub profile: Value,
}

/// The kernel returns rejected proposals as attempts. Errors end the search.
pub struct Evaluation {
    pub attempt: Value,
    pub fresh: bool,
    pub archive: Vec<Plan>,
}

/// A session is used on the caller's thread. Model workers never access the kernel.
pub trait Search {
    fn context(&self) -> &Value;
    fn fallback_source(&self) -> Option<&str>;
    fn archive(&self) -> Vec<Plan>;
    fn local(&mut self) -> Result<(), String>;
    fn seed(&mut self, source: &str, origin: &str) -> Result<Value, String>;
    fn fork(&mut self, island: usize);
    fn propose(&mut self, island: usize, source: &str, origin: &str) -> Result<Evaluation, String>;
    fn exchange(&mut self);
}
