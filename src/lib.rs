//! Rust API for network simulation and collective algorithm evaluation.
pub mod collective;
pub mod interfaces;
pub mod search;
pub mod simulation;
pub mod tools;

pub use collective::task;
pub use interfaces::arguments as cli;
pub use simulation::{
    export, json, presets, simulate, simulate_summary, simulate_with_trace,
    topology::{self as network, Device, Dimensions, Edge, Fabric, Topology},
    CriticalSegment, EventTrace, Hop, LinkMetrics, LocalEvent, LocalKind, Model, Network, Plan,
    RankMetrics, RunResult, RunSummary, SimulationRequest, Transfer, TransferTrace,
};
pub use tools::project_files as config;
