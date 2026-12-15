//! Load and run manual plans, compiled candidates, and final verification.
use super::{read_input, Result, USAGE};
use crate::{
    collective::{self, BoundTask, Candidate, Evaluation},
    interfaces::arguments::{self, Arguments},
    simulation::{
        backend::{
            simulate_network_with_packet, simulate_packet_with_bottlenecks, Fidelity, FlowProfile,
            PacketOptions,
        },
        simulate, simulate_summary, simulate_with_trace, CrossNodeTraffic, Model, Network, Plan,
        RunSummary, SimulationRequest,
    },
    tools::{
        output_files::{Outputs, TraceFile},
        project_files,
    },
};
use std::{
    io::Write,
    path::{Path, PathBuf},
};

const NETWORK_OPTIONS: &[&str] = &[
    "--network",
    "--flow-profile",
    "--packet-profile",
    "--trace-file",
];

fn simulate_to(
    (network, plan, model): (&Network, &Plan, Model),
    options: &Arguments<'_>,
    inputs: &[&Path],
    evaluation: Option<&Evaluation>,
    stdout: &mut dyn Write,
) -> Result<()> {
    let fidelity = options
        .value("--network")
        .map(str::parse::<Fidelity>)
        .transpose()?;
    let profile_path = options.value("--flow-profile").map(Path::new);
    let packet_path = options.value("--packet-profile").map(Path::new);
    if packet_path.is_some() && fidelity != Some(Fidelity::Packet) {
        return Err("--packet-profile requires --network packet".into());
    }
    if profile_path.is_some() && !matches!(fidelity, Some(Fidelity::Flow | Fidelity::Longest)) {
        return Err("--flow-profile requires --network flow or longest".into());
    }
    let structured_trace = options.value("--trace-file");
    let bottlenecks = options.has("--bottlenecks");
    if bottlenecks && fidelity != Some(Fidelity::Packet) {
        return Err("--bottlenecks requires --network packet".into());
    }
    if matches!(
        fidelity,
        Some(Fidelity::Longest | Fidelity::Flow | Fidelity::Packet)
    ) || structured_trace.is_some()
    {
        if options.has("--trace") || model != Model::CongestionAware {
            return Err("use --trace-file with the selected network backend".into());
        }
        let fidelity = fidelity.unwrap_or(Fidelity::Fifo);
        let mut protected = inputs.to_vec();
        protected.extend(profile_path);
        protected.extend(packet_path);
        let outputs = Outputs::new(options.value("--output"), structured_trace, &protected)?;
        let profile = profile_path
            .map(FlowProfile::load)
            .transpose()?
            .unwrap_or_default();
        let packet = packet_path
            .map(PacketOptions::load)
            .transpose()?
            .unwrap_or_default();
        let trace = outputs.trace.as_deref();
        let result = if bottlenecks {
            simulate_packet_with_bottlenecks(network, plan, &packet, trace)?
        } else {
            simulate_network_with_packet(network, plan, fidelity, &profile, &packet, trace)?
        };
        let payload_bytes = plan.transfers.iter().map(|flow| flow.bytes).sum::<u64>();
        let mut json = serde_json::json!({
            "fidelity": fidelity,
            "rank_count": network.rank_count()?,
            "makespan_ns": result.makespan_ns,
            "payload_bytes": payload_bytes,
            "transfer_count": plan.transfers.len(),
            "exposure": result.exposure,
        });
        if let Some(traffic) = CrossNodeTraffic::measure(network, plan, payload_bytes) {
            json["cross_node_traffic"] = serde_json::to_value(traffic)?;
        }
        if let Some(evaluation) = evaluation {
            json["evaluation"] = serde_json::to_value(evaluation)?;
        }
        if fidelity == Fidelity::Packet {
            result.packet_receipt(&mut json);
        }
        if !options.has("--summary") && result.out_of_domain.is_none() {
            let ids = plan
                .transfers
                .iter()
                .map(|op| &op.id)
                .chain(plan.events.iter().map(|op| &op.id));
            json["times"] = serde_json::to_value(
                ids.zip(result.times)
                    .collect::<std::collections::BTreeMap<_, _>>(),
            )?;
        }
        return outputs.write(stdout, |writer| Ok(serde_json::to_writer(writer, &json)?));
    }
    if fidelity == Some(Fidelity::Fifo) && model != Model::CongestionAware {
        return Err("--network fifo requires congestion_aware".into());
    }
    let outputs = Outputs::new(options.value("--output"), options.value("--trace"), inputs)?;
    let summary = options.has("--summary");
    if summary && outputs.trace.is_none() {
        let score = simulate_summary(network, plan, model)?;
        return outputs.write(stdout, |writer| write_summary(writer, &score, evaluation));
    }
    let report = match &outputs.trace {
        Some(path) => simulate_with_trace(network, plan, model, &mut TraceFile::new(path))?,
        None => simulate(network, plan, model)?,
    };
    outputs.write(stdout, |writer| {
        if summary {
            write_summary(writer, &RunSummary::from(&report), evaluation)?;
        } else {
            collective::write_evaluation_report(&report, evaluation, writer)?;
        }
        Ok(())
    })
}

fn write_summary(
    writer: &mut dyn Write,
    score: &RunSummary,
    evaluation: Option<&Evaluation>,
) -> Result<()> {
    #[derive(serde::Serialize)]
    struct Evaluated<'a> {
        #[serde(flatten)]
        score: &'a RunSummary,
        evaluation: &'a Evaluation,
    }
    if let Some(evaluation) = evaluation {
        serde_json::to_writer(writer, &Evaluated { score, evaluation })?;
    } else {
        serde_json::to_writer(writer, score)?;
    }
    Ok(())
}

pub(super) fn run(args: &[String], stdout: &mut dyn Write) -> Result<()> {
    let options = Arguments::parse_project(
        args,
        &[
            &["--topology", "--plan", "--model", "--output", "--trace"][..],
            NETWORK_OPTIONS,
        ]
        .concat(),
        &["--summary", "--bottlenecks"],
    )?;
    let catalog;
    let (network_path, plan_path, positional_model) = match (
        options.value("--topology"),
        options.value("--plan"),
        options.positional.as_slice(),
    ) {
        (Some(topology), Some(plan), []) => {
            catalog = options.catalog()?;
            (
                catalog.topology_path(topology)?,
                if plan == "-" {
                    None
                } else {
                    Some(catalog.plan_path(plan)?)
                },
                None,
            )
        }
        (None, None, [network, plan, model @ ..])
            if model.len() <= 1 && !options.selects_project() =>
        {
            (
                Path::new(network),
                (*plan != "-").then(|| Path::new(plan)),
                model.first().copied(),
            )
        }
        _ => return Err(USAGE.into()),
    };
    if positional_model.is_some() && options.has("--model") {
        return Err("supply the model once".into());
    }
    let model = arguments::model(positional_model.or(options.value("--model")))?;
    let network = project_files::read_yaml::<Network>(network_path)?;
    let plan = match plan_path {
        Some(path) => project_files::read_json::<Plan>(path)?,
        None => serde_json::from_slice(&read_input("-")?)?,
    };
    let mut inputs = vec![network_path];
    inputs.extend(plan_path);
    simulate_to((&network, &plan, model), &options, &inputs, None, stdout)
}

fn load_ir(path: &str) -> Result<Candidate> {
    let files = (path != "-")
        .then(|| PathBuf::from(path))
        .into_iter()
        .collect();
    Ok(Candidate::from_ir(&read_input(path)?, files)?)
}

pub(super) fn evaluate(args: &[String], stdout: &mut dyn Write) -> Result<()> {
    const SELECTION: &[&str] = &["--task", "--algorithm", "--topology", "--param"];
    let values = [
        SELECTION,
        &[
            "--candidate",
            "--ir",
            "--cache-dir",
            "--target",
            "--model",
            "--output",
            "--trace",
        ],
        NETWORK_OPTIONS,
    ]
    .concat();
    let options = Arguments::parse_project(args, &values, &["--summary", "--bottlenecks"])?;
    if let [path] = options.positional.as_slice() {
        if options.selects_project()
            || values.iter().any(|flag| {
                !matches!(*flag, "--output" | "--trace")
                    && !NETWORK_OPTIONS.contains(flag)
                    && options.has(flag)
            })
        {
            return Err("use a JSON request or a named evaluation".into());
        }
        let request: SimulationRequest = serde_json::from_slice(&read_input(path)?)?;
        let inputs = if *path == "-" {
            vec![]
        } else {
            vec![Path::new(path)]
        };
        let (network, plan, model) = request.into_inputs()?;
        return simulate_to((&network, &plan, model), &options, &inputs, None, stdout);
    }
    if !options.positional.is_empty() {
        return Err(USAGE.into());
    }
    if let Some(target) = options.value("--target") {
        if target != "sim" {
            return Err(format!("unsupported target {target:?}; available target: sim").into());
        }
    }
    let cache = Path::new(
        options
            .value("--cache-dir")
            .unwrap_or(collective::CACHE_DIR),
    );
    let model = arguments::model(options.value("--model"))?;
    let candidate = if let Some(path) = options.value("--ir") {
        if options.selects_project()
            || options.has("--candidate")
            || options.has("--cache-dir")
            || SELECTION.iter().any(|flag| options.has(flag))
        {
            return Err("--ir already binds the task, topology and candidate parameters".into());
        }
        load_ir(path)?
    } else if let Some(id) = options.value("--candidate") {
        if options.selects_project() || SELECTION.iter().any(|flag| options.has(flag)) {
            return Err(
                "--candidate already fixes the task, algorithm, topology and parameters".into(),
            );
        }
        Candidate::load(id, cache)?
    } else {
        let task = options.value("--task").ok_or("expected --task NAME")?;
        let algorithm = options
            .value("--algorithm")
            .ok_or("expected --algorithm NAME")?;
        let topology = options.value("--topology").unwrap_or_default();
        let chunks = options
            .value("--param")
            .map(|arg| {
                arg.strip_prefix("chunks_per_rank=")
                    .and_then(|n| n.parse().ok())
                    .ok_or("expected --param chunks_per_rank=N")
            })
            .transpose()?;
        let catalog = options.catalog()?;
        BoundTask::open(&catalog, task, topology)?.compile(&catalog, algorithm, chunks, cache)?
    };
    let inputs: Vec<_> = candidate.input_files.iter().map(PathBuf::as_path).collect();
    simulate_to(
        (&candidate.network, &candidate.plan, model),
        &options,
        &inputs,
        Some(&candidate.evaluation),
        stdout,
    )
}

pub(super) fn verify(args: &[String], stdout: &mut dyn Write) -> Result<()> {
    let options = Arguments::parse(
        args,
        &["--candidate", "--ir", "--cache-dir", "--model", "--output"],
        &[],
    )?;
    if !options.positional.is_empty() {
        return Err(USAGE.into());
    }
    let model = arguments::model(options.value("--model"))?;
    if let Some(path) = options.value("--ir") {
        if options.has("--candidate") || options.has("--cache-dir") {
            return Err("--ir is independent of the candidate cache".into());
        }
        let candidate = load_ir(path)?;
        let inputs: Vec<_> = candidate.input_files.iter().map(PathBuf::as_path).collect();
        let outputs = Outputs::new(options.value("--output"), None, &inputs)?;
        let races = candidate.inspect_races(model)?.total;
        if races != 0 {
            return Err(format!("IR replay found {races} data races").into());
        }
        let verification = candidate.verify(model)?;
        return outputs.write(stdout, |writer| {
            Ok(serde_json::to_writer(writer, &verification)?)
        });
    }
    let id = options
        .value("--candidate")
        .ok_or("expected --candidate ID")?;
    let cache = Path::new(
        options
            .value("--cache-dir")
            .unwrap_or(collective::CACHE_DIR),
    );
    let inputs = collective::candidate_files(id, cache)?;
    let outputs = Outputs::new(
        options.value("--output"),
        None,
        &inputs.each_ref().map(PathBuf::as_path),
    )?;
    let verification = collective::verify_candidate(id, cache, model)?;
    outputs.write(stdout, |writer| {
        Ok(serde_json::to_writer(writer, &verification)?)
    })
}
