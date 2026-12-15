//! Run the CLI and dispatch commands to the application.
mod agent;
mod analysis;
mod search;
mod simulation;
mod telemetry;

use super::{arguments::Arguments, project, Result};
use crate::{
    collective,
    simulation::{
        export::export, json::write_plan, presets::build_allreduce, validated_rank_count, Network,
        RunResult,
    },
    tools::output_files::Outputs,
};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, BufWriter, IsTerminal, Read, Write},
    path::Path,
    process::ExitCode,
};

const USAGE: &str = "covnnl configs [--project NAME] [--work-dir DIR]
covnnl run --topology NAME --plan NAME|- [--project NAME] [--model MODEL]
              [--output FILE|-] [--trace FILE] [--summary]
covnnl run NETWORK.yml PLAN.json|- [MODEL] [--output FILE|-] [--trace FILE] [--summary]
covnnl evaluate REQUEST.json|- [--output FILE|-] [--trace FILE] [--summary]
covnnl search --task NAME [--project NAME] [--tuning-budget N|all]
covnnl agent [--task NAME] [--agent-config FILE] [--model-calls N] [search options]
covnnl search-cost REPORT.json [REPORT.json ...]
covnnl task NAME [--topology NAME] [--project NAME]
covnnl topology NETWORK.yml|-
covnnl generate-a2 [--work-dir DIR] [--profile FILE] [--output-dir DIR]
covnnl evaluate --task NAME --algorithm NAME [--topology NAME] [--param chunks_per_rank=N]
                   [--project NAME] [--target sim] [--cache-dir DIR] [--model MODEL]
                   [--output FILE|-] [--trace FILE] [--summary]
covnnl evaluate --candidate ID [--target sim] [--cache-dir DIR] [--model MODEL]
                   [--output FILE|-] [--trace FILE] [--summary]
covnnl evaluate --ir FILE|- [--model MODEL] [--output FILE|-] [--trace FILE] [--summary]
covnnl verify --candidate ID [--cache-dir DIR] [--model MODEL] [--output FILE|-]
covnnl verify --ir FILE|- [--model MODEL] [--output FILE|-]
covnnl analyze REPORT.json|- [--view NAME] [--param KEY=VALUE]... [--text] [--whatif KEY=VALUE,...] [--output FILE|-]
covnnl analyze --candidate ID [--cache-dir DIR] [--model MODEL] [--view NAME] [--param KEY=VALUE]... [--text] [--whatif KEY=VALUE,...] [--output FILE|-]
covnnl project-tools --task NAME [--topology NAME] [--project NAME] [--output FILE|-] [--optimize]
covnnl project-tools [--plan NAME] [--topology NAME | --network FILE] [--project NAME]
covnnl preset ring|tree RANKS MESSAGE_BYTES [--output FILE|-]
covnnl export perfetto|dot|graphml|json RESULT.json|- [--output FILE|-]
The default project is work/project/demo. --work-dir selects the workspace containing project/ and hardware/.
--config-dir selects a project directory directly.
MODEL is congestion_aware (default) or congestion_unaware.
run and evaluate accept --network longest|flow|fifo|packet and --trace-file FILE.
Use --bottlenecks with --network packet for a dependency-chain and directed-link receipt.
Use --flow-profile FILE for flow or --packet-profile FILE for packet.";

fn read_input(path: &str) -> io::Result<Vec<u8>> {
    if path != "-" {
        return fs::read(path);
    }
    let mut bytes = Vec::new();
    io::stdin().read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn describe_topology(path: &str, stdout: &mut dyn Write) -> Result<()> {
    let network: Network = serde_yaml_ng::from_slice(&read_input(path)?)?;
    let rank_count = validated_rank_count(&network)?;
    let mut description = serde_json::json!({
        "rank_count": rank_count,
        "transport": collective::transport::capabilities(network.op_costs()),
    });
    if let Network::Fabric(fabric) = &network {
        let rank_devices: Vec<_> = (0..rank_count)
            .map(|rank| fabric.device_for_rank(rank))
            .collect();
        if fabric.device_nodes.is_some() {
            let mut counts = BTreeMap::<u32, usize>::new();
            for &device in &rank_devices {
                let node = fabric.device_node(device).ok_or("GPU has no node")?;
                *counts.entry(node).or_default() += 1;
            }
            description["ranks_per_node"] = serde_json::to_value(counts)?;
        }
        description["rank_devices"] = serde_json::to_value(rank_devices)?;
    }
    Ok(serde_json::to_writer(stdout, &description)?)
}

fn execute(args: &[String], stdout: &mut dyn Write) -> Result<()> {
    match args
        .split_first()
        .map(|(command, rest)| (command.as_str(), rest))
    {
        Some(("--help" | "-h", [])) => Ok(writeln!(stdout, "{USAGE}")?),
        Some(("configs", rest)) => {
            let options = Arguments::parse_project(rest, &[], &[])?;
            if !options.positional.is_empty() {
                return Err(USAGE.into());
            }
            let catalog = options.catalog()?;
            Outputs::new(None, None, &[])?.write(stdout, |writer| {
                Ok(serde_json::to_writer(writer, &catalog)?)
            })
        }
        Some(("run", rest)) => simulation::run(rest, stdout),
        Some(("evaluate", rest)) => simulation::evaluate(rest, stdout),
        Some(("analyze", rest)) => analysis::run(rest, stdout),
        Some(("search-cost", rest)) => search::cost(rest, stdout),
        Some(("project-tools", rest)) => project::serve(rest, io::stdin().lock(), stdout),
        Some(("verify", rest)) => simulation::verify(rest, stdout),
        Some(("generate-a2", rest)) => {
            let options =
                Arguments::parse(rest, &["--work-dir", "--profile", "--output-dir"], &[])?;
            if !options.positional.is_empty() {
                return Err(USAGE.into());
            }
            let hardware = options.work_dir().join("hardware");
            let profile = options
                .value("--profile")
                .map(Into::into)
                .unwrap_or_else(|| hardware.join("models/a2-910b2c.yaml"));
            let output = options
                .value("--output-dir")
                .map(Into::into)
                .unwrap_or_else(|| hardware.join("topologies"));
            crate::simulation::topology::generate(&profile, &output)?;
            Ok(())
        }
        Some(("topology", [path])) => describe_topology(path, stdout),
        Some(("task", rest)) => {
            let options = Arguments::parse_project(rest, &["--topology"], &[])?;
            let [name] = options.positional.as_slice() else {
                return Err(USAGE.into());
            };
            let catalog = options.catalog()?;
            let topology = options.value("--topology").unwrap_or_default();
            let definition = collective::task::definition(&catalog, name, topology, true)?;
            let mut description = if let Some(binding) = definition.binding {
                let mut description = serde_json::to_value(&binding.task)?;
                description["search_backend"] = "collective-ir/v2".into();
                description
            } else {
                serde_json::json!({"strict_search_unavailable": definition.unsupported})
            };
            description["search_supported"] =
                serde_json::json!(description.get("search_backend").is_some());
            description["backend"] = definition.backend;
            description["blocking_fields"] = serde_json::to_value(&definition.blocked)?;
            description["unchecked_constraints"] =
                serde_json::to_value(&definition.unchecked_constraints)?;
            description["network"] = serde_json::to_value(&definition.network)?;
            description["task_identity"] = definition.task_identity.into();
            description["task"] = definition.document.unwrap();
            description["profile"] = definition.profile.unwrap();
            description["graph"] = definition.graph.unwrap();
            Outputs::new(None, None, &[])?.write(stdout, |writer| {
                Ok(serde_json::to_writer(writer, &description)?)
            })
        }
        Some(("preset", rest)) => {
            let options = Arguments::parse(rest, &["--output"], &[])?;
            let [name, ranks, bytes] = options.positional.as_slice() else {
                return Err(USAGE.into());
            };
            let plan = build_allreduce(name, ranks.parse()?, bytes.parse()?)?;
            Outputs::new(options.value("--output"), None, &[])?
                .write(stdout, |writer| Ok(write_plan(&plan, writer)?))
        }
        Some(("export", rest)) => {
            let options = Arguments::parse(rest, &["--output"], &[])?;
            let [format, path] = options.positional.as_slice() else {
                return Err(USAGE.into());
            };
            let result: RunResult = serde_json::from_slice(&read_input(path)?)?;
            let inputs = if *path == "-" {
                vec![]
            } else {
                vec![Path::new(path)]
            };
            let outputs = Outputs::new(options.value("--output"), None, &inputs)?;
            outputs.write(stdout, |writer| {
                Ok(writer.write_all(export(&result, format)?.as_bytes())?)
            })
        }
        _ => Err(USAGE.into()),
    }
}

pub fn run() -> ExitCode {
    let stdout = io::stdout();
    let mut writer = BufWriter::with_capacity(256 * 1024, stdout.lock());
    let args: Vec<_> = env::args().skip(1).collect();
    if let Some((command, rest)) = args.split_first() {
        if matches!(command.as_str(), "search" | "agent") {
            // An interactive Agent run already saves its report. Pipes retain machine-readable JSON.
            let mut sink = io::sink();
            let interactive = command == "agent"
                && stdout.is_terminal()
                && !rest.windows(2).any(|v| v == ["--output", "-"])
                && !rest.iter().any(|v| matches!(v.as_str(), "-h" | "--help"));
            let out: &mut dyn Write = if interactive { &mut sink } else { &mut writer };
            return match search::run(command, rest, out).and_then(|code| {
                writer.flush()?;
                Ok(code)
            }) {
                Ok(code) => ExitCode::from(code),
                Err(error) => {
                    eprintln!("covnnl: {error}");
                    ExitCode::from(2)
                }
            };
        }
    }
    match execute(&args, &mut writer).and_then(|()| Ok(writer.flush()?)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("covnnl: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{execute, Result};
    use serde_json::Value;
    use std::{
        fs,
        path::{Path, PathBuf},
        sync::atomic::{AtomicUsize, Ordering},
    };

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "astra-config-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn cli(args: &[&str]) -> Result<Vec<u8>> {
        let args: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
        let mut stdout = Vec::new();
        execute(&args, &mut stdout)?;
        Ok(stdout)
    }

    #[test]
    fn named_configs_can_send_a_report_and_trace_to_independent_paths() {
        let tmp = Scratch::new();
        let catalog = concat!(env!("CARGO_MANIFEST_DIR"), "/work/project/demo");
        let listed = cli(&["configs", "--config-dir", catalog]).unwrap();
        let entries: Value = serde_json::from_slice(&listed).unwrap();
        assert!(Path::new(entries["topologies"]["ring4"].as_str().unwrap()).is_absolute());
        assert!(entries["plans"]["broadcast"].is_string());

        let report = tmp.0.join("run reports").join("score.json");
        let trace = tmp.0.join("raw").join("events.jsonl");
        let saved = cli(&[
            "run",
            "--config-dir",
            catalog,
            "--topology",
            "ring4",
            "--plan",
            "broadcast",
            "--summary",
            "--output",
            report.to_str().unwrap(),
            "--trace",
            trace.to_str().unwrap(),
        ])
        .unwrap();
        assert!(saved.is_empty());
        let score: Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();
        assert_eq!(score["makespan_ns"], 3059);
        assert_eq!(score["transfer_count"], 3);
        let log = fs::read_to_string(trace).unwrap();
        assert_eq!(log.lines().count(), 24);
        assert!(log.contains("\"seq\":23"));

        let switched = cli(&[
            "run",
            "--config-dir",
            catalog,
            "--topology",
            "switch4",
            "--plan",
            "broadcast",
            "--summary",
        ])
        .unwrap();
        let score: Value = serde_json::from_slice(&switched).unwrap();
        assert_eq!(score["makespan_ns"], 4012);
    }

    #[test]
    fn refusing_a_colliding_output_preserves_inputs() {
        let tmp = Scratch::new();
        let network = tmp.0.join("test.yml");
        let plan = tmp.0.join("test.json");
        let network_data = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/work/project/demo/topologies/ring4.yml"
        ));
        let plan_data = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/work/project/demo/plans/broadcast.json"
        ));
        fs::write(&network, network_data).unwrap();
        fs::write(&plan, plan_data).unwrap();
        let target = tmp.0.join("report.json");
        let same_target = tmp.0.join("./report.json");
        let network_arg = network.to_str().unwrap();
        let plan_arg = plan.to_str().unwrap();
        let rejected = cli(&[
            "run",
            network_arg,
            plan_arg,
            "--output",
            target.to_str().unwrap(),
            "--trace",
            same_target.to_str().unwrap(),
        ])
        .unwrap_err();
        assert!(rejected.to_string().contains("different output paths"));
        assert!(!target.exists());

        let rejected = cli(&["run", network_arg, plan_arg, "--output", plan_arg]).unwrap_err();
        assert!(rejected.to_string().contains("would replace input"));
        assert_eq!(fs::read(network).unwrap(), network_data);
        assert_eq!(fs::read(plan).unwrap(), plan_data);
    }

    fn call(args: &[&str]) -> Value {
        let args: Vec<_> = args.iter().map(|s| s.to_string()).collect();
        let mut stdout = Vec::new();
        if matches!(args[0].as_str(), "search" | "agent") {
            assert_eq!(
                super::search::run(&args[0], &args[1..], &mut stdout).unwrap(),
                0
            );
        } else {
            execute(&args, &mut stdout).unwrap();
        }
        serde_json::from_slice(&stdout).unwrap()
    }

    #[test]
    fn a2_binds_the_shared_profile() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path();
        fs::create_dir(path.join("tasks")).unwrap();
        fs::create_dir(path.join("topologies")).unwrap();
        fs::write(
            path.join("tasks/a2.yaml"),
            r#"format: comm-task/v2
id: a2
cluster: {profile: a2-910b2c, topology: a2-hccs8}
ops:
  - id: ar
    kind: allreduce
    group: {start: 0, size: 8}
    op: sum
    in_place: true
    buffers: {buffer: {count: 1048576, dtype: int32}}
    constraints: {chunks_per_rank: [8, 16], scratch_bytes_per_rank: 8388608}
correctness: {reference: sum}
"#,
        )
        .unwrap();
        fs::copy(
            "work/hardware/topologies/a2-hccs8.yml",
            path.join("topologies/a2-hccs8.yml"),
        )
        .unwrap();
        let a2 = call(&["task", "a2", "--config-dir", path.to_str().unwrap()]);
        assert_eq!(a2["ranks"].as_array().unwrap().len(), 8);
    }

    #[test]
    fn search_replay_and_winner_reuse() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("cache");
        let winners = tmp.path().join("winners");
        // Only copy the inputs. Local algorithms in the demo must not change the winner.
        let demo = Path::new(env!("CARGO_MANIFEST_DIR")).join("work/project/demo");
        for name in [
            "tasks/grad_sync.yaml",
            "profiles/demo-ring4.yaml",
            "topologies/ring4.yml",
        ] {
            let target = tmp.path().join(name);
            fs::create_dir_all(target.parent().unwrap()).unwrap();
            fs::copy(demo.join(name), target).unwrap();
        }
        let project = tmp.path().to_str().unwrap();
        let (task, time, samples) = ("grad_sync", 1_464_940, 64);
        let task_info = call(&["task", task, "--config-dir", project]);
        let args = [
            "search",
            "--config-dir",
            project,
            "--task",
            task,
            "--cache-dir",
            cache.to_str().unwrap(),
            "--winners-dir",
            winners.to_str().unwrap(),
        ];
        let report = call(&args);
        let winner = &report["best_candidate"];
        let receipt = &winner["receipt"];
        assert_eq!(winner["makespan_ns"], time);
        assert_eq!(receipt["task_identity"], task_info["task_identity"]);
        assert_eq!(receipt["samples_checked"], samples);
        assert_eq!(receipt["race_count"], 0);
        assert_eq!(report["stop_reason"], "local_search_complete");
        let id = receipt["candidate_id"].as_str().unwrap();
        let ir = tmp.path().join("demo.ir.json");
        let program = call(&[
            "analyze",
            "--candidate",
            id,
            "--cache-dir",
            cache.to_str().unwrap(),
            "--view",
            "ir",
        ]);
        fs::write(&ir, serde_json::to_vec(&program).unwrap()).unwrap();
        let verified = call(&["verify", "--ir", ir.to_str().unwrap()]);
        assert_eq!(verified["data_check"], "sampled_match");
        assert_eq!(verified["samples_checked"], samples);
        let replay = call(&["evaluate", "--ir", ir.to_str().unwrap(), "--summary"]);
        assert_eq!(replay["makespan_ns"], time);
        assert_eq!(
            replay["evaluation"]["plan_fingerprint"],
            receipt["plan_fingerprint"]
        );
        let archived = Path::new(report["winner_path"].as_str().unwrap());
        assert!(archived.is_file() && cache.join(id).join("algorithm.json").is_file());

        let target = time.to_string();
        let other_cache = tmp.path().join("replayed-cache");
        let reuse = call(&[
            "search",
            "--config-dir",
            project,
            "--task",
            task,
            "--cache-dir",
            other_cache.to_str().unwrap(),
            "--winners-dir",
            winners.to_str().unwrap(),
            "--target-ns",
            &target,
        ]);
        assert_eq!(reuse["winner_origin_this_run"], "reused");
        assert_eq!(reuse["attempts"], serde_json::json!([]));
        assert_eq!(&reuse["best_candidate"]["receipt"], receipt);
        assert!(other_cache.join(id).join("collective-ir.json").exists());
    }
}
