//! Expose the same Rust search session to the local CLI and the optional Agent.

use super::super::{
    arguments::{model, Arguments},
    Result,
};
use crate::{
    search::{self, Input, Options, DEFAULT_BUDGET},
    tools::{
        output_files::Outputs,
        project_files::{read_document, Catalog},
    },
};
use covnnl_agent::Config;
use serde_json::Value;
use std::{
    io::Write,
    path::{Path, PathBuf},
};

const USAGE: &str = "covnnl search --task NAME [--project NAME|--config-dir DIR]
    [--topology NAME] [--mode search|reference] [--model MODEL]
    [--cache-dir DIR] [--winners-dir DIR] [--tuning-budget N|all]
    [--target-ns NS] [--local-usd-per-hour USD] [--output FILE|-]";

struct Request<'a> {
    task: &'a str,
    topology: &'a str,
    reference: bool,
    catalog: Catalog,
    options: Options,
    output: Option<String>,
    config_path: Option<PathBuf>,
    calls: Option<usize>,
}

fn parse(args: &[String], agent: bool) -> Result<Request<'_>> {
    let parsed = Arguments::parse_project(
        args,
        &[
            "--agent-config",
            "--model-calls",
            "--task",
            "--topology",
            "--mode",
            "--model",
            "--cache-dir",
            "--winners-dir",
            "--target-ns",
            "--tuning-budget",
            "--local-usd-per-hour",
            "--output",
        ],
        &[],
    )?;
    if !parsed.positional.is_empty() {
        return Err(USAGE.into());
    }
    if !agent && (parsed.has("--model-calls") || parsed.has("--agent-config")) {
        return Err("--model-calls and --agent-config require covnnl agent".into());
    }
    let calls = parsed
        .value("--model-calls")
        .map(str::parse::<usize>)
        .transpose()
        .map_err(|_| "--model-calls requires a nonnegative integer")?;
    let config_path = agent.then(|| {
        parsed
            .value("--agent-config")
            .map(PathBuf::from)
            .unwrap_or_else(|| parsed.work_dir().join("agent-config/default.yaml"))
    });
    let reference = match parsed.value("--mode") {
        None | Some("search") => false,
        Some("reference") => true,
        Some(other) => return Err(format!("unknown search mode {other:?}").into()),
    };
    let target_ns = parsed.value("--target-ns").map(str::parse).transpose()?;
    let budget = match parsed.value("--tuning-budget") {
        None => Some(DEFAULT_BUDGET),
        Some("all") => None,
        Some(text) => Some(text.parse::<usize>()?),
    };
    if target_ns == Some(0) || budget == Some(0) {
        return Err("--target-ns and --tuning-budget require positive integers".into());
    }
    let local_rate = parsed
        .value("--local-usd-per-hour")
        .map(str::parse::<f64>)
        .transpose()?;
    if local_rate.is_some_and(|n| !n.is_finite() || n < 0.0) {
        return Err("--local-usd-per-hour requires a finite nonnegative rate".into());
    }
    let task = parsed
        .value("--task")
        .or(agent.then_some("grad_sync"))
        .ok_or(USAGE)?;
    let catalog = parsed.catalog()?;
    let output = match parsed.value("--output") {
        Some(path) => Some(path.to_owned()),
        None if agent => Some(
            catalog
                .config_dir
                .join("results/optimization.json")
                .into_os_string()
                .into_string()
                .map_err(|_| "invalid output path")?,
        ),
        None => None,
    };
    Ok(Request {
        task,
        config_path,
        calls,
        topology: parsed.value("--topology").unwrap_or_default(),
        catalog,
        reference,
        output,
        options: Options {
            target_ns,
            budget,
            model: model(parsed.value("--model"))?,
            local_rate,
            cache: parsed
                .value("--cache-dir")
                .map(PathBuf::from)
                .or_else(|| agent.then(|| PathBuf::from(crate::collective::CACHE_DIR))),
            winners: parsed.value("--winners-dir").map(PathBuf::from),
        },
    })
}

pub(super) fn run(command: &str, args: &[String], stdout: &mut dyn Write) -> Result<u8> {
    let agent = command == "agent";
    if args.len() == 1 && matches!(args[0].as_str(), "--help" | "-h") {
        if agent {
            writeln!(stdout,"covnnl agent [--project NAME] [--task NAME] [--agent-config FILE] [--model-calls N] [search options]
Defaults: demo / grad_sync, work/agent-config/default.yaml, PROJECT/results/optimization.json.
Use --model-calls 0 for local search, --output - for stdout only. Logs: PROJECT/results/runs/<run_id>/agent.log. See covnnl search --help.")?;
        } else {
            writeln!(stdout, "{USAGE}")?;
        }
        return Ok(0);
    }
    let request = parse(args, agent)?;
    if agent && request.output.as_deref() != Some("-") {
        let project = request.catalog.config_dir.clone();
        return super::telemetry::record(&project, request.task, |id| {
            execute(request, stdout, Some(id))
        });
    }
    execute(request, stdout, None).map(|(_, code)| code)
}

fn execute(
    request: Request<'_>,
    stdout: &mut dyn Write,
    run_id: Option<&str>,
) -> Result<(Value, u8)> {
    let Request {
        task,
        topology,
        reference,
        catalog,
        options,
        output,
        config_path,
        calls,
    } = request;
    let output = output.as_deref();
    let enable_models = config_path.is_some() && !reference && calls != Some(0);
    let search = search::open(catalog, task, topology, options, reference, enable_models)
        .inspect_err(|_| tracing::debug!(target: "covnnl::run", "搜索会话初始化失败"))?;
    let (report, status, inputs) = match search {
        Input::Report(report, status, inputs) => {
            if status == 3 {
                eprintln!(
                    "仅参考计时。{}",
                    report["reference"]["strict_search_unavailable"]
                        .as_str()
                        .unwrap_or_default()
                );
            } else {
                let reasons: Vec<_> = report["blocking_fields"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect();
                eprintln!(
                    "搜索未启动。{}。参考计时可用 --mode reference。",
                    reasons.join(" | ")
                );
            }
            (report, status, inputs)
        }
        Input::Search(mut session) => {
            let config = if let Some(path) = config_path.as_deref().filter(|_| enable_models) {
                Some(Config::load(path, calls).map_err(|e| {
                    tracing::debug!(target: "covnnl::run", "模型配置加载失败");
                    format!("{e}. 请检查 --agent-config 或使用 --model-calls 0")
                })?)
            } else {
                None
            };
            let mut inputs = session.input_files();
            inputs.extend(config_path.as_deref());
            if let Some(config) = &config {
                inputs.extend(config.input_files());
            }
            let outputs = Outputs::new(output, None, &inputs)?;
            tracing::debug!(target: "covnnl::run", event = "bound",
                target_ns = session.context()["target_ns"].as_u64(), "任务已绑定");
            let (reason, mut progress) = if let Some(config) = config {
                let run = covnnl_agent::run(&config, &mut *session)?;
                (run.stop_reason, run.into())
            } else {
                session.local()?;
                tracing::info!(target: "covnnl::run", event = "seed",
                    best_ns = session.archive().first().map(|w| w.makespan_ns), "本地搜索完成");
                ("local_search_complete", search::Progress::default())
            };
            progress.run_id = run_id.map(str::to_owned);
            let (report, status) = session.finish(reason, progress)?;
            write_report(stdout, &outputs, &report)?;
            return Ok((report, status));
        }
    };
    let mut protected = inputs.iter().map(PathBuf::as_path).collect::<Vec<_>>();
    protected.extend(config_path.as_deref());
    write_report(stdout, &Outputs::new(output, None, &protected)?, &report)?;
    Ok((report, status))
}

fn save_report(file: &Outputs, report: &Value) -> Result<()> {
    if file.document.is_some() {
        file.write(&mut std::io::sink(), |writer| {
            Ok(serde_json::to_writer_pretty(writer, report)?)
        })?;
    }
    Ok(())
}

fn write_report(stdout: &mut dyn Write, file: &Outputs, report: &Value) -> Result<()> {
    save_report(file, report)?;
    serde_json::to_writer_pretty(&mut *stdout, report)?;
    writeln!(stdout)?;
    Ok(())
}

pub(super) fn cost(args: &[String], stdout: &mut dyn Write) -> Result<()> {
    if args.is_empty() {
        return Err("covnnl search-cost REPORT.json [REPORT.json ...]".into());
    }
    let reports = args
        .iter()
        .map(|path| read_document(Path::new(path)))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    serde_json::to_writer_pretty(&mut *stdout, &search::cost::portfolio(reports)?)?;
    writeln!(stdout)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn workspace() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "tasks/grad_sync.yaml",
            "profiles/demo-ring4.yaml",
            "topologies/ring4.yml",
        ] {
            let target = dir.path().join("project/demo").join(name);
            fs::create_dir_all(target.parent().unwrap()).unwrap();
            fs::copy(Path::new("work/project/demo").join(name), target).unwrap();
        }
        fs::create_dir(dir.path().join("agent-config")).unwrap();
        dir
    }

    fn invoke(dir: &Path, options: &[&str]) -> Result<(u8, Value)> {
        let mut args = vec![
            "--work-dir".into(),
            dir.display().to_string(),
            "--cache-dir".into(),
            dir.join("cache").display().to_string(),
            "--winners-dir".into(),
            dir.join("winners").display().to_string(),
        ];
        args.extend(options.iter().map(|s| s.to_string()));
        let mut out = Vec::new();
        let status = run("agent", &args, &mut out)?;
        Ok((status, serde_json::from_slice(&out)?))
    }

    #[test]
    fn agent_defaults_save_the_demo_and_protect_model_files() {
        let tmp = workspace();
        let dir = tmp.path();
        let path = dir.join("agent-config/default.yaml");
        assert!(invoke(dir, &[])
            .unwrap_err()
            .to_string()
            .contains("default.yaml"));
        assert!(invoke(dir, &["--model-calls", "-1"]).is_err());
        let (status, report) = invoke(dir, &["--model-calls", "0"]).unwrap();
        assert_eq!(status, 0);
        assert_eq!(
            report["best_candidate"]["receipt"]["data_check"],
            "sampled_match"
        );
        let saved: Value = serde_json::from_slice(
            &fs::read(dir.join("project/demo/results/optimization.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(saved, report);
        let runs = dir.join("project/demo/results/runs");
        let run = runs.join(report["cost_record"]["run_id"].as_str().unwrap());
        assert_eq!(fs::read_dir(&run).unwrap().count(), 1);
        let log = fs::read_to_string(run.join("agent.log")).unwrap();
        assert!(log.contains("本地候选") && log.contains("reason=local_search_complete"));
        let before = fs::read_dir(&runs).unwrap().count();
        invoke(dir, &["--model-calls", "0", "--output", "-"]).unwrap();
        assert_eq!(fs::read_dir(&runs).unwrap().count(), before);
        let model = dir.join("agent-config/other.yaml");
        fs::write(&path, "search: {islands: [other.yaml]}").unwrap();
        fs::write(
            &model,
            "model: {model_name: test, model_kwargs: {api_base: 'http://127.0.0.1:1/v1'}}",
        )
        .unwrap();
        for file in [&path, &model] {
            assert!(invoke(dir, &["--output", file.to_str().unwrap()])
                .unwrap_err()
                .to_string()
                .contains("replace input"));
        }
        let (_, reused) = invoke(dir, &["--target-ns", "1464940"]).unwrap();
        assert_eq!(reused["stop_reason"], "target_reached");
        assert_eq!(reused["calls"], serde_json::json!([]));
        assert_eq!(reused["winner_origin_this_run"], "reused");
    }

    #[test]
    fn unavailable_credentials_keep_local_result_and_reference_skips_configuration() {
        let tmp = workspace();
        let path = tmp.path().join("agent-config/default.yaml");
        fs::write(
            &path,
            "api_key: ''
model:
  model_name: test
  model_kwargs: {api_base: 'http://127.0.0.1:1/v1'}",
        )
        .unwrap();
        let (status, r) = invoke(tmp.path(), &["--model-calls", "1"]).unwrap();
        assert_eq!(status, 0);
        assert_eq!(r["stop_reason"], "model_credentials_unavailable");
        assert_eq!(r["optimization_result"], true);
        fs::write(path, "invalid: [").unwrap();
        let (status, r) = invoke(tmp.path(), &["--mode", "reference"]).unwrap();
        assert_eq!(status, 3);
        assert_eq!(r["optimization_result"], false);
    }

    #[test]
    fn initial_designs_are_reverified_even_if_the_archive_already_contains_them() {
        let tmp = workspace();
        let options = Options {
            winners: Some(tmp.path().join("winners")),
            ..Options::default()
        };
        let catalog = Catalog::project(tmp.path(), "demo").unwrap();
        let Input::Search(mut session) =
            search::open(catalog, "grad_sync", "", options, false, true).unwrap()
        else {
            panic!("expected a searchable task")
        };
        let ring = r#"{"format":"collective-schedule/v1","strategy":"ring"}"#;
        let two_shot = r#"{"format":"collective-schedule/v1","strategy":"two_shot"}"#;
        assert_eq!(session.seed(ring, "cold_start:1")["cold_verified"], true);
        assert_eq!(session.seed(ring, "cold_start:2")["cold_verified"], true);
        assert_eq!(session.seed("invalid", "cold_start:3")["correct"], false);
        assert_eq!(
            session.seed(two_shot, "cold_start:4")["cold_verified"],
            true
        );
        assert_eq!(
            session.seed(two_shot, "cold_start:5")["cold_verified"],
            true
        );
        for id in 1..=3 {
            session.fork(id);
            let plans = session.worker_archive(id);
            assert_eq!(plans.len(), 2);
            assert_eq!(plans[0].origin, "cold_start:4");
            assert_eq!(plans[1].origin, "cold_start:1");
        }
    }

    #[test]
    fn isolated_proposals_are_verified_and_shared_after_exchange() {
        use covnnl_agent::Search;
        let tmp = workspace();
        let dir = tmp.path();
        let options = Options {
            cache: Some(dir.join("cache")),
            winners: Some(dir.join("winners")),
            ..Options::default()
        };
        let catalog = Catalog::project(dir, "demo").unwrap();
        let Input::Search(mut session) =
            search::open(catalog, "grad_sync", "", options, false, true).unwrap()
        else {
            panic!("expected a searchable task")
        };
        session.local().unwrap();
        let session = session.as_mut();
        Search::fork(session, 1);
        Search::fork(session, 2);
        let invalid = Search::propose(session, 1, "invalid", "model:1").unwrap();
        assert_eq!(invalid.attempt["correct"], false);
        assert!(!invalid.fresh);
        let source = r#"{"format":"collective-schedule/v1","strategy":"two_shot","wave":4}"#;
        let valid = Search::propose(session, 1, source, "model:2").unwrap();
        assert_eq!(valid.attempt["correct"], true);
        assert_eq!(valid.attempt["cold_verified"], true);
        assert!(!valid.archive.is_empty());
        Search::exchange(session);
        let duplicate = Search::propose(session, 2, source, "model:3").unwrap();
        assert_eq!(duplicate.attempt["rejected_duplicate"], true);
        assert!(!duplicate.fresh);
    }
}
