//! Diagnose a saved report or a cached candidate.
use super::{read_input, Result, USAGE};
use crate::{
    collective::{
        self,
        diagnosis::{render_summary, whatif_view, DiagnosedRun, ViewParams},
        Candidate,
    },
    interfaces::arguments::{self, Arguments},
    simulation::{analysis, RunResult},
    tools::output_files::Outputs,
};
use serde_json::{Map, Value};
use std::{io::Write, path::Path};

pub(super) fn run(args: &[String], stdout: &mut dyn Write) -> Result<()> {
    let options = Arguments::parse_repeating(
        args,
        &[
            "--candidate",
            "--cache-dir",
            "--model",
            "--output",
            "--whatif",
            "--view",
            "--param",
        ],
        &["--text"],
        &["--param"],
    )?;
    let custom = options.value("--whatif");
    let view = options.value("--view").unwrap_or(if custom.is_some() {
        "whatif"
    } else {
        "summary"
    });
    let text = options.has("--text");
    if (custom.is_some() && view != "whatif") || (text && view != "summary") {
        return Err("--whatif selects the whatif view and --text requires the summary view".into());
    }
    let params = parse_params(options.values("--param"), custom)?;
    let output = options.value("--output");
    match (options.value("--candidate"), options.positional.as_slice()) {
        (None, [path]) if !options.has("--cache-dir") && !options.has("--model") => {
            let input = (*path != "-").then(|| Path::new(path));
            let outputs = Outputs::new(output, None, input.as_slice())?;
            let report: RunResult = serde_json::from_slice(&read_input(path)?)?;
            let plan = analysis::plan_from_report(&report);
            if view == "whatif" {
                let value = whatif_view(&report.network, &plan, report.model, params.whatif())?;
                return outputs.write(stdout, |writer| Ok(serde_json::to_writer(writer, &value)?));
            }
            let run = DiagnosedRun::manual(report, &plan)?;
            outputs.write(stdout, |writer| {
                write_view(writer, &run, view, &params, text)
            })
        }
        (Some(id), []) => {
            let cache = Path::new(
                options
                    .value("--cache-dir")
                    .unwrap_or(collective::CACHE_DIR),
            );
            let inputs = collective::candidate_files(id, cache)?;
            let outputs =
                Outputs::new(output, None, &inputs.each_ref().map(|path| path.as_path()))?;
            if view == "ir" {
                if options.has("--model") || options.has("--param") {
                    return Err("the IR view does not take a model or view parameters".into());
                }
                let candidate = Candidate::load(id, cache)?;
                return outputs.write(stdout, |writer| Ok(candidate.write_ir(writer)?));
            }
            let model = arguments::model(options.value("--model"))?;
            if view == "whatif" {
                let candidate = Candidate::load(id, cache)?;
                let value =
                    whatif_view(&candidate.network, &candidate.plan, model, params.whatif())?;
                return outputs.write(stdout, |writer| Ok(serde_json::to_writer(writer, &value)?));
            }
            let run = collective::analyze_candidate(id, cache, model)?;
            outputs.write(stdout, |writer| {
                write_view(writer, &run, view, &params, text)
            })
        }
        _ => Err(USAGE.into()),
    }
}

fn parse_params(params: &[&str], custom: Option<&str>) -> Result<ViewParams> {
    let mut fields = Map::new();
    for item in params
        .iter()
        .copied()
        .chain(custom.into_iter().flat_map(|s| s.split(',')))
    {
        let (key, raw) = item
            .split_once('=')
            .ok_or("expected a view parameter KEY=VALUE")?;
        let value = match key {
            "id_prefix" | "kind" => Value::String(raw.into()),
            _ => serde_json::from_str(raw)?,
        };
        if fields.insert(key.into(), value).is_some() {
            return Err(format!("repeated view parameter {key:?}").into());
        }
    }
    Ok(serde_json::from_value(Value::Object(fields))?)
}

fn write_view(
    writer: &mut dyn Write,
    run: &DiagnosedRun,
    view: &str,
    params: &ViewParams,
    text: bool,
) -> Result<()> {
    if text {
        return Ok(writer.write_all(render_summary(&run.summary, "").as_bytes())?);
    }
    if view == "summary" {
        return Ok(serde_json::to_writer(writer, &run.summary)?);
    }
    Ok(serde_json::to_writer(writer, &run.view(view, params)?)?)
}
