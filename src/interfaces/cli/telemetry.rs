//! One text log per Agent run. Terminal verbosity never changes the file.
use crate::interfaces::Result;
use serde_json::Value;
use std::{
    fmt::{self, Write as _},
    fs::{self, File},
    io,
    path::Path,
    sync::Mutex,
    time::Instant,
};
use time::{macros::format_description, OffsetDateTime};
use tracing::{
    error,
    field::{Field, Visit},
    info, info_span, Event, Subscriber,
};
use tracing_subscriber::{
    filter::{filter_fn, LevelFilter, Targets},
    fmt::{
        self as subscriber, format::Writer, writer::MakeWriterExt, FmtContext, FormatEvent,
        FormatFields,
    },
    prelude::*,
    registry::LookupSpan,
};

const RUNS: &str = "results/runs";

// Print context once at startup. Escape control characters to keep each event on one line.
#[derive(Default)]
struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        match field.name() {
            "event" => (),
            "message" => write!(self.0, "{value:?}").unwrap(),
            name => write!(self.0, "  {name}={value:?}").unwrap(),
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if value.chars().any(char::is_whitespace) || value.chars().any(char::is_control) {
            self.record_debug(field, &value);
        } else {
            self.record_debug(field, &format_args!("{value}"));
        }
    }
}

struct Compact;

impl<S, N> FormatEvent<S, N> for Compact
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let now = OffsetDateTime::now_utc();
        let mut line = Line::default();
        event.record(&mut line);
        writeln!(
            writer,
            "{:02}:{:02}:{:02}.{:03}Z {:5} {}",
            now.hour(),
            now.minute(),
            now.second(),
            now.millisecond(),
            event.metadata().level().as_str(),
            line.0
        )
    }
}

fn subscriber(log: File) -> impl Subscriber + Send + Sync {
    let targets = std::env::var("RUST_LOG")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| Targets::new().with_default(LevelFilter::INFO));
    let text = Mutex::new(log)
        .and(io::stderr.with_filter(move |m| targets.would_enable(m.target(), m.level())));
    tracing_subscriber::registry()
        .with(
            subscriber::layer()
                .event_format(Compact)
                .with_ansi(false)
                .with_writer(text),
        )
        .with(filter_fn(|meta| {
            matches!(
                meta.target(),
                "covnnl::run" | "covnnl::call" | "covnnl::attempt"
            )
        }))
}

pub(super) fn record(
    project: &Path,
    task: &str,
    execute: impl FnOnce(&str) -> Result<(Value, u8)>,
) -> Result<u8> {
    let stamp = OffsetDateTime::now_utc().format(format_description!(
        "[year][month][day]-[hour][minute][second]-[subsecond digits:9]"
    ))?;
    let id = format!("{stamp}-{}", std::process::id());
    let root = project.join(RUNS);
    fs::create_dir_all(&root)?;
    let dir = root.join(&id);
    fs::create_dir(&dir)?;
    let path = dir.join("agent.log");
    let log = File::create_new(&path)?;
    let started = Instant::now();
    let name = project.file_name().unwrap_or_default().to_string_lossy();
    tracing::subscriber::with_default(subscriber(log), || {
        let _span = info_span!(target: "covnnl::run", "agent", run_id = %id, project = %name, task)
            .entered();
        info!(target: "covnnl::run", project = name.as_ref(), task, log = path.to_string_lossy().as_ref(), "搜索开始");
        let result = execute(&id);
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let (report, code) = result.inspect_err(|_| {
            error!(target: "covnnl::run", status = 2, elapsed_ms, "执行失败，详细错误见终端");
        })?;
        let cost = &report["cost"];
        if cost["model_calls"].as_u64().is_some_and(|n| n > 0) {
            let usd = cost["model_usd"].as_f64().map(|n| format!("{n:.8}"));
            info!(target: "covnnl::run",
                input_tokens = cost["input_tokens"].as_u64(),
                output_tokens = cost["output_tokens"].as_u64(),
                priced_calls = cost["priced_calls"].as_u64(),
                model_usd = usd.as_deref().unwrap_or("unknown"), "模型用量");
        }
        info!(target: "covnnl::run", status = code,
            reason = report["stop_reason"].as_str(),
            best_ns = report["best_candidate"]["makespan_ns"].as_u64(),
            calls = report["calls"].as_array().map(Vec::len), elapsed_ms, "搜索结束");
        Ok(code)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn log_keeps_each_event_on_one_line_and_excludes_raw_payloads() {
        let project = tempfile::tempdir().unwrap();
        let mut dir = project.path().join(RUNS);
        record(project.path(), "grad_sync", |id| {
            dir.push(id);
            tracing::debug!(target: "covnnl::call", number = 1, model = "test\nmodel", "模型返回");
            tracing::debug!(target: "covnnl::attempt", number = 1, "候选评估");
            tracing::warn!(target: "http", "sensitive payload");
            Ok((json!({"attempts":[{"proposal":"sensitive payload"}]}), 0))
        })
        .unwrap();
        let text = fs::read_to_string(dir.join("agent.log")).unwrap();
        assert_eq!(text.lines().count(), 4);
        assert!(text.contains("task=grad_sync") && text.contains(r"test\nmodel"));
        assert_eq!(text.matches("number=1").count(), 2);
        assert!(!text.contains("sensitive payload"));
    }

    #[test]
    fn failed_run_preserves_log_without_raw_error() {
        let project = tempfile::tempdir().unwrap();
        let mut dir = project.path().join(RUNS);
        assert!(record(project.path(), "bad", |id| {
            dir.push(id);
            Err("sensitive error".into())
        })
        .is_err());
        let text = fs::read_to_string(dir.join("agent.log")).unwrap();
        assert!(text.contains("ERROR") && text.contains("status=2"));
        assert!(!text.contains("sensitive error"));
    }
}
