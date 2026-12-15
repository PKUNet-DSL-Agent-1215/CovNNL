//! Create, edit and inspect JSON schedule drafts.
use super::{decode, session::Session, Tool};
use crate::{
    collective::{
        schedule::{Strategy, Template},
        Algorithm,
    },
    tools::project_files::load_source,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::fmt::Write;

pub(super) const WRITE: Tool = Tool {
    name: "write_algorithm",
    execute: Session::write_algorithm,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteInput {
    name: String,
    source: Option<String>,
    from: Option<String>,
}

impl Session {
    fn write_algorithm(&mut self, input: Value) -> Result<Value, String> {
        let input: WriteInput = decode(&input)?;
        let bare = input.source.is_none() && input.from.is_none();
        let source = input.source.filter(|source| !source.trim().is_empty());
        let from = input.from.filter(|name| !name.trim().is_empty());
        let source = match (source, from) {
            (Some(source), None) => source,
            (None, Some(name)) => self.algorithm_source(&name)?,
            (None, None) if bare => {
                serde_json::to_string_pretty(&Template::new(Strategy::Direct, 0))
                    .map_err(|error| error.to_string())?
            }
            _ => return Err("provide exactly one of source or from".into()),
        };
        self.save_draft(&input.name, &source)?;
        Ok(draft_result(&input.name, &source, 1))
    }

    pub(super) fn algorithm_source(&self, name: &str) -> Result<String, String> {
        load_source(self.catalog.algorithm_path(name)?)
    }

    pub(super) fn save_draft(&mut self, name: &str, source: &str) -> Result<(), String> {
        let draft = self.drafts.contains(name);
        if !draft && self.catalog.algorithms.contains_key(name) {
            return Err(format!("project algorithm {name:?} belongs to the project. Use write_algorithm with from={name:?} and a new draft name."));
        }
        self.catalog
            .save_algorithm(name, source, draft, &mut self.outputs)?;
        self.drafts.insert(name.into());
        Ok(())
    }
}

fn draft_result(name: &str, source: &str, change_line: usize) -> Value {
    let lines: Vec<_> = source.lines().collect();
    let start = change_line.saturating_sub(5).max(1);
    let end = (change_line + 5).min(lines.len());
    let numbered = numbered(&lines, start, end);
    let issue = Algorithm::parse(source).err();
    let status = if issue.is_some() { "failed" } else { "ok" };
    let text = match &issue {
        Some((Some(line), detail)) => {
            format!("{name} · 已保存 · 第 {line} 行 · {detail}\n{numbered}")
        }
        Some((None, detail)) => format!("{name} · 已保存 · {detail}\n{numbered}"),
        None => format!("{name} · 已保存 · 静态检查通过\n{numbered}"),
    };
    json!({
        "name": name, "total_lines": lines.len(), "check": status,
        "line": issue.as_ref().and_then(|(line, _)| *line),
        "reason": issue.as_ref().map(|(_, reason)| reason),
        "numbered_source": numbered, "text": text.trim_end()
    })
}

pub(super) const EDIT: Tool = Tool {
    name: "edit_algorithm",
    execute: Session::edit_algorithm,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditInput {
    name: String,
    old: Option<String>,
    start_line: Option<usize>,
    end_line: Option<usize>,
    new: String,
}

impl Session {
    fn edit_algorithm(&mut self, input: Value) -> Result<Value, String> {
        let input: EditInput = decode(&input)?;
        if !self.drafts.contains(&input.name) {
            return Err(format!("{} is not a draft in this session. Copy the project algorithm first with write_algorithm and from.", input.name));
        }
        let mut source = self.algorithm_source(&input.name)?;
        let mut replacement = input.new;
        let (start, end, line) = match (input.old.as_deref(), input.start_line, input.end_line) {
            (Some(old), None, None) => text_range(&source, old)?,
            (None, Some(first), Some(last)) => {
                let (start, end) = line_range(&source, first, last)?;
                if let (Some(base), Some(indent)) = (
                    common_indent(&source[start..end]),
                    common_indent(&replacement),
                ) {
                    if base != indent {
                        replacement = replacement
                            .split_inclusive('\n')
                            .map(|line| {
                                if line.trim().is_empty() {
                                    line.to_owned()
                                } else {
                                    format!("{base}{}", &line[indent.len()..])
                                }
                            })
                            .collect();
                    }
                }
                if !replacement.is_empty()
                    && !replacement.ends_with('\n')
                    && source[..end].ends_with('\n')
                {
                    replacement.push_str(if source[..end].ends_with("\r\n") {
                        "\r\n"
                    } else {
                        "\n"
                    });
                }
                (start, end, first)
            }
            _ => return Err("provide old or both start_line and end_line".into()),
        };
        source.replace_range(start..end, &replacement);
        self.save_draft(&input.name, &source)?;
        let mut result = draft_result(&input.name, &source, line);
        if let Some(parent) = self.best_run_id.filter(|_| result["check"] == "ok") {
            let finding = &self.runs[parent - 1].result["diagnosis"]["findings"][0];
            if let Some(target) = finding["id"].as_str() {
                let text = result["text"].as_str().unwrap_or_default();
                let example =
                    json!({"algorithm": input.name, "parent_run_id": parent, "target": target});
                result["text"] = json!(format!(
                    "{text}\n对照当前最优的第一发现时，补充 hypothesis 并调用 evaluate {example}"
                ));
            }
        }
        Ok(result)
    }
}

fn common_indent(text: &str) -> Option<&str> {
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| &line[..line.len() - line.trim_start_matches([' ', '\t']).len()])
        .min_by_key(|indent| indent.len())
}

fn text_range(source: &str, old: &str) -> Result<(usize, usize, usize), String> {
    let mut matches = source.match_indices(old);
    let Some((start, _)) = matches.next() else {
        return Err("old occurs 0 times. Use the numbered source with start_line and end_line, or provide the exact unnumbered text.".into());
    };
    let count = 1 + matches.count();
    if count > 1 {
        return Err(format!(
            "old occurs {count} times. Include adjacent lines to identify a single location."
        ));
    }
    let line = 1 + source.as_bytes()[..start]
        .iter()
        .filter(|&&b| b == b'\n')
        .count();
    Ok((start, start + old.len(), line))
}

fn line_range(source: &str, first: usize, last: usize) -> Result<(usize, usize), String> {
    if first == 0 || last < first {
        return Err("line ranges start at 1 and end_line must be at or after start_line".into());
    }
    let mut lines = source.split_inclusive('\n');
    let start = lines.by_ref().take(first - 1).map(str::len).sum::<usize>();
    let mut end = start;
    for number in first..=last {
        let line = lines.next().ok_or_else(|| {
            format!("no line {number}; use view_algorithm for the available lines")
        })?;
        end += line.len();
    }
    Ok((start, end))
}

pub(super) const VIEW: Tool = Tool {
    name: "view_algorithm",
    execute: Session::view_algorithm,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewInput {
    name: String,
    start_line: Option<usize>,
    end_line: Option<usize>,
}

impl Session {
    fn view_algorithm(&mut self, input: Value) -> Result<Value, String> {
        let input: ViewInput = decode(&input)?;
        let source = self.algorithm_source(&input.name)?;
        let lines: Vec<_> = source.lines().collect();
        let start = input.start_line.unwrap_or(1);
        let cap = start.saturating_add(119);
        let requested_end = input.end_line.unwrap_or(cap);
        if start == 0 || requested_end < start {
            return Err(
                "line ranges start at 1 and end_line must be at or after start_line".into(),
            );
        }
        let end = requested_end.min(cap).min(lines.len());
        let body = numbered(&lines, start, end);
        let next = (end < lines.len()).then_some(end + 1);
        let mut text = body.clone();
        let _ = write!(text, "共 {} 行", lines.len());
        if let Some(line) = next {
            let _ = write!(text, " · 下一段 start_line={line}");
        }
        Ok(json!({
            "name": input.name, "start_line": start, "end_line": end,
            "total_lines": lines.len(), "next_start_line": next, "numbered_source": body, "text": text
        }))
    }
}

fn numbered(lines: &[&str], start: usize, end: usize) -> String {
    let mut text = String::new();
    for (line, source) in (start..=end).zip(lines.iter().skip(start - 1)) {
        let _ = writeln!(text, "{line} {source}");
    }
    text
}
