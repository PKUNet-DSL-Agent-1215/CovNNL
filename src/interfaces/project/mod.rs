//! Interactive project tools for editing drafts, inspecting plans and comparing runs.
mod analysis;
mod check;
mod drafts;
mod evaluate;
mod runs;
mod session;

use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;
use session::Session;
use std::io::{BufRead, Write};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    tool: String,
    input: Value,
}

struct Tool {
    name: &'static str,
    execute: fn(&mut Session, Value) -> Result<Value, String>,
}

const TASK_TOOLS: &[Tool] = &[
    evaluate::EVALUATE,
    check::CHECK,
    analysis::ANALYZE,
    runs::RUNS,
    evaluate::VERIFY,
    runs::RESULT,
    drafts::WRITE,
    drafts::EDIT,
    drafts::VIEW,
];
const PLAN_TOOLS: &[Tool] = &[
    analysis::SIMULATE,
    analysis::ANALYZE,
    runs::RUNS,
    runs::RESULT,
];

pub(super) fn serve(
    args: &[String],
    input: impl BufRead,
    stdout: &mut dyn Write,
) -> super::Result<()> {
    let mut session = Session::open(args)?;
    super::serve_json_lines(input, stdout, |request| {
        Ok((session.dispatch(request)?, false))
    })
}

impl Session {
    fn tools(&self) -> impl Iterator<Item = &'static Tool> + '_ {
        let tools = if self.task.is_some() {
            TASK_TOOLS
        } else {
            PLAN_TOOLS
        };
        tools
            .iter()
            .filter(|tool| !self.optimize || tool.name != evaluate::VERIFY.name)
    }

    fn dispatch(&mut self, request: Request) -> Result<Value, String> {
        let Request { tool, input } = request;
        match tool.as_str() {
            "context" => self.context(),
            "finish" => self.finish(&input),
            _ => {
                let handler = self
                    .tools()
                    .find(|entry| entry.name == tool)
                    .ok_or_else(|| format!("unsupported tool {tool:?} in this session"))?;
                let mut value = (handler.execute)(self, input)?;
                if let Some(object) = value.as_object_mut() {
                    object.insert("progress".into(), self.progress());
                }
                Ok(value)
            }
        }
    }
}

fn decode<T: DeserializeOwned>(input: &Value) -> Result<T, String> {
    T::deserialize(input).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn tool_catalog_matches_the_registered_handlers() {
        let catalog: Vec<Value> = serde_json::from_str(include_str!("tools.json")).unwrap();
        let mut names = BTreeSet::new();
        for tool in &catalog {
            let name = tool["name"].as_str().unwrap();
            assert!(names.insert(name), "duplicate tool {name}");
            jsonschema::draft7::new(&tool["parameters"]).unwrap();
        }
        let registered = TASK_TOOLS
            .iter()
            .chain(PLAN_TOOLS)
            .map(|entry| entry.name)
            .collect();
        assert_eq!(names, registered);
    }
}
