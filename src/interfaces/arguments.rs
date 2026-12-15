//! Command-line options shared by the CLI and Agent session.
use crate::{simulation::Model, tools::project_files};
use std::{collections::HashMap, path::Path};

const PROJECT_OPTIONS: &[&str] = &["--project", "--work-dir", "--config-dir"];

pub struct Arguments<'a> {
    pub positional: Vec<&'a str>,
    options: HashMap<&'a str, Vec<&'a str>>,
}

impl<'a> Arguments<'a> {
    pub fn parse_project(
        args: &'a [String],
        values: &[&str],
        switches: &[&str],
    ) -> Result<Self, String> {
        let values = [values, PROJECT_OPTIONS].concat();
        Self::parse(args, &values, switches)
    }

    pub fn parse(args: &'a [String], values: &[&str], switches: &[&str]) -> Result<Self, String> {
        Self::parse_repeating(args, values, switches, &[])
    }

    pub fn parse_repeating(
        args: &'a [String],
        values: &[&str],
        switches: &[&str],
        repeated: &[&str],
    ) -> Result<Self, String> {
        let mut result = Self {
            positional: vec![],
            options: HashMap::new(),
        };
        let mut args = args.iter().map(String::as_str);
        while let Some(arg) = args.next() {
            if arg == "--" {
                result.positional.extend(args);
                break;
            }
            if !arg.starts_with("--") {
                result.positional.push(arg);
                continue;
            }
            let value = if values.contains(&arg) {
                Some(
                    args.next()
                        .filter(|value| !value.starts_with("--"))
                        .ok_or_else(|| format!("missing value for {arg}"))?,
                )
            } else if switches.contains(&arg) {
                None
            } else {
                return Err(format!("unknown option {arg}"));
            };
            if !repeated.contains(&arg) && result.options.contains_key(arg) {
                return Err(format!("repeated option {arg}"));
            }
            result.options.entry(arg).or_default().extend(value);
        }
        Ok(result)
    }

    pub fn value(&self, option: &str) -> Option<&'a str> {
        self.values(option).first().copied()
    }

    pub fn values(&self, option: &str) -> &[&'a str] {
        self.options.get(option).map_or(&[], Vec::as_slice)
    }

    pub fn has(&self, option: &str) -> bool {
        self.options.contains_key(option)
    }

    pub fn selects_project(&self) -> bool {
        PROJECT_OPTIONS.iter().any(|name| self.has(name))
    }

    pub(crate) fn work_dir(&self) -> &Path {
        Path::new(
            self.value("--work-dir")
                .unwrap_or(project_files::DEFAULT_WORK_DIR),
        )
    }

    pub fn catalog(&self) -> Result<project_files::Catalog, String> {
        if let Some(directory) = self.value("--config-dir") {
            if self.has("--project") || self.has("--work-dir") {
                return Err("use --config-dir or --project/--work-dir".into());
            }
            return project_files::Catalog::open(Path::new(directory));
        }
        project_files::Catalog::project(
            self.work_dir(),
            self.value("--project")
                .unwrap_or(project_files::DEFAULT_PROJECT),
        )
    }
}

pub fn model(name: Option<&str>) -> Result<Model, String> {
    match name.unwrap_or("congestion_aware") {
        "congestion_aware" => Ok(Model::CongestionAware),
        "congestion_unaware" => Ok(Model::CongestionUnaware),
        name => Err(format!("unknown model: {name}")),
    }
}
