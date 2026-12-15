//! Resolve a search configuration and any per-island model files once per run.
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    num::NonZeroUsize,
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    model: Option<Model>,
    #[serde(default, deserialize_with = "read_api_key")]
    api_key: Option<String>,
    #[serde(default)]
    search: Settings,
}

// Omitted means a service without authentication. An empty field disables this endpoint.
fn read_api_key<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    Ok(Some(Option::<String>::deserialize(de)?.unwrap_or_default()))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Settings {
    islands: Option<Islands>,
    rounds_per_stage: Option<NonZeroUsize>,
    model_calls: Option<usize>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Islands {
    Shared(NonZeroUsize),
    Individual(Vec<Option<String>>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Model {
    pub model_name: String,
    pub model_kwargs: Options,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Options {
    pub api_base: String,
    pub timeout: Option<u64>,
    pub reasoning_effort: Option<String>,
    pub temperature: Option<f64>,
    pub service_tier: Option<String>,
}

pub(crate) struct Endpoint {
    pub model: Model,
    pub api_key: Option<String>,
}

pub struct Config {
    pub(crate) endpoints: BTreeMap<PathBuf, Endpoint>,
    pub(crate) islands: Vec<PathBuf>,
    pub(crate) rounds: usize,
    pub(crate) budget: usize,
    path: PathBuf,
}

fn read(path: &Path) -> Result<File, String> {
    let data = fs::read(path).map_err(|err| format!("{}: {err}", path.display()))?;
    serde_yaml_ng::from_slice(&data).map_err(|err| format!("{}: {err}", path.display()))
}

impl Config {
    /// Paths in the island list are relative to the main configuration.
    pub fn load(path: &Path, calls: Option<usize>) -> Result<Self, String> {
        let mut main = read(path)?;
        let settings = std::mem::take(&mut main.search);
        let rounds = settings.rounds_per_stage.map_or(2, NonZeroUsize::get);
        let islands = match settings.islands {
            None => vec![path.to_owned(); 3],
            Some(Islands::Shared(count)) => vec![path.to_owned(); count.get()],
            Some(Islands::Individual(paths)) => paths
                .into_iter()
                .map(|item| match item {
                    None => Ok(path.to_owned()),
                    Some(name) if !name.trim().is_empty() => {
                        Ok(path.parent().unwrap_or(Path::new(".")).join(name))
                    }
                    _ => Err("search.islands 需要有效的模型配置路径"),
                })
                .collect::<Result<Vec<_>, _>>()?,
        };
        if islands.is_empty() {
            return Err("search.islands 不能为空".into());
        }
        let budget = match calls.or(settings.model_calls) {
            Some(n) => n,
            None => islands
                .len()
                .checked_mul(rounds)
                .and_then(|n| n.checked_mul(2))
                .ok_or("search.model_calls 超出范围")?,
        };
        let mut endpoints = BTreeMap::new();
        for file in &islands {
            if endpoints.contains_key(file) {
                continue;
            }
            let (model, api_key) = if file == path {
                (main.model.take(), main.api_key.take())
            } else {
                let nested = read(file)?;
                (nested.model, nested.api_key)
            };
            let mut model = model.ok_or_else(|| format!("{} 缺少 model", file.display()))?;
            model.model_name = model
                .model_name
                .trim()
                .trim_start_matches("openai/")
                .to_owned();
            let opts = &model.model_kwargs;
            if model.model_name.is_empty() || opts.timeout == Some(0) {
                return Err(format!("{} 的 model_name 或 timeout 无效", file.display()));
            }
            let url = reqwest::Url::parse(&opts.api_base)
                .map_err(|_| format!("{} 的 api_base 无效", file.display()))?;
            if !matches!(url.scheme(), "http" | "https")
                || url.query().is_some()
                || url.fragment().is_some()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err("api_base 须为不含凭据、查询参数或片段的 HTTP(S) 服务地址".into());
            }
            endpoints.insert(file.clone(), Endpoint { model, api_key });
        }
        Ok(Self {
            endpoints,
            islands,
            rounds,
            budget,
            path: path.to_owned(),
        })
    }

    /// All input paths are protected against accidental report overwrites.
    pub fn input_files(&self) -> impl Iterator<Item = &Path> {
        std::iter::once(self.path.as_path()).chain(self.endpoints.keys().map(PathBuf::as_path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const TEMPLATE: &str = include_str!("../../work/agent-config/default.example.yaml");

    #[test]
    fn example_config_and_budget_override() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("main.yaml");
        fs::write(&path, TEMPLATE).unwrap();
        let config = Config::load(&path, None).unwrap();
        assert_eq!(
            (config.islands.len(), config.rounds, config.budget),
            (3, 4, 24)
        );
        assert_eq!(
            config.endpoints[&path].api_key.as_deref(),
            Some("your-api-key")
        );
        assert_eq!(Config::load(&path, Some(1)).unwrap().budget, 1);
    }

    #[test]
    fn island_files_resolve_relative_to_main() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let other = dir.path().join("other.yaml");
        fs::write(&other, TEMPLATE.replace("your-api-key", "island-test")).unwrap();
        fs::write(
            &path,
            TEMPLATE.replace("islands: 3", "islands: [null, other.yaml, null]"),
        )
        .unwrap();
        let config = Config::load(&path, None).unwrap();
        assert_eq!(
            config.endpoints[&other].api_key.as_deref(),
            Some("island-test")
        );
        assert_eq!(
            config.endpoints[&path].api_key.as_deref(),
            Some("your-api-key")
        );
        assert_eq!(config.islands, [path.clone(), other, path]);
        assert_eq!(config.endpoints.len(), 2);
    }

    #[test]
    fn rejects_invalid_search_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        for bad in [
            "islands: 0",
            "islands: []",
            "islands: [' ']",
            "islands: false",
            "rounds_per_stage: 0",
            "model_calls: -1",
            "typo: 1",
        ] {
            fs::write(
                &path,
                format!(
                    "{}search: {{{bad}}}",
                    TEMPLATE.split("search:").next().unwrap()
                ),
            )
            .unwrap();
            assert!(Config::load(&path, None).is_err(), "{bad}");
        }
    }
}
