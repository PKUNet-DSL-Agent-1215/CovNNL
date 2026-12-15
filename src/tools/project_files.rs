//! Find and load named project files.
use super::output_files::{write_atomic, Outputs};
use serde::{
    de::{self, Deserialize, DeserializeOwned, Deserializer, MapAccess, SeqAccess, Visitor},
    Serialize,
};
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeMap,
    fmt, fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

const DOCUMENT_EXTENSIONS: &[&str] = &["yml", "yaml", "json"];

pub const DEFAULT_WORK_DIR: &str = "work";
pub const DEFAULT_PROJECT: &str = "demo";
const PROJECT_DIR: &str = "project";

#[derive(Serialize)]
pub struct Catalog {
    pub config_dir: PathBuf,
    #[serde(skip)]
    shared_profiles: PathBuf,
    pub topologies: BTreeMap<String, PathBuf>,
    pub plans: BTreeMap<String, PathBuf>,
    pub tasks: BTreeMap<String, PathBuf>,
    pub algorithms: BTreeMap<String, PathBuf>,
}

impl Catalog {
    pub fn project(work: &Path, name: &str) -> Result<Self, String> {
        if Path::new(name).file_name() != Some(std::ffi::OsStr::new(name)) {
            return Err(format!("invalid project name {name:?}"));
        }
        let root = fs::canonicalize(work).map_err(|error| file_error(work, error))?;
        let projects = root.join(PROJECT_DIR);
        let project = projects.join(name);
        let directory = fs::canonicalize(&project).map_err(|error| file_error(&project, error))?;
        if !directory.starts_with(&projects) || directory == projects {
            return Err(format!(
                "project {name:?} is outside {}",
                projects.display()
            ));
        }
        Self::from_directory(directory, root.join("hardware/profiles"))
    }

    pub fn open(root: &Path) -> Result<Self, String> {
        let config_dir = fs::canonicalize(root).map_err(|error| file_error(root, error))?;
        // A standalone --config-dir can still refer to the default workspace's hardware.
        let work = config_dir
            .parent()
            .filter(|parent| parent.ends_with(PROJECT_DIR))
            .and_then(Path::parent)
            .unwrap_or_else(|| Path::new(DEFAULT_WORK_DIR));
        let shared_profiles = work.join("hardware/profiles");
        Self::from_directory(config_dir, shared_profiles)
    }

    fn from_directory(config_dir: PathBuf, shared_profiles: PathBuf) -> Result<Self, String> {
        if !config_dir.is_dir() {
            return Err(format!(
                "{} is not a configuration directory",
                config_dir.display()
            ));
        }
        Ok(Self {
            topologies: entries(&config_dir.join("topologies"), DOCUMENT_EXTENSIONS)?,
            plans: entries(&config_dir.join("plans"), &["json"])?,
            tasks: entries(&config_dir.join("tasks"), DOCUMENT_EXTENSIONS)?,
            algorithms: entries(&config_dir.join("algorithms"), &["json"])?,
            config_dir,
            shared_profiles,
        })
    }

    pub fn topology_path(&self, name: &str) -> Result<&Path, String> {
        self.topologies
            .get(name)
            .map(PathBuf::as_path)
            .ok_or_else(|| format!("unknown topology {name:?} in {}", self.config_dir.display()))
    }

    pub fn plan_path(&self, name: &str) -> Result<&Path, String> {
        self.plans
            .get(name)
            .map(PathBuf::as_path)
            .ok_or_else(|| format!("unknown plan {name:?} in {}", self.config_dir.display()))
    }

    pub fn task_path(&self, name: &str) -> Result<&Path, String> {
        self.tasks.get(name).map(PathBuf::as_path).ok_or_else(|| {
            format!(
                "expected comm-task/v2 YAML or JSON for task {name:?} in {}",
                self.config_dir.display()
            )
        })
    }

    pub(crate) fn profile_path(&self, name: &str) -> Result<PathBuf, String> {
        let local = self.config_dir.join("profiles");
        for folder in [&local, &self.shared_profiles] {
            let matches: Vec<_> = DOCUMENT_EXTENSIONS
                .iter()
                .map(|ext| folder.join(format!("{name}.{ext}")))
                .filter(|p| p.is_file())
                .collect();
            match matches.as_slice() {
                [path] => return Ok(path.clone()),
                [] => {}
                _ => return Err(format!("{}/{}: duplicate files", folder.display(), name)),
            }
        }
        Err(format!(
            "cluster.profile: expected a YAML or JSON file for {name:?}"
        ))
    }

    pub fn algorithm_path(&self, name: &str) -> Result<&Path, String> {
        self.algorithms
            .get(name)
            .map(PathBuf::as_path)
            .ok_or_else(|| {
                let available = self
                    .algorithms
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>();
                format!(
                    "unknown algorithm {name:?} in {}. Available algorithms: {}",
                    self.config_dir.display(),
                    available.join(", ")
                )
            })
    }

    pub(crate) fn save_algorithm(
        &mut self,
        name: &str,
        source: &str,
        replace: bool,
        outputs: &mut Outputs,
    ) -> Result<(), String> {
        if !valid_name(name) || source.trim().is_empty() {
            return Err("supply a valid draft name and nonempty algorithm source".into());
        }
        let folder = self.config_dir.join("algorithms");
        fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
        let folder = fs::canonicalize(folder).map_err(|error| error.to_string())?;
        if !folder.starts_with(&self.config_dir) || folder == self.config_dir {
            return Err("algorithm directory must be inside the project".into());
        }
        let path = folder.join(format!("{name}.json"));
        outputs
            .protect(&[&path])
            .map_err(|error| error.to_string())?;
        write_atomic(&path, replace, |writer| {
            Ok(writer.write_all(source.as_bytes())?)
        })
        .map_err(|error| format!("save draft {name:?}: {error}"))?;
        self.algorithms.insert(name.into(), path);
        Ok(())
    }
}

pub fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_alphanumeric())
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn entries(folder: &Path, extensions: &[&str]) -> Result<BTreeMap<String, PathBuf>, String> {
    let mut configs = BTreeMap::new();
    let files = match fs::read_dir(folder) {
        Ok(files) => files,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(configs),
        Err(error) => return Err(file_error(folder, error)),
    };
    for entry in files {
        let path = entry.map_err(|error| file_error(folder, error))?.path();
        let extension = path.extension().and_then(|value| value.to_str());
        if !extension.is_some_and(|extension| extensions.contains(&extension)) || !path.is_file() {
            continue;
        }
        let name = path
            .file_stem()
            .and_then(|value| value.to_str())
            .ok_or_else(|| format!("configuration name must be UTF-8: {}", path.display()))?
            .to_owned();
        if let Some(previous) = configs.insert(name.clone(), path.clone()) {
            return Err(format!(
                "duplicate configuration {name:?}: {} and {}",
                previous.display(),
                path.display()
            ));
        }
    }
    Ok(configs)
}

// Tasks, topology documents and hardware profiles share the same YAML/JSON
// reader. Reject duplicate keys before normalization or schema validation.
struct Document(Value);

impl<'de> Deserialize<'de> for Document {
    fn deserialize<D: Deserializer<'de>>(reader: D) -> Result<Self, D::Error> {
        struct DocumentVisitor;

        impl<'de> Visitor<'de> for DocumentVisitor {
            type Value = Document;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "a JSON-compatible value")
            }

            fn visit_bool<E: de::Error>(self, value: bool) -> Result<Document, E> {
                Ok(Document(value.into()))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Document, E> {
                Ok(Document(value.into()))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Document, E> {
                Ok(Document(value.into()))
            }

            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Document, E> {
                if !value.is_finite() {
                    return Err(E::custom("expected a finite number"));
                }
                if value.fract() == 0.0 {
                    if (0.0..2_f64.powi(64)).contains(&value) {
                        return Ok(Document((value as u64).into()));
                    }
                    if ((i64::MIN as f64)..0.0).contains(&value) {
                        return Ok(Document((value as i64).into()));
                    }
                }
                Ok(Document(json!(value)))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Document, E> {
                Ok(Document(value.into()))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Document, E> {
                Ok(Document(Value::Null))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Document, A::Error> {
                let mut values = Vec::new();
                while let Some(Document(value)) = items.next_element()? {
                    values.push(value);
                }
                Ok(Document(Value::Array(values)))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut items: A) -> Result<Document, A::Error> {
                let mut fields = Map::new();
                while let Some((Document(key), Document(value))) = items.next_entry()? {
                    let key = match key {
                        Value::String(text) => text,
                        Value::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
                        _ => return Err(de::Error::custom("expected a string or rank key")),
                    };
                    if fields.insert(key.clone(), value).is_some() {
                        return Err(de::Error::custom(format!("duplicate key {key:?}")));
                    }
                }
                Ok(Document(Value::Object(fields)))
            }
        }

        reader.deserialize_any(DocumentVisitor)
    }
}

pub(crate) fn read_document(path: &Path) -> Result<Value, String> {
    let doc: Document = if path.extension().is_some_and(|ext| ext == "json") {
        read_json(path)?
    } else {
        read_yaml(path)?
    };
    Ok(doc.0)
}

pub(crate) fn read_yaml<T: DeserializeOwned>(path: &Path) -> Result<T, String> {
    let bytes = fs::read(path).map_err(|error| file_error(path, error))?;
    serde_yaml_ng::from_slice(&bytes).map_err(|error| file_error(path, error))
}

pub(crate) fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, String> {
    let bytes = fs::read(path).map_err(|error| file_error(path, error))?;
    serde_json::from_slice(&bytes).map_err(|error| file_error(path, error))
}

pub(crate) fn load_source(path: &Path) -> Result<String, String> {
    fs::read_to_string(path).map_err(|error| file_error(path, error))
}

fn file_error(path: &Path, error: impl std::fmt::Display) -> String {
    format!("{}: {error}", path.display())
}
