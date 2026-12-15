//! Stream traces and publish completed CLI documents.
use std::{
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, ErrorKind, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub struct Outputs {
    pub document: Option<PathBuf>,
    pub trace: Option<PathBuf>,
    protection_error: Option<String>,
}

impl Outputs {
    pub fn new(document: Option<&str>, trace: Option<&str>, inputs: &[&Path]) -> Result<Self> {
        let document = document
            .filter(|path| *path != "-")
            .map(destination)
            .transpose()?;
        let trace = trace.map(destination).transpose()?;
        if let (Some(document), Some(trace)) = (&document, &trace) {
            if same_file(document, trace)? {
                return Err("result and trace require different output paths".into());
            }
        }
        let mut outputs = Self {
            document,
            trace,
            protection_error: None,
        };
        outputs.protect(inputs)?;
        Ok(outputs)
    }

    pub fn protect(&mut self, inputs: &[&Path]) -> Result<()> {
        if let Some(error) = &self.protection_error {
            return Err(error.clone().into());
        }
        let checked = self.check_inputs(inputs);
        if let Err(error) = &checked {
            self.protection_error = Some(error.to_string());
        }
        checked
    }

    fn check_inputs(&self, inputs: &[&Path]) -> Result<()> {
        for path in self.document.iter().chain(self.trace.iter()) {
            for input in inputs {
                if same_file(path, input)? {
                    return Err(format!("output would replace input {}", input.display()).into());
                }
            }
        }
        Ok(())
    }

    pub fn write(
        &self,
        stdout: &mut dyn Write,
        body: impl FnOnce(&mut dyn Write) -> Result<()>,
    ) -> Result<()> {
        if let Some(error) = &self.protection_error {
            return Err(error.clone().into());
        }
        let write = |writer: &mut dyn Write| {
            body(writer)?;
            writer.write_all(b"\n")?;
            writer.flush()?;
            Ok(())
        };
        let Some(path) = &self.document else {
            return write(stdout);
        };
        if path.metadata().is_ok_and(|entry| !entry.is_file()) {
            return write(&mut OpenOptions::new().write(true).open(path)?);
        }

        write_atomic(path, true, write)
    }
}

pub fn write_atomic(
    path: &Path,
    replace: bool,
    body: impl FnOnce(&mut dyn Write) -> Result<()>,
) -> Result<()> {
    let (temporary, file) = Temporary::next_to(path)?;
    let mut writer = BufWriter::with_capacity(256 * 1024, file);
    body(&mut writer)?;
    writer.flush()?;
    drop(writer);
    if replace {
        fs::rename(&temporary.0, path)?;
    } else {
        fs::hard_link(&temporary.0, path)?;
    }
    Ok(())
}

fn destination(name: &str) -> Result<PathBuf> {
    let path = Path::new(name);
    let file_name = path
        .file_name()
        .ok_or_else(|| format!("invalid output path {name:?}"))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent).map_err(|error| format!("{}: {error}", parent.display()))?;
    match fs::canonicalize(path) {
        Ok(path) if path.is_dir() => Err(format!("{} is a directory", path.display()).into()),
        Ok(path) => Ok(path),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if fs::symlink_metadata(path).is_ok_and(|entry| entry.file_type().is_symlink()) {
                return Err(
                    format!("output has a missing symlink target: {}", path.display()).into(),
                );
            }
            Ok(fs::canonicalize(parent)?.join(file_name))
        }
        Err(error) => Err(format!("{}: {error}", path.display()).into()),
    }
}

fn same_file(path: &Path, other: &Path) -> io::Result<bool> {
    if path == other {
        return Ok(true);
    }
    match fs::canonicalize(other) {
        Ok(other) if path == other => return Ok(true),
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    }
    #[cfg(unix)]
    if let Ok(destination) = path.metadata() {
        use std::os::unix::fs::MetadataExt;
        let input = other.metadata()?;
        return Ok((destination.dev(), destination.ino()) == (input.dev(), input.ino()));
    }
    Ok(false)
}

struct Temporary(PathBuf);
impl Temporary {
    fn next_to(destination: &Path) -> io::Result<(Self, File)> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let index = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!(".covnnl-{}-{index}.tmp", std::process::id());
            let path = destination.with_file_name(name);
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => return Ok((Self(path), file)),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
    }
}
impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Delay truncation until the validated simulator actually produces a batch.
pub struct TraceFile<'a> {
    path: &'a Path,
    file: Option<File>,
}
impl<'a> TraceFile<'a> {
    pub fn new(path: &'a Path) -> Self {
        Self { path, file: None }
    }
}
impl Write for TraceFile<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.file.is_none() {
            self.file = Some(File::create(self.path)?);
        }
        self.file.as_mut().unwrap().write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().map_or(Ok(()), Write::flush)
    }
}
