//! Command-line and JSON Lines interfaces to the Rust kernel.
pub mod arguments;
pub mod cli;
mod project;

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::io::{BufRead, Write};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// One reply per input line. A malformed request leaves the session usable.
fn serve_json_lines<T: DeserializeOwned>(
    input: impl BufRead,
    stdout: &mut dyn Write,
    mut dispatch: impl FnMut(T) -> Result<(Value, bool)>,
) -> Result<()> {
    for line in input.lines() {
        let result = serde_json::from_str(&line?)
            .map_err(Into::into)
            .and_then(&mut dispatch);
        let (reply, done) = match result {
            Ok((value, done)) => (json!({"ok":true,"value": value}), done),
            Err(error) => (json!({"ok":false,"error": error.to_string()}), false),
        };
        serde_json::to_writer(&mut *stdout, &reply)?;
        writeln!(stdout)?;
        stdout.flush()?;
        if done {
            break;
        }
    }
    Ok(())
}
