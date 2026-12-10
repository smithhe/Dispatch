//! Deterministic OpenAPI v3.1 JSON exporter for `dispatch-server`.
//!
//! Usage:
//!   cargo run --locked -p dispatch-server --bin export-openapi
//!   cargo run --locked -p dispatch-server --bin export-openapi -- --output openapi/dispatch.v1.json
//!   cargo run --locked -p dispatch-server --bin export-openapi -- --stdout

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;

use anyhow::{Context, bail};
use dispatch_server::openapi::render_openapi_json;

const DEFAULT_OUTPUT_PATH: &str = "openapi/dispatch.v1.json";

enum OutputTarget {
    File(PathBuf),
    Stdout,
}

fn parse_args() -> anyhow::Result<Option<OutputTarget>> {
    let mut args = std::env::args().skip(1);
    let mut target: Option<OutputTarget> = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                println!(
                    "Usage: export-openapi [--output <path> | --stdout]\n\n\
                     Exports the canonical OpenAPI v3.1 JSON specification for dispatch-server.\n\
                     Defaults to writing `{DEFAULT_OUTPUT_PATH}`. Pass `--output -` or `--stdout`\n\
                     to write to standard output."
                );
                return Ok(None);
            }
            "--stdout" => {
                if target.is_some() {
                    bail!("specify at most one of --output or --stdout");
                }
                target = Some(OutputTarget::Stdout);
            }
            "-o" | "--output" => {
                if target.is_some() {
                    bail!("specify at most one of --output or --stdout");
                }
                let Some(path) = args.next() else {
                    bail!("{arg} requires a file path argument");
                };
                target = Some(parse_output_path(&path));
            }
            other => {
                if let Some(path) = other.strip_prefix("--output=") {
                    if target.is_some() {
                        bail!("specify at most one of --output or --stdout");
                    }
                    if path.is_empty() {
                        bail!("--output= requires a non-empty file path");
                    }
                    target = Some(parse_output_path(path));
                } else {
                    bail!("unexpected argument: {other} (run with --help for usage)");
                }
            }
        }
    }

    Ok(Some(target.unwrap_or_else(|| {
        OutputTarget::File(PathBuf::from(DEFAULT_OUTPUT_PATH))
    })))
}

fn parse_output_path(raw: &str) -> OutputTarget {
    if raw == "-" {
        OutputTarget::Stdout
    } else {
        OutputTarget::File(PathBuf::from(raw))
    }
}

fn main() -> anyhow::Result<()> {
    let Some(target) = parse_args()? else {
        return Ok(());
    };

    let rendered =
        render_openapi_json().context("failed to render canonical OpenAPI v3.1 JSON document")?;

    match target {
        OutputTarget::Stdout => {
            let mut stdout = io::stdout().lock();
            stdout
                .write_all(rendered.as_bytes())
                .context("failed to write OpenAPI JSON to stdout")?;
            stdout.flush().context("failed to flush stdout")?;
        }
        OutputTarget::File(path) => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent).with_context(|| {
                    format!("failed to create output directory {}", parent.display())
                })?;
            }
            fs::write(&path, rendered.as_bytes())
                .with_context(|| format!("failed to write OpenAPI JSON to {}", path.display()))?;
        }
    }

    Ok(())
}
