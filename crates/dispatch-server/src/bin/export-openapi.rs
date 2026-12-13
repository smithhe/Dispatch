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

#[derive(Debug, PartialEq, Eq)]
enum OutputTarget {
    File(PathBuf),
    Stdout,
}

fn parse_args_from<I, S>(args: I) -> anyhow::Result<Option<OutputTarget>>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut args = args.into_iter().map(Into::into);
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
                if path.trim().is_empty() {
                    bail!("{arg} requires a non-empty file path");
                }
                target = Some(parse_output_path(&path));
            }
            other => {
                if let Some(path) = other.strip_prefix("--output=") {
                    if target.is_some() {
                        bail!("specify at most one of --output or --stdout");
                    }
                    if path.trim().is_empty() {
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
    let Some(target) = parse_args_from(std::env::args().skip(1))? else {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_committed_openapi_path() {
        let target = parse_args_from(Vec::<String>::new()).expect("default args");
        assert_eq!(
            target,
            Some(OutputTarget::File(PathBuf::from(DEFAULT_OUTPUT_PATH)))
        );
    }

    #[test]
    fn supports_stdout_and_dash_output() {
        assert_eq!(
            parse_args_from(["--stdout"]).expect("stdout flag"),
            Some(OutputTarget::Stdout)
        );
        assert_eq!(
            parse_args_from(["-o", "-"]).expect("-o -"),
            Some(OutputTarget::Stdout)
        );
        assert_eq!(
            parse_args_from(["--output=-"]).expect("--output=-"),
            Some(OutputTarget::Stdout)
        );
    }

    #[test]
    fn supports_explicit_file_paths() {
        assert_eq!(
            parse_args_from(["-o", "tmp/spec.json"]).expect("-o path"),
            Some(OutputTarget::File(PathBuf::from("tmp/spec.json")))
        );
        assert_eq!(
            parse_args_from(["--output", "tmp/spec.json"]).expect("--output path"),
            Some(OutputTarget::File(PathBuf::from("tmp/spec.json")))
        );
        assert_eq!(
            parse_args_from(["--output=tmp/spec.json"]).expect("--output=path"),
            Some(OutputTarget::File(PathBuf::from("tmp/spec.json")))
        );
    }

    #[test]
    fn rejects_empty_or_whitespace_output_paths() {
        for args in [
            vec!["-o", ""],
            vec!["-o", "   "],
            vec!["--output", ""],
            vec!["--output", "\t"],
            vec!["--output="],
            vec!["--output=   "],
        ] {
            let err = parse_args_from(args.clone())
                .expect_err(&format!("expected error for args {args:?}"));
            assert!(
                err.to_string().contains("non-empty file path"),
                "unexpected error for {args:?}: {err}"
            );
        }
    }

    #[test]
    fn rejects_missing_duplicate_and_unexpected_args() {
        assert!(parse_args_from(["-o"]).is_err());
        assert!(parse_args_from(["--output"]).is_err());
        assert!(parse_args_from(["--stdout", "-o", "spec.json"]).is_err());
        assert!(parse_args_from(["-o", "a.json", "--output=b.json"]).is_err());
        assert!(parse_args_from(["--unknown"]).is_err());
    }

    #[test]
    fn help_flag_returns_none() {
        assert_eq!(parse_args_from(["--help"]).expect("--help"), None);
        assert_eq!(parse_args_from(["-h"]).expect("-h"), None);
    }
}
