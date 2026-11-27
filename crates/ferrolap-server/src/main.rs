//! Command-line entry point for the Ferrolap server.

#![deny(missing_docs)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

#[derive(Parser)]
#[command(name = "ferrolapd", version, about = "Ferrolap single-process server")]
struct Cli {
    /// Path to ferrolap.toml. When omitted, print the version and exit.
    #[arg(long, value_name = "PATH")]
    config: Option<PathBuf>,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match ferrolap_server::run_with(cli.config.as_deref()) {
        Ok(server) => {
            server.close();
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("ferrolapd: {err}");
            ExitCode::from(1)
        }
    }
}
