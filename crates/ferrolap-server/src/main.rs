//! Command-line entry point for the Ferrolap server.

#![deny(missing_docs)]

use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use ferrolap_common::{Config, OpsMetrics};
use ferrolap_http::ServingHttp;

use std::sync::Arc;

#[derive(Parser)]
#[command(name = "ferrolapd", version, about = "Ferrolap single-process server")]
struct Cli {
    /// Path to ferrolap.toml. When omitted, print the version and exit.
    #[arg(long, value_name = "PATH")]
    config: Option<PathBuf>,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let Some(path) = cli.config.as_deref() else {
        return match ferrolap_server::run_with(None) {
            Ok(server) => {
                server.close();
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("ferrolapd: {err}");
                ExitCode::from(1)
            }
        };
    };
    match serve(path) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("ferrolapd: {err}");
            ExitCode::from(1)
        }
    }
}

fn serve(path: &std::path::Path) -> ferrolap_common::Result<()> {
    let config = Config::load_path(path)?;
    let listen_ip = config.validate()?;
    if !config.http.enabled {
        let server = ferrolap_server::run_with(Some(path))?;
        server.close();
        return Ok(());
    }
    let ops = Arc::new(OpsMetrics::new());
    let limits = ferrolap_http::HttpLimits::from_config(&config)?;
    let http = ServingHttp::bind(
        SocketAddr::new(listen_ip, config.http.port),
        config.mysql.enabled,
        Arc::clone(&ops),
        limits,
    )?;
    println!("http listening {}", http.local_addr());
    let _ = io::stdout().flush();
    if pause_before_metastore() {
        println!("paused before metastore");
        let _ = io::stdout().flush();
        let mut byte = [0u8; 1];
        let _ = io::stdin().read(&mut byte);
    }
    let server = match ferrolap_server::run_with_ops(Some(path), ops) {
        Ok(server) => server,
        Err(err) => {
            http.readiness().set_shutting_down();
            http.shutdown();
            return Err(err);
        }
    };
    http.readiness().set_metastore_open();
    http.attach_engine(&server.engine_handle());
    if config.mysql.enabled {
        let mysql = server.listen(&config)?;
        println!("mysql listening {mysql}");
        let _ = io::stdout().flush();
        http.readiness().set_mysql(true, true);
    } else {
        http.readiness().set_mysql(false, false);
    }
    println!("ferrolapd ready");
    let _ = io::stdout().flush();
    wait_for_shutdown();
    http.readiness().set_shutting_down();
    server.close();
    http.shutdown();
    Ok(())
}

fn pause_before_metastore() -> bool {
    std::env::var("FERROLAP_TEST_PAUSE_BEFORE_META")
        .ok()
        .as_deref()
        == Some("1")
}

fn wait_for_shutdown() {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("ferrolapd: signal runtime: {err}");
            return;
        }
    };
    runtime.block_on(async {
        let mut terminate =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(err) => {
                    eprintln!("ferrolapd: signal: {err}");
                    std::future::pending::<()>().await;
                    return;
                }
            };
        let mut interrupt =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()) {
                Ok(signal) => signal,
                Err(err) => {
                    eprintln!("ferrolapd: signal: {err}");
                    std::future::pending::<()>().await;
                    return;
                }
            };
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    });
}
