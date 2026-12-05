//! Command-line entry point for the Ferrolap server.

#![deny(missing_docs)]

use std::io::{self, Write};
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
    // 先接住信号，再绑定任何端口、再宣布就绪。启动过程中的 SIGTERM/SIGINT
    // 不再走默认动作，因此不会跳过 shutting_down。
    let mut signals = ShutdownWatch::install()?;
    let ops = Arc::new(OpsMetrics::new());
    let mut http = if config.http.enabled {
        let limits = ferrolap_http::HttpLimits::from_config(&config)?;
        let bound = ServingHttp::bind(
            SocketAddr::new(listen_ip, config.http.port),
            config.mysql.enabled,
            Arc::clone(&ops),
            limits,
        )?;
        println!("http listening {}", bound.local_addr());
        let _ = io::stdout().flush();
        Some(bound)
    } else {
        None
    };
    let server = match ferrolap_server::run_with_ops(Some(path), ops) {
        Ok(server) => server,
        Err(err) => {
            finish_http(http.as_mut());
            return Err(err);
        }
    };
    if let Some(bound) = http.as_ref() {
        bound.readiness().set_metastore_open();
        bound.attach_engine(&server.engine_handle());
    }
    if config.mysql.enabled {
        match server.listen(&config) {
            Ok(mysql) => {
                println!("mysql listening {mysql}");
                let _ = io::stdout().flush();
                if let Some(bound) = http.as_ref() {
                    bound.readiness().set_mysql(true, true);
                }
            }
            Err(err) => {
                // 不用 `?`：Server 的 Drop 只做兜底，不会按顺序关掉 HTTP。
                if let Some(bound) = http.as_mut() {
                    bound.readiness().set_shutting_down();
                    bound.stop_accepting();
                }
                server.close();
                if let Some(bound) = http.as_mut() {
                    bound.join_thread();
                }
                return Err(err);
            }
        }
    } else if let Some(bound) = http.as_ref() {
        bound.readiness().set_mysql(false, false);
    }
    println!("ferrolapd ready");
    let _ = io::stdout().flush();
    let signaled = signals.wait();
    if let Some(bound) = http.as_ref() {
        bound.readiness().set_shutting_down();
    }
    server.close();
    finish_http(http.as_mut());
    signaled
}

fn finish_http(http: Option<&mut ServingHttp>) {
    if let Some(bound) = http {
        bound.readiness().set_shutting_down();
        bound.shutdown_in_place();
    }
}

/// 进程级关闭信号。运行时和信号处理在绑定监听之前就建好。
struct ShutdownWatch {
    runtime: tokio::runtime::Runtime,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(not(unix))]
    ctrl_c: tokio::sync::oneshot::Receiver<()>,
}

impl ShutdownWatch {
    fn install() -> ferrolap_common::Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| ferrolap_common::Error::internal(format!("signal runtime: {err}")))?;
        #[cfg(unix)]
        {
            let (terminate, interrupt) = runtime.block_on(register_unix_signals())?;
            Ok(Self {
                runtime,
                terminate,
                interrupt,
            })
        }
        #[cfg(not(unix))]
        {
            let ctrl_c = runtime.block_on(register_ctrl_c())?;
            Ok(Self { runtime, ctrl_c })
        }
    }

    fn wait(&mut self) -> ferrolap_common::Result<()> {
        #[cfg(unix)]
        {
            self.runtime.block_on(async {
                tokio::select! {
                    _ = self.terminate.recv() => {}
                    _ = self.interrupt.recv() => {}
                }
            });
            Ok(())
        }
        #[cfg(not(unix))]
        {
            self.runtime.block_on(async {
                (&mut self.ctrl_c).await.map_err(|_| {
                    ferrolap_common::Error::internal(
                        "ctrl_c registration failed before a signal arrived",
                    )
                })
            })
        }
    }
}

#[cfg(unix)]
async fn register_unix_signals()
-> ferrolap_common::Result<(tokio::signal::unix::Signal, tokio::signal::unix::Signal)> {
    let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|err| ferrolap_common::Error::internal(format!("register SIGTERM: {err}")))?;
    let interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|err| ferrolap_common::Error::internal(format!("register SIGINT: {err}")))?;
    Ok((terminate, interrupt))
}

#[cfg(not(unix))]
async fn register_ctrl_c() -> ferrolap_common::Result<tokio::sync::oneshot::Receiver<()>> {
    let (err_tx, mut err_rx) = tokio::sync::oneshot::channel();
    let (hit_tx, hit_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                let _ = hit_tx.send(());
            }
            Err(err) => {
                let _ = err_tx.send(err);
            }
        }
    });
    tokio::task::yield_now().await;
    match err_rx.try_recv() {
        Ok(err) => Err(ferrolap_common::Error::internal(format!(
            "register ctrl_c: {err}"
        ))),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => Ok(hit_rx),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed) => Err(
            ferrolap_common::Error::internal("register ctrl_c: handler task exited"),
        ),
    }
}
