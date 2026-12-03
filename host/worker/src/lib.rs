//! roc-temporal worker host.
//!
//! This static library is linked by `roc-temporal build` together with a Roc workflow app and/or
//! a Roc activity app into one Temporal worker executable. It provides the process entry point
//! (`main`), the Roc runtime hooks (`roc_alloc`, ...), and the hosted functions of both platforms.

mod abi;
mod activity;
mod workflow;

use std::{ffi::c_int, str::FromStr};

use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, TlsOptions, Url};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};

/// Always-on log line.
#[macro_export]
#[doc(hidden)]
macro_rules! info {
    ($($t:tt)*) => { eprintln!("roc-temporal: {}", format!($($t)*)) };
}

/// Log line shown only with `ROC_TEMPORAL_DEBUG=1`.
#[macro_export]
#[doc(hidden)]
macro_rules! debug {
    ($($t:tt)*) => { if $crate::debug_enabled() { eprintln!("roc-temporal [debug]: {}", format!($($t)*)) } };
}

#[doc(hidden)]
pub fn debug_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("ROC_TEMPORAL_DEBUG").is_ok_and(|v| !v.is_empty() && v != "0"))
}

const USAGE: &str = "\
A Temporal worker for Roc workflows and Activities, built by `roc-temporal build`.

Usage: WORKER [OPTIONS]

Options (each also settable through the environment variable shown):
  --address <host:port>         Temporal frontend          [TEMPORAL_ADDRESS, default localhost:7233]
  --namespace <name>            Namespace                  [TEMPORAL_NAMESPACE, default \"default\"]
  --task-queue <name>           Task queue to poll         [TEMPORAL_TASK_QUEUE, required]
  --api-key <key>               API key (enables TLS)      [TEMPORAL_API_KEY]
  --tls                         Use TLS                    [TEMPORAL_TLS=1]
  --max-cached-workflows <n>    Workflow cache size        [TEMPORAL_MAX_CACHED_WORKFLOWS, default 1000]
  --list                        Print the registered workflows and Activities, then exit
  -h, --help                    Show this help

Set ROC_TEMPORAL_DEBUG=1 for host-level debug logging.
";

struct Config {
    address: String,
    namespace: String,
    task_queue: Option<String>,
    api_key: Option<String>,
    tls: bool,
    max_cached_workflows: usize,
    list: bool,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn parse_config() -> Result<Config, String> {
    let mut c = Config {
        address: env("TEMPORAL_ADDRESS").unwrap_or_else(|| "localhost:7233".into()),
        namespace: env("TEMPORAL_NAMESPACE").unwrap_or_else(|| "default".into()),
        task_queue: env("TEMPORAL_TASK_QUEUE"),
        api_key: env("TEMPORAL_API_KEY"),
        tls: env("TEMPORAL_TLS").is_some_and(|v| v != "0" && v != "false"),
        max_cached_workflows: env("TEMPORAL_MAX_CACHED_WORKFLOWS")
            .map(|v| v.parse().map_err(|_| format!("TEMPORAL_MAX_CACHED_WORKFLOWS: not a number: {v}")))
            .transpose()?
            .unwrap_or(1000),
        list: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f.to_string(), Some(v.to_string())),
            _ => (arg.clone(), None),
        };
        let mut value = |name: &str| inline.clone().or_else(|| args.next()).ok_or(format!("{name} needs a value"));
        match flag.as_str() {
            "--address" => c.address = value("--address")?,
            "--namespace" => c.namespace = value("--namespace")?,
            "--task-queue" => c.task_queue = Some(value("--task-queue")?),
            "--api-key" => c.api_key = Some(value("--api-key")?),
            "--tls" => c.tls = true,
            "--max-cached-workflows" => {
                let v = value("--max-cached-workflows")?;
                c.max_cached_workflows = v.parse().map_err(|_| format!("--max-cached-workflows: not a number: {v}"))?;
            }
            "--list" => c.list = true,
            "-h" | "--help" => {
                print!("{USAGE}");
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument {other}\n\n{USAGE}")),
        }
    }
    if c.api_key.is_some() {
        c.tls = true;
    }
    Ok(c)
}

/// Process entry point of the linked worker executable.
#[unsafe(no_mangle)]
pub extern "C" fn main(_argc: c_int, _argv: *const *const std::ffi::c_char) -> c_int {
    let config = match parse_config() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };
    if config.list {
        println!("workflows:  {}", workflow::workflow_names().join(", "));
        println!("activities: {}", activity::activity_names().join(", "));
        return 0;
    }
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime");
    match rt.block_on(run_worker(config)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("error: {e:#}");
            1
        }
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installing SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

async fn run_worker(c: Config) -> anyhow::Result<()> {
    let task_queue = c
        .task_queue
        .clone()
        .ok_or_else(|| anyhow::anyhow!("no task queue: pass --task-queue or set TEMPORAL_TASK_QUEUE"))?;
    let workflows = workflow::workflow_names();
    let activities = activity::activity_names();
    anyhow::ensure!(!workflows.is_empty() || !activities.is_empty(), "the Roc apps register no workflows or Activities");

    let scheme = if c.tls { "https" } else { "http" };
    let url = if c.address.contains("://") { c.address.clone() } else { format!("{scheme}://{}", c.address) };
    let mut conn = ConnectionOptions::new(Url::from_str(&url)?).build();
    if c.tls {
        conn.tls_options = Some(TlsOptions::default());
    }
    conn.api_key = c.api_key.clone();

    let connection = Connection::connect(conn).await?;
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let client = Client::new(connection, ClientOptions::new(c.namespace.clone()).build())?;

    let mut opts = WorkerOptions::new(task_queue.clone()).max_cached_workflows(c.max_cached_workflows).build();
    workflow::register_all(&mut opts)?;
    if !activities.is_empty() {
        opts.register_activities(activity::RocActivities);
    }

    let mut worker = Worker::new(&runtime, client, opts)?;
    // Ctrl-C or SIGTERM (what Kubernetes, systemd and `docker stop` send): stop polling and let
    // in-flight tasks finish. A second signal exits immediately.
    let shutdown = worker.shutdown_handle();
    tokio::spawn(async move {
        shutdown_signal().await;
        info!("shutting down: finishing in-flight tasks (signal again to force)");
        shutdown();
        shutdown_signal().await;
        std::process::exit(130);
    });

    info!("worker polling task queue {task_queue:?} on {url} (namespace {:?})", c.namespace);
    info!("  workflows:  {}", if workflows.is_empty() { "(none)".into() } else { workflows.join(", ") });
    info!("  activities: {}", if activities.is_empty() { "(none)".into() } else { activities.join(", ") });
    worker.run().await?;
    info!("worker stopped");
    Ok(())
}
