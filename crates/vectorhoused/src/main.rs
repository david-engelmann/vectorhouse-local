//! `vectorhoused` — MinIO-style local Databricks Vector Search & Mosaic AI Gateway daemon CLI.

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use serde_json::json;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use vectorhouse_api::{
    build_router, build_tls_acceptor, generate_self_signed_pem, serve_with_tls, AppState, AuthMode,
    VectorhouseConfig,
};
use vectorhouse_vcr::{ProbeSpec, VcrError, VcrRecorder, VcrReplayer};

#[derive(Parser)]
#[command(
    name = "vectorhoused",
    version,
    about = "Local wire-compatible Databricks Vector Search & Mosaic AI Gateway daemon"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the HTTP daemon.
    Serve {
        /// Optional path to `vectorhouse.toml`.
        #[arg(long)]
        config: Option<PathBuf>,
        /// Override bind address (default `127.0.0.1:8084`).
        #[arg(long)]
        bind: Option<String>,
        /// Override persistent data directory.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Explicitly disable bearer authentication for local-only development.
        #[arg(long, default_value_t = false)]
        dev_open: bool,
        /// Enable native HTTPS/TLS (auto-generates localhost self-signed cert if unset).
        #[arg(long, default_value_t = false)]
        tls: bool,
    },
    /// Write a sample `vectorhouse.toml` configuration file.
    Init {
        /// Output file path.
        #[arg(long, default_value = "vectorhouse.toml")]
        out: PathBuf,
        /// Overwrite existing file.
        #[arg(long, default_value_t = false)]
        force: bool,
        /// Generate self-signed localhost TLS cert/key under `.vectorhouse-certs/` and enable `[tls]`.
        #[arg(long, default_value_t = false)]
        tls: bool,
    },
    /// Trigger a Delta-Sync refresh (against a running daemon via `--url` or directly against `--config`).
    Sync {
        /// Full three-level index name (`catalog.schema.index`).
        #[arg(long)]
        index: String,
        /// Path to `vectorhouse.toml` for offline direct sync.
        #[arg(long)]
        config: Option<PathBuf>,
        /// Optional running daemon base URL (e.g. `http://127.0.0.1:8084`).
        #[arg(long)]
        url: Option<String>,
        /// Environment variable containing the bearer token when calling `--url`.
        #[arg(long, default_value = "VECTORHOUSE_TOKEN")]
        token_env: String,
        /// Force re-ingestion even if Delta table version matches the stored watermark.
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Query a vector index via a running daemon or directly from local storage.
    Query {
        /// Full three-level index name (`catalog.schema.index`).
        #[arg(long)]
        index: String,
        /// Query text (embedded automatically by the configured local serving endpoint).
        #[arg(long)]
        text: String,
        /// Maximum number of results.
        #[arg(long, default_value_t = 5)]
        num_results: usize,
        /// Use HYBRID (BM25 + vector RRF) search instead of ANN.
        #[arg(long, default_value_t = false)]
        hybrid: bool,
        /// Optional SQL-like filter expression (`filter_string`).
        #[arg(long)]
        filter: Option<String>,
        /// Comma-separated columns to project.
        #[arg(long)]
        columns: Option<String>,
        /// Daemon base URL (default `http://127.0.0.1:8084`).
        #[arg(long, default_value = "http://127.0.0.1:8084")]
        url: String,
        /// Environment variable containing the bearer token.
        #[arg(long, default_value = "VECTORHOUSE_TOKEN")]
        token_env: String,
    },
    /// Capture read-only scrubbed HTTP fixtures into a VCR cassette directory.
    VcrCapture {
        /// Output directory for captured cassette JSON.
        #[arg(long, default_value = "tests/fixtures/live")]
        out: PathBuf,
        /// Output cassette filename inside `--out`.
        #[arg(long, default_value = "vector_search_readonly.json")]
        file: String,
        /// Target workspace or daemon URL (falls back to `DATABRICKS_HOST` env var).
        #[arg(long)]
        endpoint: Option<String>,
        /// Environment variable containing the bearer token.
        #[arg(long, default_value = "DATABRICKS_TOKEN")]
        token_env: String,
        /// Redacted source label recorded in the cassette metadata.
        #[arg(long, default_value = "databricks-readonly-probe")]
        source_label: String,
    },
    /// Audit VCR fixtures for secret leaks and optionally replay against a local daemon.
    VcrReplay {
        /// Directory containing cassette JSON files.
        #[arg(long, default_value = "tests/fixtures/live")]
        fixtures: PathBuf,
        /// Fail with exit code 3 on status, `error_code`, or JSON shape mismatches.
        #[arg(long, default_value_t = false)]
        strict_diff: bool,
        /// Optional local `vectorhoused` URL to replay cassettes against.
        #[arg(long)]
        target: Option<String>,
        /// Environment variable containing the bearer token when replaying against `--target`.
        #[arg(long, default_value = "VECTORHOUSE_TOKEN")]
        token_env: String,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(RunError::Vcr(msg)) => {
            eprintln!("error: {msg}");
            ExitCode::from(3)
        }
        Err(RunError::Runtime(msg)) => {
            eprintln!("error: {msg}");
            ExitCode::from(1)
        }
    }
}

enum RunError {
    Runtime(String),
    Vcr(String),
}

impl From<VcrError> for RunError {
    fn from(err: VcrError) -> Self {
        match err {
            VcrError::LeakDetected(_) | VcrError::StrictDiffFailed(_) => {
                RunError::Vcr(err.to_string())
            }
            other => RunError::Runtime(other.to_string()),
        }
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

async fn run(cli: Cli) -> Result<(), RunError> {
    match cli.command {
        Command::Serve {
            config,
            bind,
            data_dir,
            dev_open,
            tls,
        } => {
            let mut cfg = load_config_or_default(config.as_deref())?;
            if let Some(b) = bind {
                cfg.bind = b;
            }
            if let Some(d) = data_dir {
                cfg.data_dir = d;
            }
            if dev_open {
                cfg.auth.mode = AuthMode::DevOpen;
                tracing::warn!("auth.mode overridden to dev_open — local dev only");
            }
            if tls {
                cfg.tls.enabled = true;
                if cfg.tls.cert_path.is_none() || cfg.tls.key_path.is_none() {
                    cfg.tls.auto_generate_self_signed = true;
                }
            }

            let bind_addr = cfg.bind.clone();
            let tls_cfg = cfg.tls.clone();
            let data_dir = cfg.data_dir.clone();
            let state = AppState::open(cfg).map_err(|e| RunError::Runtime(e.to_string()))?;
            let router = build_router(state.clone());

            let listener = TcpListener::bind(&bind_addr)
                .await
                .map_err(|e| RunError::Runtime(format!("failed binding `{bind_addr}`: {e}")))?;

            if tls_cfg.enabled {
                let acceptor = build_tls_acceptor(&tls_cfg, &data_dir)
                    .map_err(|e| RunError::Runtime(e.to_string()))?;
                tracing::info!(addr = %bind_addr, mtls = tls_cfg.client_ca_path.is_some(), "vectorhoused listening (TLS)");
                serve_with_tls(listener, router, acceptor, shutdown_signal())
                    .await
                    .map_err(|e| RunError::Runtime(format!("TLS server error: {e}")))?;
            } else {
                tracing::info!(addr = %bind_addr, "vectorhoused listening");
                axum::serve(listener, router)
                    .with_graceful_shutdown(shutdown_signal())
                    .await
                    .map_err(|e| RunError::Runtime(format!("server error: {e}")))?;
            }

            state
                .shutdown()
                .await
                .map_err(|e| RunError::Runtime(format!("shutdown persist failed: {e}")))?;
            tracing::info!("vectorhoused shut down cleanly");
            Ok(())
        }
        Command::Init { out, force, tls } => {
            if out.exists() && !force {
                return Err(RunError::Runtime(format!(
                    "config file `{}` already exists (pass --force to overwrite)",
                    out.display()
                )));
            }
            let mut content = VectorhouseConfig::sample_toml();
            if tls {
                let cert_path = PathBuf::from(".vectorhouse-certs/server.crt");
                let key_path = PathBuf::from(".vectorhouse-certs/server.key");
                generate_self_signed_pem(&cert_path, &key_path)
                    .map_err(|e| RunError::Runtime(e.to_string()))?;
                content.push_str(
                    "\n[tls]\nenabled = true\ncert_path = \".vectorhouse-certs/server.crt\"\nkey_path = \".vectorhouse-certs/server.key\"\n# client_ca_path = \".vectorhouse-certs/ca.crt\" # Uncomment for mTLS\n",
                );
                println!(
                    "Generated self-signed TLS cert/key at {} and {}",
                    cert_path.display(),
                    key_path.display()
                );
            }
            fs::write(&out, content).map_err(|e| {
                RunError::Runtime(format!("failed writing `{}`: {e}", out.display()))
            })?;
            println!("Wrote {}", out.display());
            Ok(())
        }
        Command::Sync {
            index,
            config,
            url,
            token_env,
            force,
        } => {
            if let Some(base) = url {
                let client = reqwest::Client::new();
                let mut endpoint = format!(
                    "{}/api/2.0/vector-search/indexes/{index}/sync",
                    base.trim_end_matches('/')
                );
                if force {
                    endpoint.push_str("?force=true");
                }
                let mut req = client.post(endpoint);
                if let Ok(tok) = std::env::var(&token_env) {
                    if !tok.is_empty() {
                        req = req.bearer_auth(tok);
                    }
                }
                let resp = req
                    .send()
                    .await
                    .map_err(|e| RunError::Runtime(format!("sync request failed: {e}")))?;
                let status = resp.status();
                let text = resp
                    .text()
                    .await
                    .map_err(|e| RunError::Runtime(format!("failed reading sync response: {e}")))?;
                println!("{text}");
                if !status.is_success() {
                    return Err(RunError::Runtime(format!("sync failed with HTTP {status}")));
                }
                return Ok(());
            }

            let cfg = load_config_or_default(config.as_deref())?;
            let state = AppState::open(cfg).map_err(|e| RunError::Runtime(e.to_string()))?;
            let res = state
                .sync_index(&index, force, "cli")
                .await
                .map_err(|e| RunError::Runtime(e.to_string()))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&res).map_err(|e| RunError::Runtime(e.to_string()))?
            );
            Ok(())
        }
        Command::Query {
            index,
            text,
            num_results,
            hybrid,
            filter,
            columns,
            url,
            token_env,
        } => {
            let client = reqwest::Client::new();
            let endpoint = format!(
                "{}/api/2.0/vector-search/indexes/{index}/query",
                url.trim_end_matches('/')
            );
            let cols: Vec<String> = columns
                .map(|c| {
                    c.split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let body = json!({
                "columns": cols,
                "query_text": text,
                "query_type": if hybrid { "HYBRID" } else { "ANN" },
                "num_results": num_results,
                "filter_string": filter,
            });
            let mut req = client.post(endpoint).json(&body);
            if let Ok(tok) = std::env::var(&token_env) {
                if !tok.is_empty() {
                    req = req.bearer_auth(tok);
                }
            }
            let resp = req
                .send()
                .await
                .map_err(|e| RunError::Runtime(format!("query request failed: {e}")))?;
            let status = resp.status();
            let text = resp
                .text()
                .await
                .map_err(|e| RunError::Runtime(format!("failed reading query response: {e}")))?;
            println!("{text}");
            if !status.is_success() {
                return Err(RunError::Runtime(format!(
                    "query failed with HTTP {status}"
                )));
            }
            Ok(())
        }
        Command::VcrCapture {
            out,
            file,
            endpoint,
            token_env,
            source_label,
        } => {
            let base = endpoint
                .or_else(|| std::env::var("DATABRICKS_HOST").ok())
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    RunError::Runtime("provide --endpoint or set DATABRICKS_HOST".into())
                })?;
            let token = std::env::var(&token_env).ok().filter(|s| !s.is_empty());
            let probes = vec![
                ProbeSpec {
                    name: "list_vector_search_endpoints".into(),
                    method: "GET".into(),
                    path: "/api/2.0/vector-search/endpoints".into(),
                    body: None,
                    note: Some("Read-only list Vector Search endpoints probe".into()),
                },
                ProbeSpec {
                    name: "get_missing_vector_search_endpoint".into(),
                    method: "GET".into(),
                    path: "/api/2.0/vector-search/endpoints/__vectorhouse_probe_missing__".into(),
                    body: None,
                    note: Some("Read-only 404 error shape probe".into()),
                },
                ProbeSpec {
                    name: "get_missing_vector_search_index".into(),
                    method: "GET".into(),
                    path: "/api/2.0/vector-search/indexes/workspace.__vectorhouse_probe__.missing"
                        .into(),
                    body: None,
                    note: Some("Read-only index 404 error shape probe".into()),
                },
                ProbeSpec {
                    name: "list_serving_endpoints".into(),
                    method: "GET".into(),
                    path: "/api/2.0/serving-endpoints".into(),
                    body: None,
                    note: Some("Read-only Mosaic AI Gateway / Serving Endpoints list probe".into()),
                },
            ];
            let recorder = VcrRecorder::new()?;
            let out_path = out.join(file);
            let cassette = recorder
                .capture_probes(&base, token.as_deref(), &probes, &out_path, &source_label)
                .await?;
            println!(
                "Captured {} scrubbed interaction(s) to {}",
                cassette.interactions.len(),
                out_path.display()
            );
            Ok(())
        }
        Command::VcrReplay {
            fixtures,
            strict_diff,
            target,
            token_env,
        } => {
            let token = std::env::var(&token_env).ok().filter(|s| !s.is_empty());
            let replayer = VcrReplayer::new()?;
            let report = replayer
                .run(&fixtures, target.as_deref(), token.as_deref(), strict_diff)
                .await?;
            println!(
                "VCR audit clean: {} cassette(s), {} interaction(s) checked.",
                report.cassettes_checked, report.interactions_checked
            );
            Ok(())
        }
    }
}

fn load_config_or_default(path: Option<&std::path::Path>) -> Result<VectorhouseConfig, RunError> {
    match path {
        Some(p) => VectorhouseConfig::load(p).map_err(|e| RunError::Runtime(e.to_string())),
        None => {
            let default_path = PathBuf::from("vectorhouse.toml");
            if default_path.exists() {
                VectorhouseConfig::load(&default_path).map_err(|e| RunError::Runtime(e.to_string()))
            } else {
                Ok(VectorhouseConfig::default())
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
