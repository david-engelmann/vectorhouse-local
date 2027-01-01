//! Embeddable in-process `vectorhoused` test harness for Rust integration tests.

use std::collections::HashMap;
use std::path::Path;

use axum::Router;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::config::{AuthMode, VectorhouseConfig};
use crate::error::ApiError;
use crate::fault::{FaultController, FaultMode};
use crate::routes::build_router;
use crate::state::AppState;

/// Builder for spawning an isolated, ephemeral [`VectorhouseTestServer`].
pub struct VectorhouseTestServerBuilder {
    config: VectorhouseConfig,
    delta_tables: HashMap<String, String>,
    initial_fault: FaultMode,
}

impl Default for VectorhouseTestServerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl VectorhouseTestServerBuilder {
    /// Starts configuring an ephemeral `VectorhouseTestServer` with default local principals.
    pub fn new() -> Self {
        let config = VectorhouseConfig {
            bind: "127.0.0.1:0".to_string(),
            ..Default::default()
        };
        Self {
            config,
            delta_tables: HashMap::new(),
            initial_fault: FaultMode::None,
        }
    }

    /// Overrides the authentication mode (`AuthMode::Enforced` by default).
    pub fn auth_mode(mut self, mode: AuthMode) -> Self {
        self.config.auth.mode = mode;
        self
    }

    /// Maps a Unity Catalog table name (`catalog.schema.table`) to a local Delta table path or URI.
    pub fn with_delta_table(
        mut self,
        table_name: impl Into<String>,
        path_or_uri: impl Into<String>,
    ) -> Self {
        self.delta_tables
            .insert(table_name.into(), path_or_uri.into());
        self
    }

    /// Configures an initial runtime [`FaultMode`] on the test server.
    pub fn with_fault(mut self, mode: FaultMode) -> Self {
        self.initial_fault = mode;
        self
    }

    /// Builds an isolated in-process server without binding a TCP socket.
    ///
    /// Useful in sandboxed environments or fast unit tests using `tower::ServiceExt::oneshot`.
    pub fn build_in_process(self) -> Result<VectorhouseTestServer, ApiError> {
        let dir = TempDir::new()
            .map_err(|e| ApiError::Internal(format!("create test tempdir failed: {e}")))?;
        let mut config = self.config;
        config.data_dir = dir.path().to_path_buf();
        config.delta_tables.extend(self.delta_tables);

        let mut state = AppState::open(config)?;
        let initial_fault = self.initial_fault;
        if initial_fault != FaultMode::None {
            state.fault = FaultController::new(initial_fault);
        }
        let router = build_router(state.clone());

        Ok(VectorhouseTestServer {
            dir,
            state,
            router,
            http_url: None,
            shutdown_tx: None,
            server_task: None,
        })
    }

    /// Binds an isolated ephemeral HTTP listener on `127.0.0.1:0` backed by a temporary data directory.
    pub async fn start(self) -> Result<VectorhouseTestServer, ApiError> {
        let mut server = self.build_in_process()?;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| ApiError::Internal(format!("bind test listener failed: {e}")))?;
        let addr = listener
            .local_addr()
            .map_err(|e| ApiError::Internal(format!("read test local_addr failed: {e}")))?;

        let (tx, rx) = oneshot::channel::<()>();
        let router_clone = server.router.clone();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router_clone)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await;
        });

        server.http_url = Some(format!("http://{addr}"));
        server.shutdown_tx = Some(tx);
        server.server_task = Some(task);
        Ok(server)
    }
}

/// Self-contained ephemeral `vectorhoused` instance for Rust integration tests.
pub struct VectorhouseTestServer {
    dir: TempDir,
    state: AppState,
    router: Router,
    http_url: Option<String>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_task: Option<JoinHandle<()>>,
}

impl VectorhouseTestServer {
    /// Starts building a customized [`VectorhouseTestServer`].
    pub fn builder() -> VectorhouseTestServerBuilder {
        VectorhouseTestServerBuilder::new()
    }

    /// Base HTTP URL if started with [`VectorhouseTestServerBuilder::start`], or `None` for in-process mode.
    pub fn http_url(&self) -> Option<String> {
        self.http_url.clone()
    }

    /// Returns a clone of the underlying Axum [`Router`] for in-process dispatch via `oneshot`.
    pub fn router(&self) -> Router {
        self.router.clone()
    }

    /// Returns a reference to the shared [`AppState`].
    pub fn state(&self) -> &AppState {
        &self.state
    }

    /// Returns the isolated temporary data directory backing this server.
    pub fn data_dir(&self) -> &Path {
        self.dir.path()
    }

    /// Mints a valid local bearer JWT for a configured `client_id` (e.g. `"local-admin"` or `"local-reader"`).
    pub fn mint_token(&self, client_id: &str) -> Result<String, ApiError> {
        self.state
            .auth
            .mint_for_client(client_id)
            .map(|tok| tok.access_token)
    }

    /// Updates the runtime fault injection mode on the running test server.
    pub async fn set_fault(&self, mode: FaultMode) {
        self.state.fault.set(mode).await;
    }

    /// Gracefully stops the listener (if running) and flushes persisted state.
    pub async fn shutdown(self) -> Result<(), ApiError> {
        if let Some(tx) = self.shutdown_tx {
            let _ = tx.send(());
        }
        if let Some(task) = self.server_task {
            let _ = task.await;
        }
        self.state.shutdown().await
    }
}
