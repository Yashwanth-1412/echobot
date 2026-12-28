//! Connections to OpenCode servers: configured external ones, and one shared
//! `opencode serve` child on loopback.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use core::protocol::ArgsDigest;
use directories::BaseDirs;
use zeroize::Zeroizing;

use super::client::OpenCodeClient;
use super::events::EventStream;
use super::{OpenCodeError, OpenCodeOptions};
use crate::chat_model::ModelInfo;
use crate::process_runner::{ServerCommand, ServerProcess};
use crate::secrets::{SecretRedactor, SecretValue};

const PASSWORD_VARIABLE: &str = "OPENCODE_PASSWORD";
const LEGACY_PASSWORD_VARIABLE: &str = "OPENCODE_SERVER_PASSWORD";
const STOP_GRACE: Duration = Duration::from_secs(3);
const CATALOG_WARMUP: Duration = Duration::from_secs(5);
const CATALOG_POLL: Duration = Duration::from_millis(250);

pub(crate) struct OpenCodeServer {
    client: Arc<OpenCodeClient>,
    process: Option<tokio::sync::Mutex<ServerProcess>>,
    events: OnceLock<EventStream>,
    connected_at: tokio::time::Instant,
    options: OpenCodeOptions,
}

impl OpenCodeServer {
    fn new(
        client: OpenCodeClient,
        process: Option<ServerProcess>,
        options: OpenCodeOptions,
    ) -> Self {
        Self {
            client: Arc::new(client),
            process: process.map(tokio::sync::Mutex::new),
            events: OnceLock::new(),
            connected_at: tokio::time::Instant::now(),
            options,
        }
    }

    pub(crate) fn client(&self) -> &OpenCodeClient {
        &self.client
    }

    pub(crate) const fn options(&self) -> &OpenCodeOptions {
        &self.options
    }

    pub(crate) fn events(&self) -> &EventStream {
        self.events.get_or_init(|| {
            EventStream::start(Arc::clone(&self.client), self.options.event_idle_timeout)
        })
    }

    /// Lists chat models, waiting briefly for a new server to load its catalog.
    pub(crate) async fn models(&self) -> Result<Vec<ModelInfo>, OpenCodeError> {
        loop {
            let models = self.client.models().await?;
            if !models.is_empty() || self.connected_at.elapsed() >= CATALOG_WARMUP {
                return Ok(models);
            }
            tokio::time::sleep(CATALOG_POLL).await;
        }
    }

    async fn is_running(&self) -> bool {
        match &self.process {
            Some(process) => process.lock().await.is_running(),
            None => true,
        }
    }

    async fn stop(&self) {
        if let Some(process) = &self.process {
            process.lock().await.terminate(STOP_GRACE).await;
        }
    }
}

#[derive(Default)]
struct Registry {
    embedded: Option<Arc<OpenCodeServer>>,
    external: HashMap<String, (Option<ArgsDigest>, Arc<OpenCodeServer>)>,
    closed: bool,
}

/// Verified servers shared by every provider and turn of one runtime.
pub(crate) struct OpenCodeServers {
    options: OpenCodeOptions,
    redactor: Arc<SecretRedactor>,
    registry: tokio::sync::Mutex<Registry>,
}

impl OpenCodeServers {
    pub(crate) fn new(options: OpenCodeOptions, redactor: Arc<SecretRedactor>) -> Self {
        Self {
            options,
            redactor,
            registry: tokio::sync::Mutex::new(Registry::default()),
        }
    }

    /// Returns the configured server at `endpoint`, or the embedded one,
    /// verifying it is OpenCode 2. An exited embedded server is restarted.
    pub(crate) async fn connect(
        &self,
        endpoint: Option<&str>,
        password: Option<SecretValue>,
    ) -> Result<Arc<OpenCodeServer>, OpenCodeError> {
        let mut registry = self.registry.lock().await;
        if registry.closed {
            return Err(OpenCodeError::Shutdown);
        }
        let Some(endpoint) = endpoint else {
            if let Some(server) = &registry.embedded
                && server.is_running().await
            {
                return Ok(Arc::clone(server));
            }
            registry.embedded = None;
            let server = Arc::new(self.start_embedded().await?);
            registry.embedded = Some(Arc::clone(&server));
            return Ok(server);
        };
        let digest = password
            .as_ref()
            .map(|password| ArgsDigest::from_bytes(password.expose_secret().as_bytes()));
        if let Some((cached, server)) = registry.external.get(endpoint)
            && *cached == digest
            && server.client.verify().await.is_ok()
        {
            return Ok(Arc::clone(server));
        }
        registry.external.remove(endpoint);
        let client = OpenCodeClient::new(endpoint, password, self.options.request_timeout)?;
        client.verify().await?;
        let server = Arc::new(OpenCodeServer::new(client, None, self.options.clone()));
        registry
            .external
            .insert(endpoint.to_owned(), (digest, Arc::clone(&server)));
        Ok(server)
    }

    /// Stops the embedded server and refuses further connections.
    pub(crate) async fn shutdown(&self) {
        let mut registry = self.registry.lock().await;
        registry.closed = true;
        registry.external.clear();
        if let Some(server) = registry.embedded.take() {
            server.stop().await;
        }
    }

    async fn start_embedded(&self) -> Result<OpenCodeServer, OpenCodeError> {
        let program = resolve_binary(self.options.binary.as_deref())?;
        let password = generate_password()?;
        self.redactor.register(&password);
        let command = ServerCommand {
            program,
            args: ["serve", "--hostname=127.0.0.1", "--port=0"]
                .map(OsString::from)
                .to_vec(),
            env: vec![(
                OsString::from(PASSWORD_VARIABLE),
                OsString::from(password.expose_secret()),
            )],
            env_remove: vec![OsString::from(LEGACY_PASSWORD_VARIABLE)],
            current_dir: home_directory(),
        };
        let mut process = ServerProcess::spawn(&command)
            .map_err(|error| OpenCodeError::Start(error.to_string()))?;
        let url = tokio::time::timeout(self.options.startup_timeout, listening_url(&mut process))
            .await
            .map_err(|_| {
                OpenCodeError::Start("the server did not start listening in time".to_owned())
            })?;
        let Some(url) = url else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let detail = self.redactor.redact(&process.stderr_tail());
            return Err(OpenCodeError::Start(format!(
                "the server exited before listening: {detail}"
            )));
        };
        if !url.starts_with("http://127.0.0.1:") {
            return Err(OpenCodeError::Start(
                "the server did not listen on loopback".to_owned(),
            ));
        }
        let client = OpenCodeClient::new(&url, Some(password), self.options.request_timeout)?;
        client.verify().await?;
        Ok(OpenCodeServer::new(
            client,
            Some(process),
            self.options.clone(),
        ))
    }
}

async fn listening_url(process: &mut ServerProcess) -> Option<String> {
    while let Some(line) = process.next_line().await {
        let url = line
            .split_once("listening on ")
            .and_then(|(_, rest)| rest.split_whitespace().next());
        if let Some(url) = url {
            return Some(url.to_owned());
        }
    }
    None
}

fn generate_password() -> Result<SecretValue, OpenCodeError> {
    let mut bytes = Zeroizing::new([0_u8; 32]);
    getrandom::fill(bytes.as_mut_slice())
        .map_err(|_| OpenCodeError::Start("no random numbers available".to_owned()))?;
    let mut password = Zeroizing::new(String::with_capacity(64));
    for byte in bytes.iter() {
        let _ = write!(password, "{byte:02x}");
    }
    Ok(SecretValue::from(password))
}

fn home_directory() -> Option<PathBuf> {
    BaseDirs::new().map(|directories| directories.home_dir().to_path_buf())
}

/// The configured executable, else `opencode` on `PATH` or in the installer's
/// default directory, which desktop sessions often leave off `PATH`.
fn resolve_binary(configured: Option<&Path>) -> Result<PathBuf, OpenCodeError> {
    if let Some(path) = configured {
        return Ok(path.to_path_buf());
    }
    let names: &[&str] = if cfg!(windows) {
        &["opencode.exe", "opencode.cmd"]
    } else {
        &["opencode"]
    };
    let mut directories: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|path| std::env::split_paths(&path).collect())
        .unwrap_or_default();
    directories.extend(home_directory().map(|home| home.join(".opencode").join("bin")));
    directories
        .iter()
        .filter(|directory| directory.is_absolute())
        .flat_map(|directory| names.iter().map(move |name| directory.join(name)))
        .find(|candidate| candidate.is_file())
        .ok_or_else(|| {
            OpenCodeError::Start(
                "the opencode executable was not found on PATH or in ~/.opencode/bin; install \
                 OpenCode 2 or configure a server URL"
                    .to_owned(),
            )
        })
}
