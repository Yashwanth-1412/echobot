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
const DISABLE_CLAUDE_PROMPT_VARIABLE: &str = "OPENCODE_DISABLE_CLAUDE_CODE_PROMPT";
const CONFIG_CONTENT_VARIABLE: &str = "OPENCODE_CONFIG_CONTENT";
const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_GRACE: Duration = Duration::from_secs(3);
const CATALOG_WARMUP: Duration = Duration::from_secs(5);
const CATALOG_POLL: Duration = Duration::from_millis(250);

pub(crate) struct OpenCodeServer {
    client: Arc<OpenCodeClient>,
    version: String,
    process: Option<tokio::sync::Mutex<ServerProcess>>,
    events: OnceLock<EventStream>,
    connected_at: tokio::time::Instant,
    options: OpenCodeOptions,
}

impl OpenCodeServer {
    fn new(
        client: OpenCodeClient,
        version: String,
        process: Option<ServerProcess>,
        options: OpenCodeOptions,
    ) -> Self {
        Self {
            client: Arc::new(client),
            version,
            process: process.map(tokio::sync::Mutex::new),
            events: OnceLock::new(),
            connected_at: tokio::time::Instant::now(),
            options,
        }
    }

    pub(crate) fn client(&self) -> &OpenCodeClient {
        &self.client
    }

    pub(crate) fn version(&self) -> &str {
        &self.version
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
        let version = client.verify().await?;
        let server = Arc::new(OpenCodeServer::new(
            client,
            version,
            None,
            self.options.clone(),
        ));
        registry
            .external
            .insert(endpoint.to_owned(), (digest, Arc::clone(&server)));
        Ok(server)
    }

    /// Returns an already-connected server for best-effort cleanup without spawning one.
    pub(crate) async fn cached(&self, endpoint: Option<&str>) -> Option<Arc<OpenCodeServer>> {
        let registry = self.registry.lock().await;
        match endpoint {
            None => registry.embedded.as_ref().map(Arc::clone),
            Some(endpoint) => registry
                .external
                .get(endpoint)
                .map(|(_, server)| Arc::clone(server)),
        }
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
        if let Ok(cli_version) = probe_cli_version(&program).await {
            let major = cli_version.trim().trim_start_matches('v').split('.').next();
            if major != Some("2") {
                return Err(OpenCodeError::Unsupported(format!(
                    "CLI version {cli_version}"
                )));
            }
        }
        let password = generate_password()?;
        self.redactor.register(&password);
        let existing_config = std::env::var(CONFIG_CONTENT_VARIABLE).ok();
        let (env, env_remove) = build_server_env(
            existing_config.as_deref(),
            password.expose_secret(),
            &self.options,
        );
        let command = ServerCommand {
            program,
            args: ["serve", "--hostname=127.0.0.1", "--port=0"]
                .map(OsString::from)
                .to_vec(),
            env,
            env_remove,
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
        let version = client.verify().await?;
        Ok(OpenCodeServer::new(
            client,
            version,
            Some(process),
            self.options.clone(),
        ))
    }
}

/// Computes environment overrides for an embedded OpenCode 2 server while
/// preserving user auth/config variables and never replacing unrecognizable
/// inline config.
pub fn build_server_env(
    existing_config_content: Option<&str>,
    password: &str,
    options: &OpenCodeOptions,
) -> (Vec<(OsString, OsString)>, Vec<OsString>) {
    let mut env = vec![(OsString::from(PASSWORD_VARIABLE), OsString::from(password))];
    if options.disable_claude_code_prompt {
        env.push((
            OsString::from(DISABLE_CLAUDE_PROMPT_VARIABLE),
            OsString::from("1"),
        ));
    }
    if options.disable_background_compaction
        && let Some(merged) = merge_disable_background_compaction(existing_config_content)
    {
        env.push((
            OsString::from(CONFIG_CONTENT_VARIABLE),
            OsString::from(merged),
        ));
    }
    let env_remove = vec![OsString::from(LEGACY_PASSWORD_VARIABLE)];
    (env, env_remove)
}

fn merge_disable_background_compaction(existing: Option<&str>) -> Option<String> {
    let mut root = match existing.map(str::trim).filter(|raw| !raw.is_empty()) {
        None => serde_json::Map::new(),
        Some(raw) => match serde_json::from_str::<serde_json::Value>(raw) {
            Ok(serde_json::Value::Object(map)) => map,
            _ => return None,
        },
    };
    let compaction = root
        .entry("compaction")
        .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
    let serde_json::Value::Object(compaction_map) = compaction else {
        return None;
    };
    compaction_map
        .entry("background")
        .or_insert(serde_json::Value::Bool(false));
    serde_json::to_string(&serde_json::Value::Object(root)).ok()
}

async fn probe_cli_version(binary: &Path) -> Result<String, OpenCodeError> {
    let command = ServerCommand {
        program: binary.to_path_buf(),
        args: vec![OsString::from("--version")],
        env: Vec::new(),
        env_remove: vec![OsString::from(LEGACY_PASSWORD_VARIABLE)],
        current_dir: None,
    };
    let mut process =
        ServerProcess::spawn(&command).map_err(|error| OpenCodeError::Start(error.to_string()))?;
    let line = tokio::time::timeout(VERSION_PROBE_TIMEOUT, process.next_line())
        .await
        .map_err(|_| OpenCodeError::Start("version probe timed out".to_owned()))?;
    process.terminate(Duration::from_millis(500)).await;
    let Some(line) = line else {
        return Err(OpenCodeError::Start(
            "version probe returned no output".to_owned(),
        ));
    };
    let version = line
        .split_whitespace()
        .find(|token| looks_like_semver(token))
        .ok_or_else(|| OpenCodeError::Start("version probe output was not a version".to_owned()))?;
    Ok(version.to_owned())
}

fn looks_like_semver(token: &str) -> bool {
    let trimmed = token.trim_start_matches(['v', 'V']);
    let mut parts = trimmed.split('.');
    matches!(
        (parts.next(), parts.next()),
        (Some(major), Some(minor))
            if !major.is_empty()
                && !minor.is_empty()
                && major.bytes().all(|b| b.is_ascii_digit())
                && minor.bytes().take_while(|b| b.is_ascii_digit()).count() > 0
    )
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
