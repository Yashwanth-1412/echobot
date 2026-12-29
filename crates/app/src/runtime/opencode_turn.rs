//! The runtime side of OpenCode turns: session setup, then persisting the
//! driver's events through the shared turn processor.

use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use core::protocol::{
    Block, CoreError, EventId, EventPayload, ProviderInstanceId, Session, ThreadId, TurnId,
};
use core::reducers::ReducedEvent;
use futures_util::future::{Either, select};
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::{
    CONTROL_CHANNEL_CAPACITY, ProcessOutcome, RuntimeError, RuntimeHandle, ThreadStateHandle,
    TurnProcessor, lock, wait_for_cancellation, wait_for_deadline,
};
use crate::chat_model::ModelInfo;
use crate::opencode::{
    McpServerConfig, McpServerInfo, ModelSelection, OpenCodeCatalog, OpenCodeServer,
    OpenCodeUsageLimits, PromptFile, SessionMessagesPage, SessionSettings, TurnChannels,
    TurnControl, TurnRequest, TurnSignal, drive_turn, ensure_session, validate_attachment_uri,
};
use crate::secrets::SecretValue;
use crate::store::{Agent, NativeSession, StoredProvider};

const SIGNAL_CHANNEL_CAPACITY: usize = 64;

/// What the adapter needs to open the thread's native session.
struct SessionRequest {
    provider: StoredProvider,
    password: Option<SecretValue>,
    workspace_root: String,
    title: String,
    instructions: String,
    model: ModelSelection,
}

struct OpenCodeJob {
    thread_id: ThreadId,
    turn_id: TurnId,
    provider_id: ProviderInstanceId,
    workspace_root: String,
    state_handle: ThreadStateHandle,
    session: SessionRequest,
    prompt_id: String,
    prompt: String,
    files: Vec<PromptFile>,
    control: mpsc::Receiver<TurnControl>,
    cancel: watch::Receiver<bool>,
}

struct PreparedSession {
    server: Arc<OpenCodeServer>,
    session_id: String,
    mcp_server_names: Vec<String>,
    notice: Option<&'static str>,
}

/// How persisting the driver's output ended.
enum DriverOutcome {
    Terminal,
    Overdue,
    Closed,
    PersistFailed(RuntimeError),
}

enum SignalStep {
    Cancelled,
    Overdue,
    FlushDue,
    Signal(Option<TurnSignal>),
}

impl RuntimeHandle {
    pub(super) async fn list_opencode_models(
        &self,
        provider: &StoredProvider,
    ) -> Result<Vec<ModelInfo>, RuntimeError> {
        let password = match endpoint(provider) {
            Some(_) => self.stored_secret(provider)?,
            None => None,
        };
        let server = self
            .inner
            .opencode
            .connect(endpoint(provider), password)
            .await
            .map_err(|error| self.opencode_error(&error))?;
        let models = server
            .models()
            .await
            .map_err(|error| self.opencode_error(&error))?;
        let redact = |text: String| self.inner.redactor.redact(&text);
        Ok(models
            .into_iter()
            .map(|model| ModelInfo {
                id: redact(model.id),
                display_name: model.display_name.map(redact),
                owned_by: model.owned_by.map(redact),
                created: model.created,
            })
            .collect())
    }

    async fn connect_opencode_provider(
        &self,
        provider_id: &ProviderInstanceId,
    ) -> Result<Arc<OpenCodeServer>, RuntimeError> {
        self.ensure_running()?;
        let provider = {
            let store = lock(&self.inner.store);
            store
                .get_provider(provider_id)
                .map_err(RuntimeError::store)?
                .ok_or_else(|| RuntimeError::ProviderNotFound(provider_id.to_string()))?
        };
        if provider.instance.kind != core::protocol::ProviderKind::OpenCode {
            return Err(RuntimeError::UnsupportedProvider(provider_id.to_string()));
        }
        let password = match endpoint(&provider) {
            Some(_) => self.stored_secret(&provider)?,
            None => None,
        };
        self.inner
            .opencode
            .connect(endpoint(&provider), password)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Reads the enriched OpenCode 2 model catalog, default model, and provider names.
    pub async fn opencode_catalog(
        &self,
        provider_id: &ProviderInstanceId,
        location: Option<&str>,
    ) -> Result<OpenCodeCatalog, RuntimeError> {
        let server = self.connect_opencode_provider(provider_id).await?;
        let mut catalog = server
            .client()
            .catalog(location)
            .await
            .map_err(|error| self.opencode_error(&error))?;
        let redact = |text: String| self.inner.redactor.redact(&text);
        catalog.default_model_id = catalog.default_model_id.map(redact);
        for model in &mut catalog.models {
            model.id = redact(std::mem::take(&mut model.id));
            model.provider_name = model.provider_name.take().map(redact);
            model.display_name = model.display_name.take().map(redact);
        }
        for provider in &mut catalog.providers {
            provider.name = redact(std::mem::take(&mut provider.name));
        }
        Ok(catalog)
    }

    /// Reads OpenCode workspace usage limits when supported by the server.
    pub async fn opencode_usage_limits(
        &self,
        provider_id: &ProviderInstanceId,
        location: Option<&str>,
    ) -> Result<Option<OpenCodeUsageLimits>, RuntimeError> {
        let server = self.connect_opencode_provider(provider_id).await?;
        let mut limits = server
            .client()
            .usage_limits(location)
            .await
            .map_err(|error| self.opencode_error(&error))?;
        if let Some(limits) = &mut limits {
            limits.workspace_name = limits
                .workspace_name
                .take()
                .map(|name| self.inner.redactor.redact(&name));
        }
        Ok(limits)
    }

    /// Lists MCP servers registered on an OpenCode 2 server for an optional location.
    pub async fn list_opencode_mcp_servers(
        &self,
        provider_id: &ProviderInstanceId,
        location: Option<&str>,
    ) -> Result<Vec<McpServerInfo>, RuntimeError> {
        let server = self.connect_opencode_provider(provider_id).await?;
        server
            .client()
            .list_mcp_servers(location)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Registers and connects an MCP server on an OpenCode 2 server.
    pub async fn register_opencode_mcp_server(
        &self,
        provider_id: &ProviderInstanceId,
        name: &str,
        location: Option<&str>,
        config: &McpServerConfig,
    ) -> Result<(), RuntimeError> {
        let server = self.connect_opencode_provider(provider_id).await?;
        server
            .client()
            .put_mcp_server(name, location, config)
            .await
            .map_err(|error| self.opencode_error(&error))?;
        server
            .client()
            .connect_mcp_server(name, location)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Disconnects and removes an MCP server from an OpenCode 2 server.
    pub async fn remove_opencode_mcp_server(
        &self,
        provider_id: &ProviderInstanceId,
        name: &str,
        location: Option<&str>,
    ) -> Result<(), RuntimeError> {
        let server = self.connect_opencode_provider(provider_id).await?;
        let _ = server.client().disconnect_mcp_server(name, location).await;
        server
            .client()
            .delete_mcp_server(name, location)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Forks the OpenCode session bound to a thread and persists the new binding.
    pub async fn fork_opencode_session(
        &self,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
        before_message_id: Option<&str>,
    ) -> Result<NativeSession, RuntimeError> {
        let existing = lock(&self.inner.store)
            .native_session(thread_id, provider_id)
            .map_err(RuntimeError::store)?
            .ok_or_else(|| {
                RuntimeError::OpenCode("no OpenCode session bound to thread".to_owned())
            })?;
        let server = self.connect_opencode_provider(provider_id).await?;
        let new_session_id = server
            .client()
            .fork_session(&existing.session_id, before_message_id)
            .await
            .map_err(|error| self.opencode_error(&error))?;
        let updated = NativeSession {
            session_id: new_session_id,
            workspace_root: existing.workspace_root,
            parent_session_id: Some(existing.session_id),
            last_message_id: before_message_id.map(str::to_owned),
            mcp_servers: existing.mcp_servers,
            server_version: Some(server.version().to_owned()),
        };
        lock(&self.inner.store)
            .set_native_session(thread_id, provider_id, &updated)
            .map_err(RuntimeError::store)?;
        Ok(updated)
    }

    /// Stages a revert on the OpenCode session bound to a thread.
    pub async fn stage_opencode_revert(
        &self,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
        message_id: &str,
        part_id: Option<&str>,
    ) -> Result<Value, RuntimeError> {
        let existing = lock(&self.inner.store)
            .native_session(thread_id, provider_id)
            .map_err(RuntimeError::store)?
            .ok_or_else(|| {
                RuntimeError::OpenCode("no OpenCode session bound to thread".to_owned())
            })?;
        let server = self.connect_opencode_provider(provider_id).await?;
        server
            .client()
            .stage_revert(&existing.session_id, message_id, part_id)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Commits a staged revert on the OpenCode session bound to a thread.
    pub async fn commit_opencode_revert(
        &self,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
    ) -> Result<(), RuntimeError> {
        let existing = lock(&self.inner.store)
            .native_session(thread_id, provider_id)
            .map_err(RuntimeError::store)?
            .ok_or_else(|| {
                RuntimeError::OpenCode("no OpenCode session bound to thread".to_owned())
            })?;
        let server = self.connect_opencode_provider(provider_id).await?;
        server
            .client()
            .commit_revert(&existing.session_id)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Clears a staged revert on the OpenCode session bound to a thread.
    pub async fn clear_opencode_revert(
        &self,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
    ) -> Result<(), RuntimeError> {
        let existing = lock(&self.inner.store)
            .native_session(thread_id, provider_id)
            .map_err(RuntimeError::store)?
            .ok_or_else(|| {
                RuntimeError::OpenCode("no OpenCode session bound to thread".to_owned())
            })?;
        let server = self.connect_opencode_provider(provider_id).await?;
        server
            .client()
            .clear_revert(&existing.session_id)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Reads one page of native OpenCode message history for a thread.
    pub async fn list_opencode_messages(
        &self,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
        limit: Option<u32>,
        order: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<SessionMessagesPage, RuntimeError> {
        let existing = lock(&self.inner.store)
            .native_session(thread_id, provider_id)
            .map_err(RuntimeError::store)?
            .ok_or_else(|| {
                RuntimeError::OpenCode("no OpenCode session bound to thread".to_owned())
            })?;
        let server = self.connect_opencode_provider(provider_id).await?;
        server
            .client()
            .list_messages(&existing.session_id, limit, order, cursor)
            .await
            .map_err(|error| self.opencode_error(&error))
    }

    /// Best-effort remote session cleanup for bindings removed during local deletion.
    /// Never spawns a new OpenCode server and ignores transport/status errors.
    pub(super) fn schedule_opencode_cleanup(&self, bindings: Vec<(Option<String>, String)>) {
        if bindings.is_empty() {
            return;
        }
        let handle = self.clone();
        tokio::spawn(async move {
            for (endpoint, session_id) in bindings {
                if let Some(server) = handle.inner.opencode.cached(endpoint.as_deref()).await {
                    let _ = server.client().delete_session(&session_id).await;
                }
            }
        });
    }

    /// Persists the turn start and spawns the OpenCode turn. An agent workspace
    /// must exist locally when the server is the embedded one.
    pub(super) fn start_opencode_turn(
        &self,
        thread_id: &ThreadId,
        turn_id: TurnId,
        input: Vec<Block>,
        state_handle: ThreadStateHandle,
        provider: &StoredProvider,
        agent: Agent,
    ) -> Result<(), RuntimeError> {
        let model_id = lock(&state_handle).session.model.model_id.clone();
        let model = ModelSelection::parse(&model_id)
            .map_err(|error| RuntimeError::InvalidCommand(error.to_string()))?;
        let has_text = input
            .iter()
            .any(|block| matches!(block, Block::Text { text } if !text.trim().is_empty()));
        let mut files = Vec::new();
        for block in &input {
            if let Block::Attachment {
                name,
                mime_type,
                uri,
                size_bytes,
            } = block
            {
                let validated_uri = validate_attachment_uri(uri, mime_type, *size_bytes)
                    .map_err(|error| RuntimeError::InvalidCommand(error.to_string()))?;
                files.push(PromptFile {
                    uri: validated_uri,
                    name: (!name.trim().is_empty()).then(|| self.inner.redactor.redact(name)),
                });
            }
        }
        if !has_text && files.is_empty() {
            return Err(RuntimeError::InvalidCommand(
                "OpenCode turns need a text prompt or attachment".to_owned(),
            ));
        }
        let password = match endpoint(provider) {
            Some(_) => self.stored_secret(provider)?,
            None => {
                let root = Path::new(&agent.workspace_root);
                if !(root.is_absolute() && root.is_dir()) {
                    return Err(RuntimeError::InvalidCommand(format!(
                        "OpenCode needs an existing absolute workspace directory: {}",
                        self.inner.redactor.redact(&agent.workspace_root)
                    )));
                }
                None
            }
        };
        let title = self
            .get_thread(thread_id)?
            .map(|thread| thread.title)
            .unwrap_or_default();
        let (control, control_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);
        let _holds_off_shutdown = self.admit()?;
        let begun = self.begin_turn(
            thread_id,
            &turn_id,
            input,
            &state_handle,
            Some(control),
            latest_prompt,
        )?;
        let prompt_id = opencode_prompt_id(&turn_id);
        let provider_id = provider.instance.id.clone();
        let workspace_root = agent.workspace_root.clone();
        let job = OpenCodeJob {
            thread_id: thread_id.clone(),
            turn_id,
            provider_id,
            workspace_root,
            state_handle,
            session: SessionRequest {
                provider: provider.clone(),
                password,
                workspace_root: agent.workspace_root,
                title,
                instructions: agent.instructions,
                model,
            },
            prompt_id,
            prompt: begun.prepared,
            files,
            control: control_rx,
            cancel: begun.cancel,
        };
        let handle = self.clone();
        tokio::spawn(async move {
            let _done = begun.done;
            handle.run_opencode_turn(job).await;
        });
        Ok(())
    }

    async fn run_opencode_turn(self, job: OpenCodeJob) {
        let OpenCodeJob {
            thread_id,
            turn_id,
            provider_id,
            workspace_root,
            state_handle,
            session,
            prompt_id,
            prompt,
            files,
            control,
            cancel,
        } = job;
        let mut processor = TurnProcessor::new(&self, &thread_id, &turn_id, &state_handle);
        let mut cancel_setup = cancel.clone();
        let prepared = {
            let cancelled = pin!(wait_for_cancellation(&mut cancel_setup));
            let setup = pin!(self.prepare_session(&thread_id, session));
            match select(cancelled, setup).await {
                Either::Left(_) => None,
                Either::Right((prepared, _)) => Some(prepared),
            }
        };
        let finished = match prepared {
            None => processor.finish_interrupted(),
            Some(Err(message)) => processor.finish_failed("opencode_error", message),
            Some(Ok(prepared)) => {
                return self
                    .drive_opencode(
                        processor,
                        &thread_id,
                        &provider_id,
                        &workspace_root,
                        &turn_id,
                        prepared,
                        prompt_id,
                        prompt,
                        files,
                        control,
                        cancel,
                    )
                    .await;
            }
        };
        if finished.is_err() {
            self.clear_active_turn_if_matches(&state_handle, &turn_id);
        }
    }

    /// Connects to the server and finds or creates the thread's session,
    /// recording it before anything is sent to it.
    async fn prepare_session(
        &self,
        thread_id: &ThreadId,
        request: SessionRequest,
    ) -> Result<PreparedSession, String> {
        let server = self
            .inner
            .opencode
            .connect(endpoint(&request.provider), request.password)
            .await
            .map_err(|error| error.to_string())?;
        let provider_id = &request.provider.instance.id;
        let existing = lock(&self.inner.store)
            .native_session(thread_id, provider_id)
            .map_err(|error| error.to_string())?;
        let title = self.inner.redactor.redact(&request.title);
        let instructions = self.inner.redactor.redact(&request.instructions);
        let settings = SessionSettings {
            workspace_root: &request.workspace_root,
            title: &title,
            instructions: &instructions,
            model: &request.model,
            mcp_servers: &server.options().mcp_servers,
        };
        let session = ensure_session(server.client(), existing.as_ref(), &settings)
            .await
            .map_err(|error| error.to_string())?;
        let needs_persist = existing.as_ref().is_none_or(|native| {
            native.session_id != session.session_id
                || native.mcp_servers != session.mcp_server_names
                || native.server_version.as_deref() != Some(server.version())
        });
        if needs_persist {
            let native = NativeSession {
                session_id: session.session_id.clone(),
                workspace_root: request.workspace_root,
                parent_session_id: existing
                    .as_ref()
                    .and_then(|native| native.parent_session_id.clone()),
                last_message_id: existing
                    .as_ref()
                    .and_then(|native| native.last_message_id.clone()),
                mcp_servers: session.mcp_server_names.clone(),
                server_version: Some(server.version().to_owned()),
            };
            lock(&self.inner.store)
                .set_native_session(thread_id, provider_id, &native)
                .map_err(|error| error.to_string())?;
        }
        Ok(PreparedSession {
            server,
            session_id: session.session_id,
            mcp_server_names: session.mcp_server_names,
            notice: session.notice,
        })
    }

    #[expect(clippy::too_many_arguments, reason = "internal turn driver handoff")]
    async fn drive_opencode(
        &self,
        mut processor: TurnProcessor<'_>,
        thread_id: &ThreadId,
        provider_id: &ProviderInstanceId,
        workspace_root: &str,
        turn_id: &TurnId,
        prepared: PreparedSession,
        prompt_id: String,
        prompt: String,
        files: Vec<PromptFile>,
        control: mpsc::Receiver<TurnControl>,
        mut cancel: watch::Receiver<bool>,
    ) {
        if let Some(notice) = prepared.notice {
            let notice = ReducedEvent {
                id: EventId::new(format!("{turn_id}:notice")),
                payload: EventPayload::Error {
                    turn_id: Some(turn_id.clone()),
                    error: CoreError::InvalidInput {
                        reason: notice.to_owned(),
                    },
                },
            };
            if let Err(error) = processor.process(notice) {
                self.clear_active_turn_if_matches(processor.state_handle, turn_id);
                let _ = processor.finish_failed("opencode_error", error.to_string());
                return;
            }
        }
        let server_version = prepared.server.version().to_owned();
        let options = prepared.server.options();
        let grace = options.interrupt_timeout.saturating_mul(2) + Duration::from_secs(1);
        let (signals, mut incoming) = mpsc::channel(SIGNAL_CHANNEL_CAPACITY);
        let mut driver = tokio::spawn(drive_turn(
            TurnRequest {
                server: prepared.server,
                turn_id: turn_id.clone(),
                session_id: prepared.session_id.clone(),
                prompt_id: Some(prompt_id),
                prompt,
                files,
            },
            TurnChannels {
                control,
                cancel: cancel.clone(),
                signals,
            },
        ));
        let mut meta = NativeSessionMeta {
            runtime: self,
            thread_id,
            provider_id,
            workspace_root,
            session_id: prepared.session_id,
            parent_session_id: None,
            last_message_id: None,
            mcp_servers: prepared.mcp_server_names,
            server_version,
        };
        let finished =
            match persist_signals(&mut processor, &mut meta, &mut incoming, &mut cancel, grace)
                .await
            {
                DriverOutcome::Terminal => Ok(()),
                DriverOutcome::Overdue => processor.finish_interrupted(),
                DriverOutcome::Closed if *cancel.borrow() => processor.finish_interrupted(),
                DriverOutcome::Closed => processor.finish_failed(
                    "opencode_error",
                    "the OpenCode turn ended without a result".to_owned(),
                ),
                DriverOutcome::PersistFailed(error) => {
                    self.clear_active_turn_if_matches(processor.state_handle, turn_id);
                    processor.finish_failed("opencode_error", error.to_string())
                }
            };
        if finished.is_err() {
            self.clear_active_turn_if_matches(processor.state_handle, turn_id);
        }
        drop(incoming);
        if tokio::time::timeout(grace, &mut driver).await.is_err() {
            driver.abort();
        }
    }
}

struct NativeSessionMeta<'a> {
    runtime: &'a RuntimeHandle,
    thread_id: &'a ThreadId,
    provider_id: &'a ProviderInstanceId,
    workspace_root: &'a str,
    session_id: String,
    parent_session_id: Option<String>,
    last_message_id: Option<String>,
    mcp_servers: Vec<String>,
    server_version: String,
}

impl NativeSessionMeta<'_> {
    fn persist(&self) {
        let native = NativeSession {
            session_id: self.session_id.clone(),
            workspace_root: self.workspace_root.to_owned(),
            parent_session_id: self.parent_session_id.clone(),
            last_message_id: self.last_message_id.clone(),
            mcp_servers: self.mcp_servers.clone(),
            server_version: Some(self.server_version.clone()),
        };
        let _ = lock(&self.runtime.inner.store).set_native_session(
            self.thread_id,
            self.provider_id,
            &native,
        );
    }
}

fn opencode_prompt_id(turn_id: &TurnId) -> String {
    let mut sanitized = String::with_capacity(turn_id.as_str().len() + 4);
    sanitized.push_str("msg_");
    for ch in turn_id.as_str().chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            sanitized.push(ch);
        } else {
            sanitized.push('_');
        }
    }
    sanitized.truncate(128);
    sanitized
}

fn endpoint(provider: &StoredProvider) -> Option<&str> {
    provider
        .instance
        .endpoint
        .as_deref()
        .filter(|endpoint| !endpoint.is_empty())
}

/// The persisted, redacted text of the turn's user message.
fn latest_prompt(session: &Session) -> String {
    session
        .turns
        .last()
        .and_then(|turn| turn.items.first())
        .map(|item| {
            item.blocks
                .iter()
                .filter_map(|block| match block {
                    Block::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

/// Persists driver output until the turn ends. After a cancellation the driver
/// gets `grace` to report the outcome before the runtime closes the turn.
async fn persist_signals(
    processor: &mut TurnProcessor<'_>,
    meta: &mut NativeSessionMeta<'_>,
    incoming: &mut mpsc::Receiver<TurnSignal>,
    cancel: &mut watch::Receiver<bool>,
    grace: Duration,
) -> DriverOutcome {
    let mut overdue = None;
    loop {
        match next_signal(incoming, cancel, overdue, processor.deadline).await {
            SignalStep::Cancelled => overdue = Some(Instant::now() + grace),
            SignalStep::Overdue => return DriverOutcome::Overdue,
            SignalStep::FlushDue => {
                if let Err(error) = processor.flush(false) {
                    return DriverOutcome::PersistFailed(error);
                }
            }
            SignalStep::Signal(Some(TurnSignal::Events(events))) => {
                for event in events {
                    match processor.process(event) {
                        Ok(ProcessOutcome::Terminal) => return DriverOutcome::Terminal,
                        Ok(ProcessOutcome::Continue) => {}
                        Err(error) => return DriverOutcome::PersistFailed(error),
                    }
                }
            }
            SignalStep::Signal(Some(TurnSignal::SessionReplaced {
                new_session_id,
                parent_session_id,
            })) => {
                meta.session_id = new_session_id;
                meta.parent_session_id = Some(parent_session_id);
                meta.persist();
            }
            SignalStep::Signal(Some(TurnSignal::LastMessageId(message_id))) => {
                meta.last_message_id = Some(message_id);
                meta.persist();
            }
            SignalStep::Signal(Some(TurnSignal::Acknowledge(reply))) => {
                let persisted = processor.flush(false).map_err(|error| error.to_string());
                let _ = reply.send(persisted);
            }
            SignalStep::Signal(None) => return DriverOutcome::Closed,
        }
    }
}

async fn next_signal(
    incoming: &mut mpsc::Receiver<TurnSignal>,
    cancel: &mut watch::Receiver<bool>,
    overdue: Option<Instant>,
    flush_at: Option<Instant>,
) -> SignalStep {
    let cancelled = pin!(async {
        if overdue.is_some() {
            std::future::pending::<()>().await;
        }
        wait_for_cancellation(cancel).await;
    });
    let overdue_timer = pin!(wait_for_deadline(overdue));
    let flush_timer = pin!(wait_for_deadline(flush_at));
    let signal = pin!(incoming.recv());
    let stopping = pin!(select(cancelled, overdue_timer));
    let output = pin!(select(flush_timer, signal));
    match select(stopping, output).await {
        Either::Left((Either::Left(_), _)) => SignalStep::Cancelled,
        Either::Left((Either::Right(_), _)) => SignalStep::Overdue,
        Either::Right((Either::Left(_), _)) => SignalStep::FlushDue,
        Either::Right((Either::Right((signal, _)), _)) => SignalStep::Signal(signal),
    }
}
