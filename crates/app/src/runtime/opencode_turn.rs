//! The runtime side of OpenCode turns: session setup, then persisting the
//! driver's events through the shared turn processor.

use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use core::protocol::{Block, CoreError, EventId, EventPayload, Session, ThreadId, TurnId};
use core::reducers::ReducedEvent;
use futures_util::future::{Either, select};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::{
    CONTROL_CHANNEL_CAPACITY, ProcessOutcome, RuntimeError, RuntimeHandle, ThreadStateHandle,
    TurnProcessor, lock, wait_for_cancellation, wait_for_deadline,
};
use crate::chat_model::ModelInfo;
use crate::opencode::{
    ModelSelection, OpenCodeServer, SessionSettings, TurnChannels, TurnControl, TurnRequest,
    TurnSignal, drive_turn, ensure_session,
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
    state_handle: ThreadStateHandle,
    session: SessionRequest,
    prompt: String,
    control: mpsc::Receiver<TurnControl>,
    cancel: watch::Receiver<bool>,
}

struct PreparedSession {
    server: Arc<OpenCodeServer>,
    session_id: String,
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
        if !input
            .iter()
            .any(|block| matches!(block, Block::Text { text } if !text.trim().is_empty()))
        {
            return Err(RuntimeError::InvalidCommand(
                "OpenCode turns need a text prompt".to_owned(),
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
        let job = OpenCodeJob {
            thread_id: thread_id.clone(),
            turn_id,
            state_handle,
            session: SessionRequest {
                provider: provider.clone(),
                password,
                workspace_root: agent.workspace_root,
                title,
                instructions: agent.instructions,
                model,
            },
            prompt: begun.prepared,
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
            state_handle,
            session,
            prompt,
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
                    .drive_opencode(processor, &turn_id, prepared, prompt, control, cancel)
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
        };
        let session = ensure_session(server.client(), existing.as_ref(), &settings)
            .await
            .map_err(|error| error.to_string())?;
        if existing.is_none_or(|native| native.session_id != session.session_id) {
            let native = NativeSession {
                session_id: session.session_id.clone(),
                workspace_root: request.workspace_root,
            };
            lock(&self.inner.store)
                .set_native_session(thread_id, provider_id, &native)
                .map_err(|error| error.to_string())?;
        }
        Ok(PreparedSession {
            server,
            session_id: session.session_id,
            notice: session.notice,
        })
    }

    async fn drive_opencode(
        &self,
        mut processor: TurnProcessor<'_>,
        turn_id: &TurnId,
        prepared: PreparedSession,
        prompt: String,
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
        let options = prepared.server.options();
        let grace = options.interrupt_timeout.saturating_mul(2) + Duration::from_secs(1);
        let (signals, mut incoming) = mpsc::channel(SIGNAL_CHANNEL_CAPACITY);
        let mut driver = tokio::spawn(drive_turn(
            TurnRequest {
                server: prepared.server,
                turn_id: turn_id.clone(),
                session_id: prepared.session_id,
                prompt,
            },
            TurnChannels {
                control,
                cancel: cancel.clone(),
                signals,
            },
        ));
        let finished =
            match persist_signals(&mut processor, &mut incoming, &mut cancel, grace).await {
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
