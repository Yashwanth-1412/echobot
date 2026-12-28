//! Drives one turn: sends the prompt, reduces the session's events, forwards
//! steer, approval, and interrupt requests, and watches liveness so every turn
//! ends.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use core::protocol::{ApprovalDecisionKind, ToolCallId, TurnId};
use core::reducers::ReducedEvent;
use core::reducers::opencode::{
    OpenCodeAction, OpenCodeConfig, OpenCodeReducer, OpenCodeReduction,
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use super::events::StreamMessage;
use super::{OpenCodeError, OpenCodeServer};

const DECLINE_MESSAGE: &str = "The user declined this request. Do not retry it; continue without \
                               it or ask how to proceed.";
const FORM_CANCEL_MESSAGE: &str = "This client cannot show interactive questions. Ask in plain \
                                   text instead.";
/// Consecutive liveness checks an inactive turn survives before it fails.
const IDLE_CHECKS_BEFORE_FAILURE: u32 = 2;

/// Output of the driver, consumed in order by the runtime.
pub(crate) enum TurnSignal {
    Events(Vec<ReducedEvent>),
    /// Answered once every earlier event is persisted.
    Acknowledge(oneshot::Sender<Result<(), String>>),
}

/// A request from the runtime for the running turn.
pub(crate) enum TurnControl {
    Steer {
        text: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Approve {
        tool_call_id: ToolCallId,
        decision: ApprovalDecisionKind,
        reply: oneshot::Sender<Result<(), String>>,
    },
}

pub(crate) struct TurnRequest {
    pub(crate) server: Arc<OpenCodeServer>,
    pub(crate) turn_id: TurnId,
    pub(crate) session_id: String,
    pub(crate) prompt: String,
}

pub(crate) struct TurnChannels {
    pub(crate) control: mpsc::Receiver<TurnControl>,
    pub(crate) cancel: watch::Receiver<bool>,
    pub(crate) signals: mpsc::Sender<TurnSignal>,
}

/// Runs one turn until the reducer terminates it.
pub(crate) async fn drive_turn(request: TurnRequest, mut channels: TurnChannels) {
    let TurnRequest {
        server,
        turn_id,
        session_id,
        prompt,
    } = request;
    let watchdog = Instant::now() + server.options().watchdog_interval;
    let mut driver = Driver {
        reducer: OpenCodeReducer::new(OpenCodeConfig::new(turn_id, session_id.clone())),
        server,
        session_id,
        signals: channels.signals.clone(),
        stop_deadline: None,
        held_deadline: None,
        watchdog,
        idle_checks: 0,
    };
    let mut events = match driver.server.events().subscribe(&driver.session_id).await {
        Ok(events) => events,
        Err(error) => return driver.fail("event_stream", error.to_string()).await,
    };
    if *channels.cancel.borrow() {
        return driver.force_interrupt().await;
    }
    let client = driver.server.client();
    match client.prompt(&driver.session_id, &prompt, None).await {
        Ok(inbox_id) => driver.reducer.await_prompt(inbox_id),
        Err(error) => return driver.fail("prompt_failed", error.to_string()).await,
    }
    driver.run(&mut events, &mut channels).await;
}

struct Driver {
    server: Arc<OpenCodeServer>,
    session_id: String,
    reducer: OpenCodeReducer,
    signals: mpsc::Sender<TurnSignal>,
    stop_deadline: Option<Instant>,
    held_deadline: Option<Instant>,
    watchdog: Instant,
    idle_checks: u32,
}

enum Step {
    Cancelled,
    Abandoned,
    Control(Option<TurnControl>),
    Stream(Option<StreamMessage>),
    Deadline,
}

impl Driver {
    async fn run(
        &mut self,
        events: &mut mpsc::Receiver<StreamMessage>,
        channels: &mut TurnChannels,
    ) {
        let mut control_open = true;
        while !self.reducer.is_terminated() {
            let deadline = [self.stop_deadline, self.held_deadline]
                .into_iter()
                .flatten()
                .fold(self.watchdog, Instant::min);
            let step = next_step(
                self.stop_deadline.is_none().then_some(&mut channels.cancel),
                control_open.then_some(&mut channels.control),
                events,
                &self.signals,
                deadline,
            )
            .await;
            match step {
                Step::Cancelled => self.stop().await,
                Step::Abandoned => return self.stop_server().await,
                Step::Control(Some(control)) => self.control(control).await,
                Step::Control(None) => control_open = false,
                Step::Stream(Some(StreamMessage::Event(event))) => self.on_event(&event).await,
                Step::Stream(Some(StreamMessage::Reconnected)) => self.reconcile().await,
                Step::Stream(Some(StreamMessage::Lost(reason))) => {
                    self.fail("event_stream_lost", reason).await;
                }
                Step::Stream(None) => {
                    let reason = "the OpenCode event stream fell behind".to_owned();
                    self.fail("event_stream_lost", reason).await;
                }
                Step::Deadline => self.on_deadline().await,
            }
        }
    }

    async fn send(&self, events: Vec<ReducedEvent>) {
        if !events.is_empty() {
            let _ = self.signals.send(TurnSignal::Events(events)).await;
        }
    }

    async fn acknowledge(&self, reply: oneshot::Sender<Result<(), String>>) {
        let _ = self.signals.send(TurnSignal::Acknowledge(reply)).await;
    }

    /// Asks OpenCode to stop, ignoring failures and unresponsive servers.
    async fn stop_server(&self) {
        let interrupt = self.server.client().interrupt(&self.session_id);
        let _ = tokio::time::timeout(self.server.options().interrupt_timeout, interrupt).await;
    }

    async fn cancel_pending_inputs(&self) {
        for inbox_id in self.reducer.undelivered_inputs() {
            let cancel = self
                .server
                .client()
                .cancel_inbox(&self.session_id, &inbox_id);
            let _ = tokio::time::timeout(self.server.options().interrupt_timeout, cancel).await;
        }
    }

    async fn fail(&mut self, raw: &str, message: String) {
        self.stop_server().await;
        let events = self.reducer.fail(raw, message);
        self.send(events).await;
    }

    async fn force_interrupt(&mut self) {
        let events = self.reducer.force_interrupt("local_interrupt");
        self.send(events).await;
    }

    /// Handles a user interrupt: the server confirms through its event stream,
    /// or the turn is closed locally after the deadline.
    async fn stop(&mut self) {
        let deadline = Instant::now() + self.server.options().interrupt_timeout;
        self.stop_deadline = Some(deadline);
        self.cancel_pending_inputs().await;
        let interrupt = self.server.client().interrupt(&self.session_id);
        if !matches!(
            tokio::time::timeout_at(deadline, interrupt).await,
            Ok(Ok(()))
        ) {
            self.force_interrupt().await;
        }
    }

    async fn on_event(&mut self, event: &Value) {
        self.watchdog = Instant::now() + self.server.options().watchdog_interval;
        self.idle_checks = 0;
        let kind = event
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let reduction = self.reducer.feed(event);
        let server_ended = matches!(
            kind,
            "session.execution.succeeded"
                | "session.execution.failed"
                | "session.execution.interrupted"
                | "session.deleted"
        );
        self.apply(reduction, server_ended).await;
        if self.stop_deadline.is_some()
            && kind == "session.execution.started"
            && !self.reducer.is_terminated()
        {
            self.stop_server().await;
        }
    }

    /// Forwards a reduction, stopping the server first when the turn ended
    /// without the server ending it.
    async fn apply(&mut self, reduction: OpenCodeReduction, server_ended: bool) {
        if self.reducer.is_terminated() && !server_ended {
            self.stop_server().await;
        }
        self.send(reduction.events).await;
        for action in reduction.actions {
            let OpenCodeAction::CancelForm { form_id } = action;
            self.cancel_form(&form_id).await;
        }
        if self.reducer.is_held() {
            let timeout = self.server.options().steer_timeout;
            self.held_deadline
                .get_or_insert_with(|| Instant::now() + timeout);
        } else {
            self.held_deadline = None;
        }
    }

    async fn cancel_form(&mut self, form_id: &str) {
        let client = self.server.client();
        match client
            .cancel_form(&self.session_id, form_id, FORM_CANCEL_MESSAGE)
            .await
        {
            Ok(())
            | Err(OpenCodeError::Status {
                status: 404 | 409, ..
            }) => {}
            Err(error) => {
                let message = format!("could not cancel an OpenCode question: {error}");
                self.fail("form_cancel_failed", message).await;
            }
        }
    }

    async fn on_deadline(&mut self) {
        let now = Instant::now();
        if self.stop_deadline.is_some_and(|deadline| now >= deadline) {
            self.stop_server().await;
            self.force_interrupt().await;
        } else if self.held_deadline.is_some_and(|deadline| now >= deadline) {
            self.held_deadline = None;
            self.cancel_pending_inputs().await;
            let events = self.reducer.finish_held();
            self.send(events).await;
        } else if now >= self.watchdog {
            self.check_liveness().await;
        }
    }

    /// Fails a quiet turn OpenCode is no longer running, so a lost terminal
    /// event cannot leave it hanging.
    async fn check_liveness(&mut self) {
        self.watchdog = Instant::now() + self.server.options().watchdog_interval;
        if self.reducer.has_pending_permissions() || self.reducer.is_held() {
            self.idle_checks = 0;
            return;
        }
        if matches!(
            self.server.client().is_active(&self.session_id).await,
            Ok(true)
        ) {
            self.idle_checks = 0;
            return;
        }
        self.idle_checks += 1;
        if self.idle_checks >= IDLE_CHECKS_BEFORE_FAILURE {
            let message = "OpenCode stopped running this turn without reporting how it ended";
            self.fail("stalled", message.to_owned()).await;
        }
    }

    /// Recovers requests and the outcome that a reconnect may have dropped.
    async fn reconcile(&mut self) {
        self.reducer.stop_awaiting_prompt();
        let client = self.server.client();
        let missed = async {
            let permissions = client.pending_permissions(&self.session_id).await?;
            let forms = client.pending_forms(&self.session_id).await?;
            let outcome = if client.is_active(&self.session_id).await? {
                None
            } else {
                let session = client.session(&self.session_id).await?;
                Some(session.and_then(|session| session.outcome))
            };
            Ok::<_, OpenCodeError>((permissions, forms, outcome))
        }
        .await;
        let (permissions, forms, ended) = match missed {
            Ok(missed) => missed,
            Err(error) => {
                let message = format!("could not recover after reconnecting: {error}");
                return self.fail("event_stream_gap", message).await;
            }
        };
        for request in permissions {
            self.on_event(&json!({ "type": "permission.asked", "data": request }))
                .await;
        }
        for form in forms {
            self.on_event(&json!({ "type": "form.created", "data": { "form": form } }))
                .await;
        }
        let Some(outcome) = ended else {
            return;
        };
        if self.reducer.is_terminated() {
            return;
        }
        if outcome.as_deref() == Some("interrupted") {
            self.force_interrupt().await;
        } else {
            let message = "lost the OpenCode event stream before the turn finished, so the \
                           reply may be incomplete";
            self.fail("event_stream_gap", message.to_owned()).await;
        }
    }

    async fn control(&mut self, control: TurnControl) {
        match control {
            TurnControl::Steer { text, reply } => self.steer(text, reply).await,
            TurnControl::Approve {
                tool_call_id,
                decision,
                reply,
            } => self.approve(&tool_call_id, decision, reply).await,
        }
    }

    async fn steer(&mut self, text: String, reply: oneshot::Sender<Result<(), String>>) {
        if self.stop_deadline.is_some() || !self.reducer.can_steer() {
            let _ = reply.send(Err(
                "the turn cannot be steered while it is stopping or waiting for approval"
                    .to_owned(),
            ));
            return;
        }
        let client = self.server.client();
        match client.prompt(&self.session_id, &text, Some("steer")).await {
            Ok(inbox_id) => {
                let events = self.reducer.steer_accepted(inbox_id, text);
                self.send(events).await;
                self.acknowledge(reply).await;
            }
            Err(error) => {
                let _ = reply.send(Err(error.to_string()));
            }
        }
    }

    /// Replies to OpenCode. Its grants are broader than `echobot`'s file-scope
    /// grant, so every acceptance is sent and recorded as one-time.
    async fn approve(
        &mut self,
        tool_call_id: &ToolCallId,
        decision: ApprovalDecisionKind,
        reply: oneshot::Sender<Result<(), String>>,
    ) {
        let Some(request_id) = self
            .reducer
            .permission(tool_call_id)
            .map(|permission| permission.request_id.clone())
        else {
            let _ = reply.send(Err("this approval is no longer pending".to_owned()));
            return;
        };
        let (answer, message, recorded) = match decision {
            ApprovalDecisionKind::AcceptOnce | ApprovalDecisionKind::AcceptAlwaysFileScope => {
                ("once", None, ApprovalDecisionKind::AcceptOnce)
            }
            ApprovalDecisionKind::Decline => (
                "reject",
                Some(DECLINE_MESSAGE),
                ApprovalDecisionKind::Decline,
            ),
            ApprovalDecisionKind::Cancel => ("reject", None, ApprovalDecisionKind::Cancel),
        };
        let client = self.server.client();
        match client
            .reply_permission(&self.session_id, &request_id, answer, message)
            .await
        {
            Ok(()) => {
                let events = self.reducer.resolve_approval(tool_call_id, recorded);
                self.send(events).await;
                self.acknowledge(reply).await;
            }
            Err(OpenCodeError::Status { status: 404, .. }) => {
                let events = self
                    .reducer
                    .resolve_approval(tool_call_id, ApprovalDecisionKind::Cancel);
                self.send(events).await;
                let _ = reply.send(Err("OpenCode no longer waits for this approval".to_owned()));
            }
            Err(error) => {
                let _ = reply.send(Err(error.to_string()));
            }
        }
    }
}

async fn next_step(
    cancel: Option<&mut watch::Receiver<bool>>,
    mut control: Option<&mut mpsc::Receiver<TurnControl>>,
    events: &mut mpsc::Receiver<StreamMessage>,
    signals: &mpsc::Sender<TurnSignal>,
    deadline: Instant,
) -> Step {
    let mut cancelled = pin!(async move {
        match cancel {
            Some(cancel) => {
                while !*cancel.borrow() {
                    if cancel.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            }
            None => std::future::pending::<()>().await,
        }
    });
    let mut abandoned = pin!(signals.closed());
    let mut timer = pin!(tokio::time::sleep_until(deadline));
    std::future::poll_fn(|context| {
        if cancelled.as_mut().poll(context).is_ready() {
            return Poll::Ready(Step::Cancelled);
        }
        if abandoned.as_mut().poll(context).is_ready() {
            return Poll::Ready(Step::Abandoned);
        }
        if let Some(control) = control.as_mut()
            && let Poll::Ready(message) = control.poll_recv(context)
        {
            return Poll::Ready(Step::Control(message));
        }
        if let Poll::Ready(message) = events.poll_recv(context) {
            return Poll::Ready(Step::Stream(message));
        }
        timer.as_mut().poll(context).map(|()| Step::Deadline)
    })
    .await
}
