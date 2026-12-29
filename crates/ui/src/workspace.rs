//! Main Harbor desktop shell (`WorkspaceView`) for `echobot`.
//!
//! Owns the sidebar navigation (agents + threads), capability-gated model
//! picker, virtualized streaming transcript (`MessageScroller`), approval card
//! dispatch, composer with honest capability gating, status bar, and modal
//! overlay triggers (`Providers…`, `Agent…`, `Audit…`, `Export…`, `Delete…`).

use std::collections::BTreeSet;
use std::rc::Rc;

use app::store::{Agent, StoredProvider, ThreadRecord};
use core::protocol::{
    AgentId, ApprovalDecisionKind, Block, Command, Cursor, ModelRef, ProviderKind, SandboxOwner,
    SessionStatus, ThreadId, ToolCallId, TurnId,
};
use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::alert::Alert;
use gpui_kit::component::button::{Button, ButtonVariant, ButtonVariants as _};
use gpui_kit::component::input::{InputEvent, Textarea, TextareaState};
use gpui_kit::component::message_scroller::{MessageScroller, MessageScrollerState};
use gpui_kit::component::select::{SearchableVec, Select, SelectEvent, SelectItem, SelectState};
use gpui_kit::component::sidebar::{
    Sidebar, SidebarCollapsible, SidebarFooter, SidebarGroup, SidebarHeader, SidebarMenu,
    SidebarMenuItem, SidebarToggleButton,
};
use gpui_kit::component::status_bar::StatusBar;
use gpui_kit::component::tag::Tag;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, IconName, IndexPath, Sizable as _, Theme, ThemeMode,
    WindowExt as _, h_flex, v_flex,
};
use gpui_kit::{
    App, AppContext as _, ClipboardItem, Context, ElementId, Entity, FocusHandle, Focusable,
    FontWeight, InteractiveElement as _, IntoElement, KeyBinding, ListAlignment,
    ParentElement as _, Render, Role, SharedString, StatefulInteractiveElement as _, Styled as _,
    Subscription, Task, Window, actions, div, prelude::FluentBuilder as _, rems,
};

use crate::bridge::{UiBridge, next_thread_id, next_turn_id};
use crate::components::{TranscriptRowCallbacks, TrustBadge, render_transcript_row};
use crate::dialogs::provider_dialog::secret_status_label;
use crate::dialogs::{AgentDialogView, AuditSheetActions, ProviderDialogView, render_audit_sheet};
use crate::view_model::{TranscriptPatch, TranscriptViewModel};

actions!(
    echobot_workspace,
    [
        NewThread,
        OpenProviders,
        OpenNewAgent,
        ToggleSidebar,
        ToggleTheme,
        OpenAudit,
        InterruptActiveTurn,
    ]
);

const WORKSPACE_KEY_CONTEXT: &str = "EchobotWorkspace";

/// Registers keyboard shortcuts for the `echobot` workspace shell.
pub fn bind_workspace_keys(cx: &mut App) {
    #[cfg(target_os = "macos")]
    let bindings = [
        KeyBinding::new("cmd-n", NewThread, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("cmd-,", OpenProviders, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("cmd-b", ToggleSidebar, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("cmd-shift-a", OpenAudit, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("cmd-shift-t", ToggleTheme, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("escape", InterruptActiveTurn, Some(WORKSPACE_KEY_CONTEXT)),
    ];
    #[cfg(not(target_os = "macos"))]
    let bindings = [
        KeyBinding::new("ctrl-n", NewThread, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("ctrl-,", OpenProviders, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("ctrl-b", ToggleSidebar, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("ctrl-shift-a", OpenAudit, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("ctrl-shift-t", ToggleTheme, Some(WORKSPACE_KEY_CONTEXT)),
        KeyBinding::new("escape", InterruptActiveTurn, Some(WORKSPACE_KEY_CONTEXT)),
    ];
    cx.bind_keys(bindings);
}

/// Optional initial selection supplied when mounting [`WorkspaceView`].
#[derive(Debug, Clone, Default)]
pub struct WorkspaceInitialSelection {
    agent_id: Option<AgentId>,
    thread_id: Option<ThreadId>,
}

impl WorkspaceInitialSelection {
    /// Creates an empty initial selection (defaults to the first persisted
    /// agent and most recent thread).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            agent_id: None,
            thread_id: None,
        }
    }

    /// Selects a specific initial agent.
    #[must_use]
    pub fn with_agent(mut self, agent_id: AgentId) -> Self {
        self.agent_id = Some(agent_id);
        self
    }

    /// Selects a specific initial thread.
    #[must_use]
    pub fn with_thread(mut self, thread_id: ThreadId) -> Self {
        self.thread_id = Some(thread_id);
        self
    }
}

/// One selectable model entry in the capability-gated model picker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelOption {
    model_ref: ModelRef,
    label: SharedString,
    disabled: bool,
}

impl ModelOption {
    /// Returns the underlying canonical [`ModelRef`].
    #[must_use]
    pub fn model_ref(&self) -> &ModelRef {
        &self.model_ref
    }
}

impl SelectItem for ModelOption {
    type Value = ModelRef;

    fn title(&self) -> SharedString {
        self.label.clone()
    }

    fn value(&self) -> &Self::Value {
        &self.model_ref
    }

    fn disabled(&self) -> bool {
        self.disabled
    }
}

/// Primary retained GPUI view for the `echobot` desktop workspace.
pub struct WorkspaceView {
    bridge: UiBridge,
    focus_handle: FocusHandle,
    sidebar_collapsed: bool,
    providers: Vec<StoredProvider>,
    agents: Vec<Agent>,
    threads: Vec<ThreadRecord>,
    selected_agent_id: Option<AgentId>,
    selected_thread_id: Option<ThreadId>,
    available_models: Vec<ModelOption>,
    model_select: Entity<SelectState<SearchableVec<ModelOption>>>,
    composer: Entity<TextareaState>,
    scroller: Entity<MessageScrollerState>,
    transcript: Option<TranscriptViewModel>,
    subscription_task: Option<Task<()>>,
    banner_error: Option<String>,
    status_note: Option<String>,
    _subscriptions: Vec<Subscription>,
}

impl WorkspaceView {
    /// Creates a new workspace view connected to `bridge`.
    pub fn new(
        bridge: UiBridge,
        initial: WorkspaceInitialSelection,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let focus_handle = cx.focus_handle().tab_stop(true);
        let composer = cx.new(|cx| {
            TextareaState::new(window, cx)
                .auto_grow(1, 6)
                .placeholder("Message agent…")
        });
        let scroller =
            cx.new(|cx| MessageScrollerState::new(0, cx).with_alignment(ListAlignment::Top));
        let model_select = cx.new(|cx| {
            SelectState::new(
                SearchableVec::new(Vec::<ModelOption>::new()),
                None,
                window,
                cx,
            )
            .searchable(true)
        });

        let mut subscriptions = Vec::new();
        subscriptions.push(cx.observe(&scroller, |_, _, cx| cx.notify()));
        subscriptions.push(cx.subscribe_in(
            &composer,
            window,
            |this, _, event: &InputEvent, window, cx| {
                if let InputEvent::PressEnter {
                    secondary: false,
                    shift: false,
                } = event
                {
                    this.submit_composer(window, cx);
                }
            },
        ));
        subscriptions.push(cx.subscribe_in(
            &model_select,
            window,
            |this, _, event: &SelectEvent<SearchableVec<ModelOption>>, window, cx| {
                if let SelectEvent::Confirm(Some(model_ref)) = event {
                    this.switch_active_model(model_ref.clone(), window, cx);
                }
            },
        ));

        let mut view = Self {
            bridge,
            focus_handle,
            sidebar_collapsed: false,
            providers: Vec::new(),
            agents: Vec::new(),
            threads: Vec::new(),
            selected_agent_id: initial.agent_id,
            selected_thread_id: initial.thread_id,
            available_models: Vec::new(),
            model_select,
            composer,
            scroller,
            transcript: None,
            subscription_task: None,
            banner_error: None,
            status_note: None,
            _subscriptions: subscriptions,
        };
        view.refresh_workspace_state(window, cx);
        view
    }

    /// Returns the currently loaded [`TranscriptViewModel`], if any thread is
    /// selected.
    #[must_use]
    pub fn transcript(&self) -> Option<&TranscriptViewModel> {
        self.transcript.as_ref()
    }

    /// Returns the currently selected agent identifier, if any.
    #[must_use]
    pub fn selected_agent_id(&self) -> Option<&AgentId> {
        self.selected_agent_id.as_ref()
    }

    /// Returns the currently selected thread identifier, if any.
    #[must_use]
    pub fn selected_thread_id(&self) -> Option<&ThreadId> {
        self.selected_thread_id.as_ref()
    }

    /// Returns the underlying [`UiBridge`].
    #[must_use]
    pub fn bridge(&self) -> &UiBridge {
        &self.bridge
    }

    /// Reloads providers, agents, threads, and the active thread transcript
    /// from the embedded `RuntimeHandle`.
    pub fn refresh_workspace_state(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.providers = self.bridge.runtime().list_providers().unwrap_or_default();
        self.agents = self.bridge.runtime().list_agents().unwrap_or_default();

        if self
            .selected_agent_id
            .as_ref()
            .is_none_or(|id| !self.agents.iter().any(|agent| &agent.id == id))
        {
            self.selected_agent_id = self.agents.first().map(|agent| agent.id.clone());
        }

        self.threads = match &self.selected_agent_id {
            Some(agent_id) => self
                .bridge
                .runtime()
                .list_threads_for_agent(agent_id)
                .unwrap_or_default(),
            None => Vec::new(),
        };

        let target_thread = self
            .selected_thread_id
            .as_ref()
            .filter(|id| self.threads.iter().any(|thread| &thread.id == *id))
            .cloned()
            .or_else(|| self.threads.first().map(|thread| thread.id.clone()));

        let thread_changed = target_thread != self.selected_thread_id || self.transcript.is_none();
        self.selected_thread_id = target_thread.clone();
        self.rebuild_model_options(window, cx);

        if thread_changed {
            match target_thread {
                Some(thread_id) => self.open_thread(thread_id, window, cx),
                None => {
                    self.subscription_task = None;
                    self.transcript = None;
                    self.scroller.update(cx, |state, cx| state.reset(0, cx));
                    self.sync_composer_placeholder(window, cx);
                    cx.notify();
                }
            }
        } else {
            self.sync_composer_placeholder(window, cx);
            cx.notify();
        }
    }

    fn rebuild_model_options(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let mut options = Vec::new();
        let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
        let playground = self.bridge.is_playground();

        for provider in &self.providers {
            let is_local = provider
                .instance
                .endpoint
                .as_deref()
                .is_some_and(is_loopback_url);
            let missing_key = provider.instance.kind == ProviderKind::OpenAiCompatible
                && !provider.has_credential
                && !is_local;
            let harness_unavailable_live =
                provider.instance.kind == ProviderKind::CodexAppServer && !playground;
            let disabled = missing_key || harness_unavailable_live;

            let candidates = default_models_for_provider(provider, &self.agents, &self.threads);
            for model_id in candidates {
                let key = (provider.instance.id.as_str().to_owned(), model_id.clone());
                if !seen.insert(key) {
                    continue;
                }
                let suffix = if harness_unavailable_live {
                    " · Slice 4"
                } else if missing_key {
                    " · Key required"
                } else if matches!(
                    provider.instance.kind,
                    ProviderKind::CodexAppServer | ProviderKind::OpenCode
                ) {
                    " · Harness"
                } else if is_local {
                    " · Local"
                } else {
                    ""
                };
                options.push(ModelOption {
                    model_ref: ModelRef::new(provider.instance.id.clone(), model_id.clone()),
                    label: SharedString::from(format!(
                        "{} · {model_id}{suffix}",
                        provider.instance.display_name
                    )),
                    disabled,
                });
            }
        }

        if let Some(active_model) = self.active_model_ref() {
            let key = (
                active_model.provider.as_str().to_owned(),
                active_model.model_id.clone(),
            );
            if seen.insert(key) {
                options.push(ModelOption {
                    label: SharedString::from(format!(
                        "{} · {}",
                        active_model.provider, active_model.model_id
                    )),
                    model_ref: active_model,
                    disabled: false,
                });
            }
        }

        let active_model = self.active_model_ref();
        let selected_ix = active_model.as_ref().and_then(|active| {
            options
                .iter()
                .position(|opt| &opt.model_ref == active)
                .map(IndexPath::new)
        });

        self.available_models = options.clone();
        self.model_select.update(cx, |state, cx| {
            state.set_items(SearchableVec::new(options), window, cx);
            state.set_selected_index(selected_ix, window, cx);
        });
    }

    fn active_agent(&self) -> Option<&Agent> {
        let id = self.selected_agent_id.as_ref()?;
        self.agents.iter().find(|agent| &agent.id == id)
    }

    fn active_thread_record(&self) -> Option<&ThreadRecord> {
        let id = self.selected_thread_id.as_ref()?;
        self.threads.iter().find(|thread| &thread.id == id)
    }

    fn active_model_ref(&self) -> Option<ModelRef> {
        if let Some(transcript) = &self.transcript {
            return Some(transcript.session().model.clone());
        }
        if let Some(thread) = self.active_thread_record() {
            return Some(thread.model.clone());
        }
        if let Some(agent) = self.active_agent()
            && let (Some(provider), Some(model_id)) =
                (&agent.default_provider_id, &agent.default_model_id)
        {
            return Some(ModelRef::new(provider.clone(), model_id.clone()));
        }
        self.available_models
            .iter()
            .find(|option| !option.disabled)
            .map(|option| option.model_ref.clone())
    }

    fn has_usable_model(&self) -> bool {
        let Some(model) = self.active_model_ref() else {
            return false;
        };
        self.available_models
            .iter()
            .find(|opt| opt.model_ref == model)
            .is_some_and(|opt| !opt.disabled)
    }

    fn select_agent(&mut self, agent_id: AgentId, window: &mut Window, cx: &mut Context<Self>) {
        self.selected_agent_id = Some(agent_id);
        self.selected_thread_id = None;
        self.banner_error = None;
        self.refresh_workspace_state(window, cx);
    }

    fn open_thread(&mut self, thread_id: ThreadId, window: &mut Window, cx: &mut Context<Self>) {
        self.subscription_task = None;
        self.selected_thread_id = Some(thread_id.clone());
        self.banner_error = None;

        match self.bridge.runtime().open_thread(&thread_id, Cursor::ZERO) {
            Ok((resume, mut subscription)) => {
                let mut model = TranscriptViewModel::from_snapshot(resume.snapshot);
                if let Err(error) = model.apply_events(&resume.events) {
                    self.banner_error = Some(format!("Replay error: {error}"));
                }
                let row_count = model.rows().len();
                self.transcript = Some(model);
                self.scroller
                    .update(cx, |state, cx| state.reset(row_count, cx));
                self.rebuild_model_options(window, cx);
                self.sync_composer_placeholder(window, cx);

                let expected_thread = thread_id;
                let task = cx.spawn_in(window, async move |this, cx| {
                    while let Some(batch) = subscription.recv().await {
                        let keep_going = this.update_in(cx, |this, window, cx| {
                            if this.selected_thread_id.as_ref() != Some(&expected_thread) {
                                return false;
                            }
                            this.apply_live_event_batch(&batch.events, window, cx);
                            true
                        });
                        if !matches!(keep_going, Ok(true)) {
                            break;
                        }
                    }
                });
                self.subscription_task = Some(task);
            }
            Err(error) => {
                self.transcript = None;
                self.scroller.update(cx, |state, cx| state.reset(0, cx));
                self.banner_error = Some(error.to_string());
            }
        }
        cx.notify();
    }

    fn apply_live_event_batch(
        &mut self,
        events: &[core::protocol::Event],
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(transcript) = self.transcript.as_mut() else {
            return;
        };
        match transcript.apply_events(events) {
            Ok(patch) => {
                self.apply_scroller_patch(&patch, cx);
                if let Some(agent_id) = &self.selected_agent_id {
                    self.threads = self
                        .bridge
                        .runtime()
                        .list_threads_for_agent(agent_id)
                        .unwrap_or_default();
                }
                self.sync_composer_placeholder(window, cx);
            }
            Err(error) => {
                self.banner_error = Some(format!("Event stream error: {error}"));
            }
        }
        cx.notify();
    }

    fn apply_scroller_patch(&self, patch: &TranscriptPatch, cx: &mut Context<Self>) {
        self.scroller.update(cx, |state, cx| {
            if patch.requires_reset() {
                state.reset(patch.new_len(), cx);
                return;
            }
            if let Some(range) = patch.remeasure_range() {
                let _ = state.remeasure_items(range, cx);
            }
            if patch.new_len() > patch.previous_len() {
                let _ = state.append(patch.new_len() - patch.previous_len(), cx);
            }
        });
    }

    fn sync_composer_placeholder(&self, window: &mut Window, cx: &mut Context<Self>) {
        let agent_name = self
            .active_agent()
            .map_or("agent", |agent| agent.name.as_str());
        let placeholder = match &self.transcript {
            Some(transcript) => transcript
                .composer_policy(agent_name, self.has_usable_model())
                .placeholder()
                .to_owned(),
            None => format!("Message {agent_name}…"),
        };
        self.composer.update(cx, |state, cx| {
            state.set_placeholder(placeholder, window, cx);
        });
    }

    fn create_new_thread(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(agent_id) = self.selected_agent_id.clone() else {
            self.open_agent_dialog(None, window, cx);
            return;
        };
        let Some(model) = self.active_model_ref() else {
            self.open_provider_dialog(window, cx);
            return;
        };
        let thread_id = next_thread_id();
        let title = format!("Thread {}", self.threads.len().saturating_add(1));
        match self
            .bridge
            .runtime()
            .create_thread(&thread_id, &agent_id, &title, &model)
        {
            Ok(_) => {
                self.threads = self
                    .bridge
                    .runtime()
                    .list_threads_for_agent(&agent_id)
                    .unwrap_or_default();
                self.open_thread(thread_id, window, cx);
            }
            Err(error) => {
                self.banner_error = Some(error.to_string());
                cx.notify();
            }
        }
    }

    fn switch_active_model(
        &mut self,
        model: ModelRef,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(thread_id) = self.selected_thread_id.clone() else {
            return;
        };
        let bridge = self.bridge.clone();
        let runtime = bridge.runtime().clone();
        let task = bridge.spawn(async move {
            runtime
                .send_command(Command::SwitchModel { thread_id, model })
                .await
        });
        cx.spawn_in(window, async move |this, cx| {
            let outcome = task.await;
            let _ = this.update_in(cx, |this, window, cx| {
                match outcome {
                    Ok(Ok(())) => {
                        this.banner_error = None;
                        this.rebuild_model_options(window, cx);
                    }
                    Ok(Err(error)) => this.banner_error = Some(error.to_string()),
                    Err(error) => this.banner_error = Some(error.to_string()),
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn submit_composer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let prompt = self.composer.read(cx).value().trim().to_owned();
        if prompt.is_empty() {
            return;
        }
        let Some(thread_id) = self.selected_thread_id.clone() else {
            self.create_new_thread(window, cx);
            return;
        };
        let Some(transcript) = &self.transcript else {
            return;
        };
        let agent_name = self
            .active_agent()
            .map_or("agent", |agent| agent.name.as_str());
        let policy = transcript.composer_policy(agent_name, self.has_usable_model());

        if policy.is_locked_by_approval() {
            return;
        }

        if policy.is_steer_enabled()
            && let Some(active_turn_id) = transcript.session().active_turn.clone()
        {
            self.composer
                .update(cx, |state, cx| state.set_value("", window, cx));
            let bridge = self.bridge.clone();
            let runtime = bridge.runtime().clone();
            let task = bridge.spawn(async move {
                runtime
                    .send_command(Command::SteerTurn {
                        thread_id,
                        turn_id: active_turn_id,
                        prompt,
                    })
                    .await
            });
            cx.spawn_in(window, async move |this, cx| {
                let outcome = task.await;
                let _ = this.update_in(cx, |this, _, cx| {
                    if let Ok(Err(error)) = outcome {
                        this.banner_error = Some(error.to_string());
                    } else if let Err(error) = outcome {
                        this.banner_error = Some(error.to_string());
                    }
                    cx.notify();
                });
            })
            .detach();
            return;
        }

        if !policy.is_send_enabled() {
            return;
        }

        self.composer
            .update(cx, |state, cx| state.set_value("", window, cx));
        self.banner_error = None;
        let turn_id = next_turn_id();
        let bridge = self.bridge.clone();
        let runtime = bridge.runtime().clone();
        let task = bridge.spawn(async move {
            runtime
                .send_command(Command::StartTurn {
                    thread_id,
                    turn_id,
                    input: vec![Block::Text { text: prompt }],
                })
                .await
        });
        cx.spawn_in(window, async move |this, cx| {
            let outcome = task.await;
            let _ = this.update_in(cx, |this, _, cx| {
                match outcome {
                    Ok(Ok(())) => this.banner_error = None,
                    Ok(Err(error)) => this.banner_error = Some(error.to_string()),
                    Err(error) => this.banner_error = Some(error.to_string()),
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn interrupt_active_turn(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(thread_id) = self.selected_thread_id.clone() else {
            return;
        };
        let Some(turn_id) = self
            .transcript
            .as_ref()
            .and_then(|transcript| transcript.session().active_turn.clone())
        else {
            return;
        };
        let bridge = self.bridge.clone();
        let runtime = bridge.runtime().clone();
        let task = bridge.spawn(async move {
            runtime
                .send_command(Command::InterruptTurn { thread_id, turn_id })
                .await
        });
        cx.spawn_in(window, async move |this, cx| {
            let outcome = task.await;
            let _ = this.update_in(cx, |this, _, cx| {
                match outcome {
                    Ok(Ok(())) => {
                        this.banner_error = None;
                        this.status_note = Some("Turn interrupted.".to_owned());
                    }
                    Ok(Err(error)) => this.banner_error = Some(error.to_string()),
                    Err(error) => this.banner_error = Some(error.to_string()),
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn respond_approval(
        &mut self,
        turn_id: TurnId,
        tool_call_id: ToolCallId,
        decision: ApprovalDecisionKind,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(thread_id) = self.selected_thread_id.clone() else {
            return;
        };
        let bridge = self.bridge.clone();
        let runtime = bridge.runtime().clone();
        let task = bridge.spawn(async move {
            runtime
                .send_command(Command::RespondApproval {
                    thread_id,
                    turn_id,
                    tool_call_id,
                    decision,
                })
                .await
        });
        cx.spawn_in(window, async move |this, cx| {
            let outcome = task.await;
            let _ = this.update_in(cx, |this, _, cx| {
                match outcome {
                    Ok(Ok(())) => {
                        this.banner_error = None;
                        this.status_note = Some("Approval decision recorded.".to_owned());
                    }
                    Ok(Err(error)) => this.banner_error = Some(error.to_string()),
                    Err(error) => this.banner_error = Some(error.to_string()),
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn toggle_row_expanded(&mut self, row_id: String, cx: &mut Context<Self>) {
        let Some(transcript) = self.transcript.as_mut() else {
            return;
        };
        let _ = transcript.toggle_row_expanded(&row_id);
        if let Some(ix) = transcript.rows().iter().position(|row| row.id() == row_id) {
            self.scroller.update(cx, |state, cx| {
                let _ = state.remeasure_items(ix..ix + 1, cx);
            });
        }
        cx.notify();
    }

    fn jump_to_pending_approval(&mut self, cx: &mut Context<Self>) {
        if let Some(pending) = self
            .transcript
            .as_ref()
            .and_then(|transcript| transcript.pending_approvals().into_iter().next())
        {
            self.scroller.update(cx, |state, cx| {
                let _ = state.scroll_to_item(pending.row_ix(), cx);
            });
            cx.notify();
        }
    }

    fn open_provider_dialog(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let weak = cx.entity().downgrade();
        let on_changed = Rc::new(move |window: &mut Window, cx: &mut App| {
            let _ = weak.update(cx, |this, cx| {
                this.refresh_workspace_state(window, cx);
            });
        });
        let bridge = self.bridge.clone();
        let dialog_view = cx.new(|cx| ProviderDialogView::new(bridge, on_changed, window, cx));
        window.open_dialog(cx, move |dialog, window, _| {
            dialog
                .title("Providers & credentials")
                .w(rems(38.).to_pixels(window.rem_size()))
                .child(dialog_view.clone())
        });
    }

    fn open_agent_dialog(
        &mut self,
        existing: Option<Agent>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let title = if existing.is_some() {
            "Edit agent"
        } else {
            "New agent"
        };
        let weak = cx.entity().downgrade();
        let on_saved = Rc::new(
            move |agent_id: AgentId, window: &mut Window, cx: &mut App| {
                let _ = weak.update(cx, |this, cx| {
                    this.selected_agent_id = Some(agent_id);
                    this.refresh_workspace_state(window, cx);
                });
            },
        );
        let bridge = self.bridge.clone();
        let dialog_view =
            cx.new(|cx| AgentDialogView::new(bridge, existing.as_ref(), on_saved, window, cx));
        window.open_dialog(cx, move |dialog, window, _| {
            dialog
                .title(title)
                .w(rems(34.).to_pixels(window.rem_size()))
                .child(dialog_view.clone())
        });
    }

    fn open_export_dialog(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(thread_id) = self.selected_thread_id.clone() else {
            return;
        };
        let export = match self.bridge.runtime().export_thread(&thread_id) {
            Ok(export) => export,
            Err(error) => {
                self.banner_error = Some(error.to_string());
                cx.notify();
                return;
            }
        };
        let json = match serde_json::to_string_pretty(&export) {
            Ok(text) => text,
            Err(error) => {
                self.banner_error = Some(error.to_string());
                cx.notify();
                return;
            }
        };
        let title = export.thread.title.clone();
        let event_count = export.events.len();
        let bytes = json.len();
        let preview: String = json.chars().take(1200).collect();
        let weak = cx.entity().downgrade();

        window.open_dialog(cx, move |dialog, window, cx| {
            let theme = cx.theme();
            let json_for_copy = json.clone();
            let weak_for_copy = weak.clone();
            dialog
                .title(format!("Export \"{title}\""))
                .w(rems(36.).to_pixels(window.rem_size()))
                .child(
                    v_flex()
                        .gap_3()
                        .child(
                            div()
                                .text_xs()
                                .text_color(theme.muted_foreground)
                                .child(format!(
                                    "Sanitized JSON export ({event_count} events, {bytes} bytes). API keys and raw secrets are excluded."
                                )),
                        )
                        .child(
                            div()
                                .w_full()
                                .max_h(rems(16.))
                                .overflow_hidden()
                                .p_3()
                                .rounded(theme.radius)
                                .bg(theme.muted)
                                .border_1()
                                .border_color(theme.border)
                                .font_family(theme.mono_font_family.clone())
                                .text_xs()
                                .text_color(theme.foreground)
                                .child(preview.clone()),
                        ),
                )
                .footer(
                    h_flex()
                        .gap_2()
                        .justify_end()
                        .child(
                            Button::new("export-close-btn")
                                .small()
                                .label("Close")
                                .on_click(|_, window, cx| window.close_dialog(cx)),
                        )
                        .child(
                            Button::new("export-copy-btn")
                                .primary()
                                .small()
                                .icon(Icon::new(IconName::Copy).xsmall())
                                .label("Copy JSON")
                                .on_click(move |_, window, cx| {
                                    cx.write_to_clipboard(ClipboardItem::new_string(
                                        json_for_copy.clone(),
                                    ));
                                    let _ = weak_for_copy.update(cx, |this, cx| {
                                        this.status_note =
                                            Some("Copied sanitized thread JSON to clipboard.".to_owned());
                                        cx.notify();
                                    });
                                    window.close_dialog(cx);
                                }),
                        ),
                )
        });
    }

    fn confirm_delete_active_thread(&self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(thread) = self.active_thread_record().cloned() else {
            return;
        };
        let thread_id = thread.id.clone();
        let thread_title = thread.title.clone();
        let bridge = self.bridge.clone();
        let weak = cx.entity().downgrade();
        window.open_alert_dialog(cx, move |alert, _, _| {
            let thread_id = thread_id.clone();
            let bridge = bridge.clone();
            let weak = weak.clone();
            alert
                .confirm()
                .title(format!("Delete \"{thread_title}\"?"))
                .description(
                    "Permanently removes this thread, its turns, snapshots, and events from SQLite.",
                )
                .ok_text("Delete")
                .ok_variant(ButtonVariant::Danger)
                .cancel_text("Cancel")
                .on_ok(move |_, window, cx| {
                    match bridge.runtime().delete_thread(&thread_id) {
                        Ok(_) => {
                            let _ = weak.update(cx, |this, cx| {
                                this.selected_thread_id = None;
                                this.transcript = None;
                                this.status_note = Some("Thread deleted.".to_owned());
                                this.refresh_workspace_state(window, cx);
                            });
                        }
                        Err(error) => {
                            let _ = weak.update(cx, |this, cx| {
                                this.banner_error = Some(error.to_string());
                                cx.notify();
                            });
                        }
                    }
                    true
                })
        });
    }

    fn confirm_delete_active_agent(&self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(agent) = self.active_agent().cloned() else {
            return;
        };
        let agent_id = agent.id.clone();
        let agent_name = agent.name.clone();
        let bridge = self.bridge.clone();
        let weak = cx.entity().downgrade();
        window.open_alert_dialog(cx, move |alert, _, _| {
            let agent_id = agent_id.clone();
            let bridge = bridge.clone();
            let weak = weak.clone();
            alert
                .confirm()
                .title(format!("Delete \"{agent_name}\"?"))
                .description(
                    "Permanently deletes this agent profile and cascades deletion across all of its threads.",
                )
                .ok_text("Delete")
                .ok_variant(ButtonVariant::Danger)
                .cancel_text("Cancel")
                .on_ok(move |_, window, cx| {
                    match bridge.runtime().delete_agent(&agent_id) {
                        Ok(_) => {
                            let _ = weak.update(cx, |this, cx| {
                                this.selected_agent_id = None;
                                this.selected_thread_id = None;
                                this.transcript = None;
                                this.status_note = Some("Agent deleted.".to_owned());
                                this.refresh_workspace_state(window, cx);
                            });
                        }
                        Err(error) => {
                            let _ = weak.update(cx, |this, cx| {
                                this.banner_error = Some(error.to_string());
                                cx.notify();
                            });
                        }
                    }
                    true
                })
        });
    }

    fn open_audit_sheet(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let title = self.active_thread_record().map_or_else(
            || "No active thread".to_owned(),
            |thread| thread.title.clone(),
        );
        let entries = self
            .transcript
            .as_ref()
            .map(TranscriptViewModel::audit_entries)
            .unwrap_or_default();
        let weak_export = cx.entity().downgrade();
        let weak_delete = cx.entity().downgrade();
        let actions = AuditSheetActions::new(
            Rc::new(move |window, cx| {
                window.close_sheet(cx);
                let _ = weak_export.update(cx, |this, cx| this.open_export_dialog(window, cx));
            }),
            Rc::new(move |window, cx| {
                window.close_sheet(cx);
                let _ = weak_delete
                    .update(cx, |this, cx| this.confirm_delete_active_thread(window, cx));
            }),
        );

        window.open_sheet(cx, move |sheet, _, cx| {
            sheet
                .title("Audit & workspace hygiene")
                .size(rems(30.))
                .child(render_audit_sheet(&title, &entries, &actions, cx))
        });
    }

    fn toggle_theme(&self, window: &mut Window, cx: &mut Context<Self>) {
        let next = if cx.theme().is_dark() {
            ThemeMode::Light
        } else {
            ThemeMode::Dark
        };
        Theme::change(next, Some(window), cx);
        cx.notify();
    }

    fn render_sidebar(&self, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let theme = cx.theme();
        let is_dark = theme.is_dark();
        let collapsed = self.sidebar_collapsed;

        let mut agent_menu = SidebarMenu::new();
        for agent in &self.agents {
            let agent_id = agent.id.clone();
            let selected = self.selected_agent_id.as_ref() == Some(&agent_id);
            let item_id = ElementId::from(SharedString::from(format!("agent-row-{agent_id}")));
            agent_menu = agent_menu.child(
                SidebarMenuItem::new(agent.name.clone())
                    .id(item_id)
                    .icon(IconName::Bot)
                    .active(selected)
                    .on_click(cx.listener(move |this, _, window, cx| {
                        this.select_agent(agent_id.clone(), window, cx);
                    })),
            );
        }

        let mut thread_menu = SidebarMenu::new();
        for thread in &self.threads {
            let thread_id = thread.id.clone();
            let selected = self.selected_thread_id.as_ref() == Some(&thread_id);
            let item_id = ElementId::from(SharedString::from(format!("thread-row-{thread_id}")));
            let status_tag = match thread.status {
                SessionStatus::AwaitingApproval => {
                    Some(Tag::warning().outline().small().child("Approval"))
                }
                SessionStatus::AwaitingQuestion => {
                    Some(Tag::warning().outline().small().child("Question"))
                }
                SessionStatus::Running => Some(Tag::info().outline().small().child("Live")),
                SessionStatus::Idle | SessionStatus::Closed => None,
            };
            let mut item = SidebarMenuItem::new(thread.title.clone())
                .id(item_id)
                .icon(IconName::FileText)
                .active(selected)
                .on_click(cx.listener(move |this, _, window, cx| {
                    this.open_thread(thread_id.clone(), window, cx);
                }));
            if let Some(tag) = status_tag {
                let status = thread.status;
                let _ = tag;
                item = item.suffix(move |_, _| match status {
                    SessionStatus::AwaitingApproval => {
                        Tag::warning().outline().small().child("Approval")
                    }
                    SessionStatus::AwaitingQuestion => {
                        Tag::warning().outline().small().child("Question")
                    }
                    _ => Tag::info().outline().small().child("Live"),
                });
            }
            thread_menu = thread_menu.child(item);
        }

        let weak_new_agent = cx.entity().downgrade();
        let weak_new_thread = cx.entity().downgrade();
        let active_agent_for_edit = self.active_agent().cloned();
        let weak_edit_agent = cx.entity().downgrade();

        let agents_group = SidebarGroup::new("Agents")
            .suffix(move |_, _| {
                let weak_add = weak_new_agent.clone();
                let weak_edit = weak_edit_agent.clone();
                let existing = active_agent_for_edit.clone();
                h_flex()
                    .gap_1()
                    .when_some(existing, |row, agent| {
                        row.child(
                            Button::new("edit-agent-btn")
                                .ghost()
                                .xsmall()
                                .accessibility_label("Edit active agent")
                                .tooltip("Edit active agent")
                                .icon(Icon::new(IconName::Settings2).xsmall())
                                .on_click(move |_, window, cx| {
                                    let _ = weak_edit.update(cx, |this, cx| {
                                        this.open_agent_dialog(Some(agent.clone()), window, cx);
                                    });
                                }),
                        )
                    })
                    .child(
                        Button::new("new-agent-btn")
                            .ghost()
                            .xsmall()
                            .accessibility_label("New agent")
                            .tooltip("New agent…")
                            .icon(Icon::new(IconName::Plus).xsmall())
                            .on_click(move |_, window, cx| {
                                let _ = weak_add.update(cx, |this, cx| {
                                    this.open_agent_dialog(None, window, cx);
                                });
                            }),
                    )
            })
            .child(agent_menu);

        let threads_group = SidebarGroup::new("Threads")
            .suffix(move |_, _| {
                let weak_thread = weak_new_thread.clone();
                Button::new("new-thread-icon-btn")
                    .ghost()
                    .xsmall()
                    .accessibility_label("New thread")
                    .tooltip("New thread")
                    .icon(Icon::new(IconName::Plus).xsmall())
                    .on_click(move |_, window, cx| {
                        let _ =
                            weak_thread.update(cx, |this, cx| this.create_new_thread(window, cx));
                    })
            })
            .child(thread_menu);

        let header = SidebarHeader::new().child(
            v_flex()
                .w_full()
                .gap_2()
                .child(
                    h_flex()
                        .w_full()
                        .items_center()
                        .justify_between()
                        .when(!collapsed, |row| {
                            row.child(
                                h_flex()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        div()
                                            .text_sm()
                                            .font_weight(FontWeight::SEMIBOLD)
                                            .text_color(theme.sidebar_foreground)
                                            .child("echobot"),
                                    )
                                    .when(self.bridge.is_playground(), |brand| {
                                        brand.child(
                                            Tag::secondary().outline().small().child("Playground"),
                                        )
                                    }),
                            )
                        })
                        .child(
                            SidebarToggleButton::new()
                                .collapsed(collapsed)
                                .accessibility_label("Toggle sidebar")
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.sidebar_collapsed = !this.sidebar_collapsed;
                                    cx.notify();
                                })),
                        ),
                )
                .when(!collapsed, |col| {
                    col.child(
                        h_flex()
                            .w_full()
                            .gap_2()
                            .child(
                                Button::new("sidebar-new-thread-btn")
                                    .flex_1()
                                    .small()
                                    .icon(Icon::new(IconName::Plus).xsmall())
                                    .label("New thread")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.create_new_thread(window, cx);
                                    })),
                            )
                            .child(
                                Button::new("sidebar-providers-btn")
                                    .ghost()
                                    .small()
                                    .icon(Icon::new(IconName::Settings).xsmall())
                                    .label("Providers…")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.open_provider_dialog(window, cx);
                                    })),
                            ),
                    )
                }),
        );

        let footer = SidebarFooter::new().child(
            h_flex()
                .w_full()
                .items_center()
                .justify_between()
                .gap_1()
                .child(
                    Button::new("toggle-theme-btn")
                        .ghost()
                        .xsmall()
                        .accessibility_label(if is_dark {
                            "Switch to light theme"
                        } else {
                            "Switch to dark theme"
                        })
                        .icon(
                            Icon::new(if is_dark {
                                IconName::Sun
                            } else {
                                IconName::Moon
                            })
                            .xsmall(),
                        )
                        .when(!collapsed, |button| {
                            button.label(if is_dark { "Light" } else { "Dark" })
                        })
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.toggle_theme(window, cx);
                        })),
                )
                .when(!collapsed && self.active_agent().is_some(), |row| {
                    row.child(
                        Button::new("delete-agent-btn")
                            .ghost()
                            .xsmall()
                            .accessibility_label("Delete active agent")
                            .label("Delete agent…")
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.confirm_delete_active_agent(window, cx);
                            })),
                    )
                }),
        );

        Sidebar::new("workspace-sidebar")
            .w(rems(17.5))
            .collapsible(SidebarCollapsible::Icon)
            .collapsed(collapsed)
            .header(header)
            .child(agents_group)
            .child(threads_group)
            .footer(footer)
    }

    fn render_thread_header(&self, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let theme = cx.theme();
        let agent_name = self
            .active_agent()
            .map_or("Workspace", |agent| agent.name.as_str());
        let thread_title = self
            .active_thread_record()
            .map_or("No thread selected", |thread| thread.title.as_str());
        let sandbox_owner = self
            .transcript
            .as_ref()
            .map(|transcript| transcript.capabilities().sandbox_owner)
            .unwrap_or(SandboxOwner::Echobot);
        let has_thread = self.selected_thread_id.is_some();

        h_flex()
            .id("thread-header")
            .w_full()
            .min_w_0()
            .items_center()
            .gap_2()
            .px_4()
            .py_2()
            .border_b_1()
            .border_color(theme.border)
            .bg(theme.background)
            .child(
                h_flex()
                    .flex_1()
                    .min_w_0()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child(agent_name.to_owned()),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child("/"),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .overflow_hidden()
                            .whitespace_nowrap()
                            .truncate()
                            .text_sm()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(theme.foreground)
                            .child(thread_title.to_owned()),
                    ),
            )
            .child(
                div().w(rems(16.)).child(
                    Select::new(&self.model_select)
                        .small()
                        .placeholder("Select model…"),
                ),
            )
            .child(TrustBadge::new("header-trust-badge", sandbox_owner))
            .child(
                Button::new("header-audit-btn")
                    .ghost()
                    .small()
                    .disabled(!has_thread)
                    .icon(Icon::new(IconName::BookOpen).xsmall())
                    .label("Audit…")
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.open_audit_sheet(window, cx);
                    })),
            )
            .child(
                Button::new("header-export-btn")
                    .ghost()
                    .small()
                    .disabled(!has_thread)
                    .label("Export…")
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.open_export_dialog(window, cx);
                    })),
            )
            .child(
                Button::new("header-delete-btn")
                    .ghost()
                    .small()
                    .disabled(!has_thread)
                    .accessibility_label("Delete thread")
                    .label("Delete…")
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.confirm_delete_active_thread(window, cx);
                    })),
            )
    }

    fn render_empty_state(&self, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let theme = cx.theme();
        let has_provider = !self.providers.is_empty();
        let has_agent = !self.agents.is_empty();
        let (headline, detail) = if !has_provider {
            (
                "Connect a model provider",
                "Add an OpenAI-compatible API key (stored in your OS keyring or encrypted vault) or point to a local Ollama / LM Studio server.",
            )
        } else if !has_agent {
            (
                "Create your first local agent",
                "Give an agent a workspace directory, instructions, and default model to keep project context isolated.",
            )
        } else {
            (
                "Ready in Supervised mode",
                "Send a prompt below. Every tool action will ask for explicit, single-use approval with exact arguments and honest sandbox badges.",
            )
        };

        v_flex()
            .id("transcript-empty-state")
            .test_support()
            .size_full()
            .items_center()
            .justify_center()
            .px_6()
            .child(
                v_flex()
                    .w_full()
                    .max_w(rems(32.))
                    .gap_4()
                    .p_6()
                    .rounded(theme.radius_lg)
                    .bg(theme.group_box)
                    .border_1()
                    .border_color(theme.border)
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .child(Icon::new(IconName::Bot).text_color(theme.primary))
                            .child(
                                div()
                                    .text_base()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(theme.foreground)
                                    .child(headline),
                            ),
                    )
                    .child(
                        div()
                            .text_sm()
                            .text_color(theme.muted_foreground)
                            .child(detail),
                    )
                    .child(
                        h_flex()
                            .gap_2()
                            .flex_wrap()
                            .child(
                                Button::new("empty-providers-btn")
                                    .small()
                                    .when(!has_provider, |button| button.primary())
                                    .label("Providers…")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.open_provider_dialog(window, cx);
                                    })),
                            )
                            .child(
                                Button::new("empty-new-agent-btn")
                                    .small()
                                    .when(has_provider && !has_agent, |button| button.primary())
                                    .label("New agent…")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.open_agent_dialog(None, window, cx);
                                    })),
                            )
                            .when(has_agent && self.selected_thread_id.is_none(), |row| {
                                row.child(
                                    Button::new("empty-new-thread-btn")
                                        .primary()
                                        .small()
                                        .label("New thread")
                                        .on_click(cx.listener(|this, _, window, cx| {
                                            this.create_new_thread(window, cx);
                                        })),
                                )
                            }),
                    ),
            )
    }

    fn render_transcript(&self, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let Some(transcript) = &self.transcript else {
            return self.render_empty_state(cx).into_any_element();
        };
        if transcript.rows().is_empty() {
            return self.render_empty_state(cx).into_any_element();
        }

        let rows = Rc::new(transcript.rows().to_vec());
        let expanded: Rc<BTreeSet<String>> = Rc::new(
            rows.iter()
                .filter(|row| transcript.is_row_expanded(row.id()))
                .map(|row| row.id().to_owned())
                .collect(),
        );
        let weak_toggle = cx.entity().downgrade();
        let weak_approve = cx.entity().downgrade();
        let callbacks = TranscriptRowCallbacks::new(
            Rc::new(move |row_id, _, cx| {
                let _ = weak_toggle.update(cx, |this, cx| this.toggle_row_expanded(row_id, cx));
            }),
            Rc::new(move |turn_id, tool_call_id, decision, window, cx| {
                let _ = weak_approve.update(cx, |this, cx| {
                    this.respond_approval(turn_id, tool_call_id, decision, window, cx);
                });
            }),
        );

        MessageScroller::new(
            "transcript-scroller",
            self.scroller.clone(),
            move |ix, window, cx| {
                let Some(row) = rows.get(ix) else {
                    return div().into_any_element();
                };
                let is_expanded = expanded.contains(row.id());
                render_transcript_row(row, is_expanded, &callbacks, window, cx)
            },
        )
        .w_full()
        .h_full()
        .into_any_element()
    }

    fn render_composer(&self, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let theme = cx.theme();
        let agent_name = self
            .active_agent()
            .map_or("agent", |agent| agent.name.as_str());
        let policy = self
            .transcript
            .as_ref()
            .map(|transcript| transcript.composer_policy(agent_name, self.has_usable_model()));
        let locked = policy.as_ref().is_some_and(|p| p.is_locked_by_approval());
        let can_send = policy.as_ref().is_some_and(|p| p.is_send_enabled());
        let can_stop = policy.as_ref().is_some_and(|p| p.is_stop_enabled());
        let can_steer = policy.as_ref().is_some_and(|p| p.is_steer_enabled());
        let capability_note = policy
            .as_ref()
            .and_then(|p| p.capability_note().map(str::to_owned));
        let is_running = self
            .transcript
            .as_ref()
            .is_some_and(|t| t.session().status == SessionStatus::Running);
        let is_scrolled_up = self.scroller.read(cx).is_scrolled_up();
        let input_disabled = locked || (!can_send && !can_steer);

        div()
            .w_full()
            .px_6()
            .pb_4()
            .pt_2()
            .border_t_1()
            .border_color(theme.border)
            .bg(theme.background)
            .child(
                v_flex()
                    .w_full()
                    .max_w(rems(46.))
                    .mx_auto()
                    .gap_2()
                    .when(locked, |col| {
                        col.child(
                            h_flex()
                                .id("composer-approval-lock")
                                .role(Role::Status)
                                .test_support()
                                .aria_label("Answer the approval above to continue")
                                .w_full()
                                .items_center()
                                .justify_between()
                                .gap_2()
                                .px_3()
                                .py_2()
                                .rounded(theme.radius)
                                .bg(theme.group_box)
                                .border_1()
                                .border_color(theme.warning)
                                .child(
                                    h_flex()
                                        .items_center()
                                        .gap_2()
                                        .child(
                                            Icon::new(IconName::TriangleAlert)
                                                .small()
                                                .text_color(theme.warning),
                                        )
                                        .child(
                                            div()
                                                .text_xs()
                                                .font_weight(FontWeight::MEDIUM)
                                                .text_color(theme.foreground)
                                                .child("Answer the approval above to continue"),
                                        ),
                                )
                                .child(
                                    Button::new("jump-to-approval-btn")
                                        .ghost()
                                        .xsmall()
                                        .label("Jump to approval")
                                        .on_click(cx.listener(|this, _, _, cx| {
                                            this.jump_to_pending_approval(cx);
                                        })),
                                ),
                        )
                    })
                    .child(
                        v_flex()
                            .w_full()
                            .gap_2()
                            .p_2()
                            .rounded(theme.radius_lg)
                            .bg(theme.group_box)
                            .border_1()
                            .border_color(theme.border)
                            .child(
                                Textarea::new(&self.composer)
                                    .accessibility_id("composer-input")
                                    .aria_label("Message composer")
                                    .appearance(false)
                                    .bordered(false)
                                    .disabled(input_disabled),
                            )
                            .child(
                                h_flex()
                                    .w_full()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        div()
                                            .flex_1()
                                            .text_xs()
                                            .text_color(theme.muted_foreground)
                                            .child(
                                                capability_note.unwrap_or_else(|| {
                                                    if is_running && can_steer {
                                                        "Enter to steer active turn · Shift+Enter for newline"
                                                            .to_owned()
                                                    } else if locked {
                                                        "Composer locked while approval is pending"
                                                            .to_owned()
                                                    } else {
                                                        "Supervised mode · Enter to send · Shift+Enter for newline"
                                                            .to_owned()
                                                    }
                                                }),
                                            ),
                                    )
                                    .when(is_scrolled_up, |row| {
                                        row.child(
                                            Button::new("jump-latest-btn")
                                                .ghost()
                                                .xsmall()
                                                .icon(Icon::new(IconName::ArrowDown).xsmall())
                                                .label("Latest")
                                                .on_click(cx.listener(|this, _, _, cx| {
                                                    this.scroller.update(cx, |state, cx| {
                                                        state.scroll_to_end(cx);
                                                    });
                                                })),
                                        )
                                    })
                                    .when(can_stop, |row| {
                                        row.child(
                                            Button::new("stop-turn-btn")
                                                .danger()
                                                .small()
                                                .icon(Icon::new(IconName::Square).xsmall())
                                                .label("Stop")
                                                .on_click(cx.listener(|this, _, window, cx| {
                                                    this.interrupt_active_turn(window, cx);
                                                })),
                                        )
                                    })
                                    .when(is_running && can_steer, |row| {
                                        row.child(
                                            Button::new("steer-turn-btn")
                                                .primary()
                                                .small()
                                                .icon(Icon::new(IconName::ArrowUp).xsmall())
                                                .label("Steer")
                                                .on_click(cx.listener(|this, _, window, cx| {
                                                    this.submit_composer(window, cx);
                                                })),
                                        )
                                    })
                                    .when(!is_running && !locked, |row| {
                                        row.child(
                                            Button::new("send-turn-btn")
                                                .primary()
                                                .small()
                                                .disabled(!can_send)
                                                .icon(Icon::new(IconName::ArrowUp).xsmall())
                                                .label("Send")
                                                .on_click(cx.listener(|this, _, window, cx| {
                                                    this.submit_composer(window, cx);
                                                })),
                                        )
                                    }),
                            ),
                    ),
            )
    }

    fn render_status_bar(&self, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let theme = cx.theme();
        let vault_label = secret_status_label(self.bridge.runtime().secret_store_status());
        let model_label = self.active_model_ref().map_or_else(
            || "No model selected".to_owned(),
            |model| format!("{} · {}", model.provider, model.model_id),
        );
        let (state_text, usage_text) = match &self.transcript {
            Some(transcript) => {
                let pending = transcript.pending_approvals().len();
                let status = if pending > 0 {
                    format!(
                        "{pending} approval{} pending",
                        if pending == 1 { "" } else { "s" }
                    )
                } else {
                    match transcript.session().status {
                        SessionStatus::Idle => "Idle".to_owned(),
                        SessionStatus::Running => "Streaming…".to_owned(),
                        SessionStatus::AwaitingApproval => "Awaiting approval".to_owned(),
                        SessionStatus::AwaitingQuestion => "Awaiting question".to_owned(),
                        SessionStatus::Closed => "Closed".to_owned(),
                    }
                };
                let usage = transcript.total_usage();
                let usage_str = if usage.total_tokens > 0 {
                    format!(
                        "{} in · {} out tokens",
                        usage.input_tokens, usage.output_tokens
                    )
                } else {
                    String::new()
                };
                (status, usage_str)
            }
            None => ("Idle".to_owned(), String::new()),
        };

        StatusBar::new()
            .left(
                div()
                    .font_family(theme.mono_font_family.clone())
                    .child(model_label),
            )
            .child(
                h_flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .id("statusbar-session-state")
                            .role(Role::Status)
                            .test_support()
                            .aria_label(state_text.clone())
                            .child(state_text),
                    )
                    .when(!usage_text.is_empty(), |row| {
                        row.child("·").child(
                            div()
                                .font_family(theme.mono_font_family.clone())
                                .child(usage_text),
                        )
                    })
                    .when_some(self.status_note.clone(), |row, note| {
                        row.child("·").child(note)
                    }),
            )
            .right(
                Button::new("statusbar-vault-btn")
                    .ghost()
                    .xsmall()
                    .label(vault_label)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.open_provider_dialog(window, cx);
                    })),
            )
    }
}

impl Focusable for WorkspaceView {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl Render for WorkspaceView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let bg = cx.theme().background;
        let fg = cx.theme().foreground;
        let sidebar = self.render_sidebar(cx);
        let thread_header = self.render_thread_header(cx);
        let transcript = self.render_transcript(cx);
        let composer = self.render_composer(cx);
        let status_bar = self.render_status_bar(cx);

        v_flex()
            .id("echobot-workspace")
            .size_full()
            .bg(bg)
            .text_color(fg)
            .track_focus(&self.focus_handle)
            .key_context(WORKSPACE_KEY_CONTEXT)
            .on_action(cx.listener(|this, _: &NewThread, window, cx| {
                this.create_new_thread(window, cx);
            }))
            .on_action(cx.listener(|this, _: &OpenProviders, window, cx| {
                this.open_provider_dialog(window, cx);
            }))
            .on_action(cx.listener(|this, _: &OpenNewAgent, window, cx| {
                this.open_agent_dialog(None, window, cx);
            }))
            .on_action(cx.listener(|this, _: &ToggleSidebar, _, cx| {
                this.sidebar_collapsed = !this.sidebar_collapsed;
                cx.notify();
            }))
            .on_action(cx.listener(|this, _: &ToggleTheme, window, cx| {
                this.toggle_theme(window, cx);
            }))
            .on_action(cx.listener(|this, _: &OpenAudit, window, cx| {
                this.open_audit_sheet(window, cx);
            }))
            .on_action(cx.listener(|this, _: &InterruptActiveTurn, window, cx| {
                if !window.has_active_dialog(cx) && !window.has_active_sheet(cx) {
                    this.interrupt_active_turn(window, cx);
                }
            }))
            .child(
                h_flex()
                    .items_stretch()
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .child(sidebar)
                    .child(
                        v_flex()
                            .flex_1()
                            .min_w_0()
                            .min_h_0()
                            .h_full()
                            .bg(bg)
                            .child(thread_header)
                            .when_some(self.banner_error.clone(), |col, error| {
                                col.child(
                                    div().px_4().pt_2().child(
                                        Alert::error("workspace-error-banner", error)
                                            .small()
                                            .on_close(cx.listener(|this, _, _, cx| {
                                                this.banner_error = None;
                                                cx.notify();
                                            })),
                                    ),
                                )
                            })
                            .child(
                                div()
                                    .flex_1()
                                    .min_h_0()
                                    .min_w_0()
                                    .w_full()
                                    .child(transcript),
                            )
                            .child(composer),
                    ),
            )
            .child(status_bar)
    }
}

fn is_loopback_url(endpoint: &str) -> bool {
    endpoint.starts_with("http://127.0.0.1")
        || endpoint.starts_with("http://localhost")
        || endpoint.starts_with("http://[::1]")
}

fn default_models_for_provider(
    provider: &StoredProvider,
    agents: &[Agent],
    threads: &[ThreadRecord],
) -> Vec<String> {
    let mut models = Vec::new();
    for agent in agents {
        if agent.default_provider_id.as_ref() == Some(&provider.instance.id)
            && let Some(model_id) = &agent.default_model_id
        {
            models.push(model_id.clone());
        }
    }
    for thread in threads {
        if thread.model.provider == provider.instance.id {
            models.push(thread.model.model_id.clone());
        }
    }
    match provider.instance.kind {
        ProviderKind::CodexAppServer => {
            models.push("o4-mini".to_owned());
        }
        ProviderKind::OpenCode => {
            models.push("opencode/big-pickle".to_owned());
        }
        ProviderKind::OpenAiCompatible => {
            if provider
                .instance
                .endpoint
                .as_deref()
                .is_some_and(|url| url.contains("11434"))
            {
                models.push("qwen2.5-coder:14b".to_owned());
                models.push("llama3.2:latest".to_owned());
            } else {
                models.push("gpt-4o-mini".to_owned());
                models.push("gpt-4.1".to_owned());
            }
        }
    }
    models
}
