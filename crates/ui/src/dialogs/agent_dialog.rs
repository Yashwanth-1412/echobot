//! Agent create/edit view rendered inside a modal `Dialog`.

use std::rc::Rc;

use app::store::{Agent, AgentSpec, StoredProvider};
use core::protocol::{AgentId, ProviderInstanceId, ProviderKind};
use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::alert::Alert;
use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::form::{Field, Form};
use gpui_kit::component::input::{Input, InputState, Textarea, TextareaState};
use gpui_kit::component::{ActiveTheme as _, Sizable as _, WindowExt as _, h_flex, v_flex};
use gpui_kit::{
    App, AppContext as _, Context, ElementId, Entity, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, SharedString, Styled as _, Window, div,
    prelude::FluentBuilder as _,
};

use crate::bridge::{UiBridge, next_agent_id};

/// Callback invoked after creating or updating an agent profile.
pub type AgentSavedCallback = Rc<dyn Fn(AgentId, &mut Window, &mut App)>;

/// Retained dialog view for creating or editing a local [`Agent`] profile.
pub struct AgentDialogView {
    bridge: UiBridge,
    editing_agent_id: Option<AgentId>,
    providers: Vec<StoredProvider>,
    selected_provider_id: Option<ProviderInstanceId>,
    name_input: Entity<InputState>,
    workspace_input: Entity<InputState>,
    model_input: Entity<InputState>,
    instructions_input: Entity<TextareaState>,
    error_message: Option<String>,
    on_saved: AgentSavedCallback,
}

impl AgentDialogView {
    /// Creates an agent dialog view; pass `existing = Some(&agent)` to edit an
    /// existing profile.
    pub fn new(
        bridge: UiBridge,
        existing: Option<&Agent>,
        on_saved: AgentSavedCallback,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let providers = bridge.runtime().list_providers().unwrap_or_default();
        let default_workspace = std::env::current_dir()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|_| "/tmp".to_owned());
        let selected_provider_id = existing
            .and_then(|agent| agent.default_provider_id.clone())
            .or_else(|| {
                providers
                    .first()
                    .map(|provider| provider.instance.id.clone())
            });

        let initial_name = existing.map(|agent| agent.name.clone()).unwrap_or_default();
        let initial_workspace = existing
            .map(|agent| agent.workspace_root.clone())
            .unwrap_or(default_workspace);
        let initial_model = existing
            .and_then(|agent| agent.default_model_id.clone())
            .unwrap_or_else(|| {
                providers
                    .iter()
                    .find(|provider| Some(&provider.instance.id) == selected_provider_id.as_ref())
                    .map_or("gpt-4o-mini", |provider| match provider.instance.kind {
                        ProviderKind::OpenCode => "opencode/big-pickle",
                        ProviderKind::CodexAppServer => "o4-mini",
                        ProviderKind::OpenAiCompatible => "gpt-4o-mini",
                    })
                    .to_owned()
            });
        let initial_instructions = existing
            .map(|agent| agent.instructions.clone())
            .unwrap_or_else(|| {
                "You are a concise, security-conscious local engineering teammate.".to_owned()
            });

        let name_input = cx.new(|cx| {
            let mut state = InputState::new(window, cx).placeholder("e.g. Harbor Reviewer");
            if !initial_name.is_empty() {
                state.set_value(initial_name, window, cx);
            }
            state
        });
        let workspace_input = cx.new(|cx| {
            let mut state = InputState::new(window, cx).placeholder("/path/to/workspace");
            state.set_value(initial_workspace, window, cx);
            state
        });
        let model_input = cx.new(|cx| {
            let mut state = InputState::new(window, cx).placeholder("gpt-4o-mini");
            state.set_value(initial_model, window, cx);
            state
        });
        let instructions_input = cx.new(|cx| {
            let mut state = TextareaState::new(window, cx)
                .auto_grow(3, 6)
                .placeholder("System instructions for this agent…");
            state.set_value(initial_instructions, window, cx);
            state
        });

        Self {
            bridge,
            editing_agent_id: existing.map(|agent| agent.id.clone()),
            providers,
            selected_provider_id,
            name_input,
            workspace_input,
            model_input,
            instructions_input,
            error_message: None,
            on_saved,
        }
    }

    fn save(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let name = self.name_input.read(cx).value().trim().to_owned();
        let workspace_root = self.workspace_input.read(cx).value().trim().to_owned();
        let instructions = self.instructions_input.read(cx).value().trim().to_owned();
        let model_raw = self.model_input.read(cx).value().trim().to_owned();

        if name.is_empty() {
            self.error_message = Some("Enter an agent name.".to_owned());
            cx.notify();
            return;
        }
        if workspace_root.is_empty() {
            self.error_message = Some("Enter a workspace directory path.".to_owned());
            cx.notify();
            return;
        }

        let spec = AgentSpec {
            name,
            workspace_root,
            instructions,
            default_provider_id: self.selected_provider_id.clone(),
            default_model_id: (!model_raw.is_empty()).then_some(model_raw),
        };
        let result = match &self.editing_agent_id {
            Some(existing_id) => self.bridge.runtime().update_agent(existing_id, &spec),
            None => {
                let new_id = next_agent_id();
                self.bridge.runtime().create_agent(&new_id, &spec)
            }
        };

        match result {
            Ok(agent) => {
                (self.on_saved)(agent.id, window, cx);
                window.close_dialog(cx);
            }
            Err(error) => {
                self.error_message = Some(error.to_string());
                cx.notify();
            }
        }
    }
}

impl Render for AgentDialogView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let is_editing = self.editing_agent_id.is_some();

        v_flex()
            .id("agent-dialog-body")
            .test_support()
            .w_full()
            .gap_3()
            .child(
                Form::new()
                    .child(
                        Field::new()
                            .label("Name")
                            .child(Input::new(&self.name_input).id("agent-name-input").small()),
                    )
                    .child(
                        Field::new()
                            .label("Workspace root")
                            .description("Directory scope bound to this agent's tools and sandbox.")
                            .child(
                                Input::new(&self.workspace_input)
                                    .id("agent-workspace-input")
                                    .small(),
                            ),
                    )
                    .when(!self.providers.is_empty(), |form| {
                        form.child(
                            Field::new().label("Default provider").child(
                                h_flex()
                                    .gap_2()
                                    .flex_wrap()
                                    .children(self.providers.iter().map(|provider| {
                                        let id = provider.instance.id.clone();
                                        let selected =
                                            self.selected_provider_id.as_ref() == Some(&id);
                                        let btn_id = ElementId::from(SharedString::from(format!(
                                            "agent-provider:{}",
                                            id
                                        )));
                                        let provider_kind = provider.instance.kind;
                                        let mut button = Button::new(btn_id)
                                            .small()
                                            .label(provider.instance.display_name.clone())
                                            .on_click(cx.listener(move |this, _, window, cx| {
                                                this.selected_provider_id = Some(id.clone());
                                                let suggested = match provider_kind {
                                                    ProviderKind::OpenCode => "opencode/big-pickle",
                                                    ProviderKind::CodexAppServer => "o4-mini",
                                                    ProviderKind::OpenAiCompatible => "gpt-4o-mini",
                                                };
                                                let current = this
                                                    .model_input
                                                    .read(cx)
                                                    .value()
                                                    .trim()
                                                    .to_owned();
                                                let other_suggestions = [
                                                    "opencode/big-pickle",
                                                    "o4-mini",
                                                    "gpt-4o-mini",
                                                    "gpt-4.1",
                                                ];
                                                if current.is_empty()
                                                    || other_suggestions.contains(&current.as_str())
                                                {
                                                    this.model_input.update(cx, |state, cx| {
                                                        state.set_value(suggested, window, cx);
                                                    });
                                                }
                                                cx.notify();
                                            }));
                                        if selected {
                                            button = button.primary();
                                        }
                                        button
                                    })),
                            ),
                        )
                    })
                    .child(
                        Field::new().label("Default model ID").child(
                            Input::new(&self.model_input)
                                .id("agent-model-input")
                                .small(),
                        ),
                    )
                    .child(
                        Field::new().label("System instructions").child(
                            Textarea::new(&self.instructions_input)
                                .accessibility_id("agent-instructions-input")
                                .small(),
                        ),
                    )
                    .footer(
                        h_flex()
                            .gap_2()
                            .child(
                                Button::new("agent-cancel-btn")
                                    .small()
                                    .label("Cancel")
                                    .on_click(|_, window, cx| {
                                        window.close_dialog(cx);
                                    }),
                            )
                            .child(
                                Button::new("agent-save-btn")
                                    .primary()
                                    .small()
                                    .label(if is_editing {
                                        "Save changes"
                                    } else {
                                        "Create agent"
                                    })
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.save(window, cx);
                                    })),
                            ),
                    ),
            )
            .when_some(self.error_message.clone(), |this, message| {
                this.child(Alert::error("agent-dialog-error", message).small())
            })
            .when(self.providers.is_empty(), |this| {
                this.child(
                    div()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child("Tip: Configure a provider in Providers… before starting a turn."),
                )
            })
    }
}
