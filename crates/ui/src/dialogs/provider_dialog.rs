//! Provider and credential setup view rendered inside a modal `Dialog`.
//!
//! API keys are write-only in the UI: stored secrets are never loaded back
//! into editable inputs and are displayed strictly as masked `••••1234` tags.

use std::rc::Rc;

use app::chat_model::{EndpointPreset, ModelInfo, validate_base_url};
use app::secrets::{SecretStoreStatus, SecretValue};
use app::store::StoredProvider;
use core::protocol::{ProviderInstance, ProviderInstanceId, ProviderKind};
use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::alert::Alert;
use gpui_kit::component::button::{Button, ButtonVariant, ButtonVariants as _};
use gpui_kit::component::form::{Field, Form};
use gpui_kit::component::input::{Input, InputContentType, InputState};
use gpui_kit::component::scroll::ScrollableElement as _;
use gpui_kit::component::tag::Tag;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Sizable as _, WindowExt as _, h_flex, v_flex,
};
use gpui_kit::{
    App, AppContext as _, Context, ElementId, Entity, FontWeight, InteractiveElement as _,
    IntoElement, ParentElement as _, Render, Role, SharedString, StatefulInteractiveElement as _,
    Styled as _, Window, div, prelude::FluentBuilder as _, rems,
};

use crate::bridge::{UiBridge, slugify_provider_id};

/// Callback invoked after provider or credential changes persist.
pub type ProviderChangedCallback = Rc<dyn Fn(&mut Window, &mut App)>;

/// Retained dialog view managing OpenAI-compatible and OpenCode providers,
/// local endpoints, masked credentials, and encrypted local vault access.
pub struct ProviderDialogView {
    bridge: UiBridge,
    providers: Vec<StoredProvider>,
    editing_id: Option<ProviderInstanceId>,
    kind: ProviderKind,
    name_input: Entity<InputState>,
    endpoint_input: Entity<InputState>,
    api_key_input: Entity<InputState>,
    vault_passphrase_input: Entity<InputState>,
    discovered_models: Vec<ModelInfo>,
    status_message: Option<String>,
    error_message: Option<String>,
    busy: bool,
    on_changed: ProviderChangedCallback,
}

impl ProviderDialogView {
    /// Creates a new provider setup dialog view with retained input states.
    pub fn new(
        bridge: UiBridge,
        on_changed: ProviderChangedCallback,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let providers = bridge.runtime().list_providers().unwrap_or_default();
        let name_input = cx.new(|cx| InputState::new(window, cx).placeholder("OpenAI"));
        let endpoint_input =
            cx.new(|cx| InputState::new(window, cx).placeholder("https://api.openai.com/v1"));
        let api_key_input = cx.new(|cx| {
            InputState::new(window, cx)
                .masked(true)
                .placeholder("Paste API key (optional for localhost)")
        });
        let vault_passphrase_input = cx.new(|cx| {
            InputState::new(window, cx)
                .masked(true)
                .placeholder("At least 8 characters")
        });

        Self {
            bridge,
            providers,
            editing_id: None,
            kind: ProviderKind::OpenAiCompatible,
            name_input,
            endpoint_input,
            api_key_input,
            vault_passphrase_input,
            discovered_models: Vec::new(),
            status_message: None,
            error_message: None,
            busy: false,
            on_changed,
        }
    }

    fn reload_providers(&mut self) {
        self.providers = self.bridge.runtime().list_providers().unwrap_or_default();
    }

    fn apply_preset(
        &mut self,
        preset: EndpointPreset,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.editing_id = None;
        self.kind = ProviderKind::OpenAiCompatible;
        self.error_message = None;
        self.status_message = None;
        self.discovered_models.clear();
        self.name_input.update(cx, |state, cx| {
            state.set_value(preset.display_name(), window, cx);
        });
        self.endpoint_input.update(cx, |state, cx| {
            state.set_value(preset.base_url(), window, cx);
        });
        self.api_key_input.update(cx, |state, cx| {
            state.set_value("", window, cx);
            state.set_placeholder("Paste API key (optional for localhost)", window, cx);
        });
        cx.notify();
    }

    fn apply_opencode_preset(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.editing_id = None;
        self.kind = ProviderKind::OpenCode;
        self.error_message = None;
        self.status_message = None;
        self.discovered_models.clear();
        self.name_input.update(cx, |state, cx| {
            state.set_value("OpenCode", window, cx);
        });
        self.endpoint_input.update(cx, |state, cx| {
            state.set_value("", window, cx);
        });
        self.api_key_input.update(cx, |state, cx| {
            state.set_value("", window, cx);
            state.set_placeholder(
                "Optional server password for an external OpenCode server",
                window,
                cx,
            );
        });
        cx.notify();
    }

    fn begin_edit(
        &mut self,
        provider: &StoredProvider,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.editing_id = Some(provider.instance.id.clone());
        self.kind = provider.instance.kind;
        self.error_message = None;
        self.status_message = None;
        self.discovered_models.clear();
        let display_name = provider.instance.display_name.clone();
        let endpoint = provider.instance.endpoint.clone().unwrap_or_default();
        self.name_input.update(cx, |state, cx| {
            state.set_value(display_name, window, cx);
        });
        self.endpoint_input.update(cx, |state, cx| {
            state.set_value(endpoint, window, cx);
        });
        let placeholder = match (provider.instance.kind, provider.has_credential) {
            (ProviderKind::OpenCode, true) => "Paste new server password to replace stored secret",
            (ProviderKind::OpenCode, false) => {
                "Optional server password for an external OpenCode server"
            }
            (_, true) => "Paste new API key to replace stored key",
            (_, false) => "Paste API key (optional for localhost)",
        };
        self.api_key_input.update(cx, |state, cx| {
            state.set_value("", window, cx);
            state.set_placeholder(placeholder, window, cx);
        });
        cx.notify();
    }

    fn save_provider(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        let name = self.name_input.read(cx).value().trim().to_owned();
        let raw_endpoint = self.endpoint_input.read(cx).value().trim().to_owned();
        let raw_key = self.api_key_input.read(cx).value().trim().to_owned();

        if name.is_empty() {
            self.error_message = Some("Enter a display name for this provider.".to_owned());
            cx.notify();
            return;
        }
        let endpoint = if self.kind == ProviderKind::OpenCode && raw_endpoint.is_empty() {
            None
        } else {
            match validate_base_url(&raw_endpoint) {
                Ok(normalized) => Some(normalized),
                Err(error) => {
                    self.error_message = Some(error.to_string());
                    cx.notify();
                    return;
                }
            }
        };

        let provider_id = self
            .editing_id
            .clone()
            .unwrap_or_else(|| slugify_provider_id(&name));
        let instance = ProviderInstance {
            id: provider_id.clone(),
            kind: self.kind,
            display_name: name.clone(),
            endpoint,
        };
        let key_value = (!raw_key.is_empty()).then(|| SecretValue::new(raw_key));
        self.busy = true;
        self.error_message = None;
        self.status_message = Some("Saving provider…".to_owned());
        cx.notify();

        let bridge = self.bridge.clone();
        let runtime = bridge.runtime().clone();
        let on_changed = Rc::clone(&self.on_changed);
        let task = bridge.spawn_blocking(move || {
            let stored = runtime.upsert_provider(&instance)?;
            let masked = if let Some(secret) = key_value {
                Some(runtime.set_provider_secret(&provider_id, secret)?)
            } else {
                None
            };
            Ok::<_, app::runtime::RuntimeError>((stored, masked))
        });

        cx.spawn_in(window, async move |this, cx| {
            let outcome = task.await;
            let _ = this.update_in(cx, |this, window, cx| {
                this.busy = false;
                match outcome {
                    Ok(Ok((stored, masked))) => {
                        this.api_key_input.update(cx, |state, cx| {
                            state.set_value("", window, cx);
                        });
                        this.editing_id = Some(stored.instance.id.clone());
                        this.reload_providers();
                        this.status_message = Some(match masked {
                            Some(mask) if stored.instance.kind == ProviderKind::OpenCode => {
                                format!(
                                    "Saved {}. Server password stored securely as {mask}.",
                                    stored.instance.display_name
                                )
                            }
                            Some(mask) => format!(
                                "Saved {}. Key stored securely as {mask}.",
                                stored.instance.display_name
                            ),
                            None => format!("Saved {}.", stored.instance.display_name),
                        });
                        this.error_message = None;
                        on_changed(window, cx);
                    }
                    Ok(Err(error)) => {
                        this.status_message = None;
                        this.error_message = Some(error.to_string());
                    }
                    Err(error) => {
                        this.status_message = None;
                        this.error_message = Some(error.to_string());
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn test_provider(
        &mut self,
        provider_id: ProviderInstanceId,
        display_name: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.busy {
            return;
        }
        self.busy = true;
        self.error_message = None;
        self.status_message = Some(format!("Checking {display_name}…"));
        self.discovered_models.clear();
        cx.notify();

        let bridge = self.bridge.clone();
        let runtime = bridge.runtime().clone();
        let task = bridge.spawn(async move { runtime.list_models(&provider_id).await });
        cx.spawn_in(window, async move |this, cx| {
            let outcome = task.await;
            let _ = this.update_in(cx, |this, _, cx| {
                this.busy = false;
                match outcome {
                    Ok(Ok(models)) => {
                        let count = models.len();
                        this.discovered_models = models;
                        this.status_message = Some(format!(
                            "Connected to {display_name} · {count} model{} available.",
                            if count == 1 { "" } else { "s" }
                        ));
                        this.error_message = None;
                    }
                    Ok(Err(error)) => {
                        this.status_message = None;
                        this.error_message = Some(error.to_string());
                    }
                    Err(error) => {
                        this.status_message = None;
                        this.error_message = Some(error.to_string());
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn confirm_clear_key(
        &self,
        provider: &StoredProvider,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let provider_id = provider.instance.id.clone();
        let display_name = provider.instance.display_name.clone();
        let entity = cx.entity().downgrade();
        let bridge = self.bridge.clone();
        let on_changed = Rc::clone(&self.on_changed);
        window.open_alert_dialog(cx, move |alert, _, _| {
            let provider_id = provider_id.clone();
            let display_name_for_ok = display_name.clone();
            let entity = entity.clone();
            let bridge = bridge.clone();
            let on_changed = Rc::clone(&on_changed);
            alert
                .confirm()
                .title(format!("Clear API key for \"{display_name}\"?"))
                .description(
                    "The stored credential will be removed from your keyring or encrypted vault.",
                )
                .ok_text("Clear key")
                .ok_variant(ButtonVariant::Danger)
                .cancel_text("Cancel")
                .on_ok(move |_, window, cx| {
                    let runtime = bridge.runtime().clone();
                    let id = provider_id.clone();
                    let name = display_name_for_ok.clone();
                    let entity = entity.clone();
                    let on_changed = Rc::clone(&on_changed);
                    let task = bridge.spawn_blocking(move || runtime.delete_provider_secret(&id));
                    window
                        .spawn(cx, async move |cx| {
                            let outcome = task.await;
                            let _ = cx.update(|window, cx| {
                                let _ = entity.update(cx, |this, cx| {
                                    match outcome {
                                        Ok(Ok(_)) => {
                                            this.reload_providers();
                                            this.status_message =
                                                Some(format!("Cleared API key for {name}."));
                                            this.error_message = None;
                                            on_changed(window, cx);
                                        }
                                        Ok(Err(error)) => {
                                            this.error_message = Some(error.to_string());
                                        }
                                        Err(error) => {
                                            this.error_message = Some(error.to_string());
                                        }
                                    }
                                    cx.notify();
                                });
                            });
                        })
                        .detach();
                    true
                })
        });
    }

    fn confirm_delete_provider(
        &self,
        provider: &StoredProvider,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let provider_id = provider.instance.id.clone();
        let display_name = provider.instance.display_name.clone();
        let entity = cx.entity().downgrade();
        let bridge = self.bridge.clone();
        let on_changed = Rc::clone(&self.on_changed);
        window.open_alert_dialog(cx, move |alert, _, _| {
            let provider_id = provider_id.clone();
            let display_name_for_ok = display_name.clone();
            let entity = entity.clone();
            let bridge = bridge.clone();
            let on_changed = Rc::clone(&on_changed);
            alert
                .confirm()
                .title(format!("Delete \"{display_name}\"?"))
                .description("Removes this provider configuration and any API key stored for it.")
                .ok_text("Delete")
                .ok_variant(ButtonVariant::Danger)
                .cancel_text("Cancel")
                .on_ok(move |_, window, cx| {
                    let runtime = bridge.runtime().clone();
                    let id = provider_id.clone();
                    let id_for_task = id.clone();
                    let name = display_name_for_ok.clone();
                    let entity = entity.clone();
                    let on_changed = Rc::clone(&on_changed);
                    let task = bridge.spawn_blocking(move || runtime.delete_provider(&id_for_task));
                    window
                        .spawn(cx, async move |cx| {
                            let outcome = task.await;
                            let _ = cx.update(|window, cx| {
                                let _ = entity.update(cx, |this, cx| {
                                    match outcome {
                                        Ok(Ok(_)) => {
                                            if this.editing_id.as_ref() == Some(&id) {
                                                this.editing_id = None;
                                            }
                                            this.reload_providers();
                                            this.status_message = Some(format!("Deleted {name}."));
                                            this.error_message = None;
                                            on_changed(window, cx);
                                        }
                                        Ok(Err(error)) => {
                                            this.error_message = Some(error.to_string());
                                        }
                                        Err(error) => {
                                            this.error_message = Some(error.to_string());
                                        }
                                    }
                                    cx.notify();
                                });
                            });
                        })
                        .detach();
                    true
                })
        });
    }

    fn submit_vault_passphrase(
        &mut self,
        create: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.busy {
            return;
        }
        let raw = self.vault_passphrase_input.read(cx).value().to_string();
        if raw.is_empty() {
            self.error_message = Some("Enter a vault passphrase.".to_owned());
            cx.notify();
            return;
        }
        self.busy = true;
        self.error_message = None;
        self.status_message = Some(
            if create {
                "Creating encrypted vault…"
            } else {
                "Unlocking encrypted vault…"
            }
            .to_owned(),
        );
        cx.notify();

        let bridge = self.bridge.clone();
        let passphrase = SecretValue::new(raw);
        let on_changed = Rc::clone(&self.on_changed);
        cx.spawn_in(window, async move |this, cx| {
            let outcome = if create {
                bridge.create_vault(passphrase).await
            } else {
                bridge.unlock_vault(passphrase).await
            };
            let _ = this.update_in(cx, |this, window, cx| {
                this.busy = false;
                this.vault_passphrase_input.update(cx, |state, cx| {
                    state.set_value("", window, cx);
                });
                match outcome {
                    Ok(()) => {
                        this.status_message = Some(if create {
                            "Encrypted vault created and unlocked.".to_owned()
                        } else {
                            "Encrypted vault unlocked.".to_owned()
                        });
                        this.error_message = None;
                        on_changed(window, cx);
                    }
                    Err(error) => {
                        this.status_message = None;
                        this.error_message = Some(error.to_string());
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }
}

impl Render for ProviderDialogView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let vault_status = self.bridge.runtime().secret_store_status();
        let needs_vault_action = matches!(
            vault_status,
            SecretStoreStatus::VaultLocked | SecretStoreStatus::VaultNotCreated
        ) && self.bridge.has_vault_controls();

        v_flex()
            .id("provider-dialog-body")
            .test_support()
            .w_full()
            .max_h(rems(38.))
            .overflow_y_scrollbar()
            .gap_4()
            .pr_2()
            .child(
                h_flex()
                    .w_full()
                    .min_w_0()
                    .items_center()
                    .justify_between()
                    .gap_3()
                    .p_3()
                    .rounded(theme.radius)
                    .bg(theme.muted)
                    .border_1()
                    .border_color(theme.border)
                    .child(
                        v_flex()
                            .flex_1()
                            .min_w_0()
                            .gap_1()
                            .child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(theme.foreground)
                                    .child("Credential storage"),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(theme.muted_foreground)
                                    .child(secret_status_description(vault_status)),
                            ),
                    )
                    .child(
                        div().flex_shrink_0().child(
                            Tag::secondary()
                                .outline()
                                .small()
                                .child(secret_status_label(vault_status)),
                        ),
                    ),
            )
            .when(needs_vault_action, |this| {
                let create = vault_status == SecretStoreStatus::VaultNotCreated;
                this.child(
                    v_flex()
                        .gap_2()
                        .p_3()
                        .rounded(theme.radius)
                        .bg(theme.group_box)
                        .border_1()
                        .border_color(theme.warning)
                        .child(
                            div()
                                .text_xs()
                                .font_weight(FontWeight::MEDIUM)
                                .text_color(theme.foreground)
                                .child(if create {
                                    "Create encrypted local vault (Argon2id + XChaCha20-Poly1305)"
                                } else {
                                    "Unlock encrypted local vault"
                                }),
                        )
                        .child(
                            h_flex()
                                .gap_2()
                                .items_center()
                                .child(
                                    div().flex_1().child(
                                        Input::new(&self.vault_passphrase_input)
                                            .id("vault-passphrase-input")
                                            .content_type(InputContentType::Password)
                                            .mask_toggle()
                                            .small(),
                                    ),
                                )
                                .child(
                                    Button::new("vault-submit")
                                        .primary()
                                        .small()
                                        .disabled(self.busy)
                                        .label(if create {
                                            "Create vault"
                                        } else {
                                            "Unlock vault"
                                        })
                                        .on_click(cx.listener(move |this, _, window, cx| {
                                            this.submit_vault_passphrase(create, window, cx);
                                        })),
                                ),
                        ),
                )
            })
            .child(
                v_flex()
                    .gap_2()
                    .child(
                        div()
                            .text_xs()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(theme.muted_foreground)
                            .child("Quick presets"),
                    )
                    .child(
                        h_flex()
                            .gap_2()
                            .flex_wrap()
                            .child(
                                Button::new("preset-openai")
                                    .small()
                                    .label("OpenAI")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.apply_preset(EndpointPreset::OpenAi, window, cx);
                                    })),
                            )
                            .child(
                                Button::new("preset-opencode")
                                    .small()
                                    .label("OpenCode")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.apply_opencode_preset(window, cx);
                                    })),
                            )
                            .child(
                                Button::new("preset-openrouter")
                                    .small()
                                    .label("OpenRouter")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.apply_preset(EndpointPreset::OpenRouter, window, cx);
                                    })),
                            )
                            .child(
                                Button::new("preset-ollama")
                                    .small()
                                    .label("Ollama (local)")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.apply_preset(EndpointPreset::OllamaLocal, window, cx);
                                    })),
                            )
                            .child(
                                Button::new("preset-lmstudio")
                                    .small()
                                    .label("LM Studio (local)")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.apply_preset(
                                            EndpointPreset::LmStudioLocal,
                                            window,
                                            cx,
                                        );
                                    })),
                            ),
                    ),
            )
            .child(
                Form::new()
                    .child(
                        Field::new().label("Provider name").child(
                            Input::new(&self.name_input)
                                .id("provider-name-input")
                                .small(),
                        ),
                    )
                    .child(
                        Field::new()
                            .label(if self.kind == ProviderKind::OpenCode {
                                "Server URL (optional)"
                            } else {
                                "Base URL"
                            })
                            .description(if self.kind == ProviderKind::OpenCode {
                                "Leave blank to auto-start local `opencode serve`; remote servers use HTTPS."
                            } else {
                                "HTTPS required for remote endpoints; HTTP allowed for localhost."
                            })
                            .child(
                                Input::new(&self.endpoint_input)
                                    .id("provider-endpoint-input")
                                    .small(),
                            ),
                    )
                    .child(
                        Field::new()
                            .label(if self.kind == ProviderKind::OpenCode {
                                "Server password (optional)"
                            } else {
                                "API key"
                            })
                            .description(if self.kind == ProviderKind::OpenCode {
                                "Only needed for an external OpenCode server. Stored in your OS keyring or encrypted vault."
                            } else {
                                "Stored only in your OS keyring or encrypted vault. Keys are never shown again."
                            })
                            .child(
                                Input::new(&self.api_key_input)
                                    .id("provider-apikey-input")
                                    .content_type(InputContentType::Password)
                                    .mask_toggle()
                                    .small(),
                            ),
                    )
                    .footer(
                        Button::new("save-provider-btn")
                            .primary()
                            .small()
                            .disabled(self.busy)
                            .label(if self.editing_id.is_some() {
                                "Update provider"
                            } else {
                                "Save provider"
                            })
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.save_provider(window, cx);
                            })),
                    ),
            )
            .when_some(self.error_message.clone(), |this, message| {
                this.child(Alert::error("provider-dialog-error", message).small())
            })
            .when_some(self.status_message.clone(), |this, message| {
                this.child(
                    div()
                        .id("provider-dialog-status")
                        .role(Role::Status)
                        .test_support()
                        .aria_label(message.clone())
                        .text_xs()
                        .text_color(theme.success)
                        .child(message),
                )
            })
            .when(!self.discovered_models.is_empty(), |this| {
                let preview: String = self
                    .discovered_models
                    .iter()
                    .take(6)
                    .map(|model| model.id.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                this.child(
                    div()
                        .p_2()
                        .rounded(theme.radius)
                        .bg(theme.muted)
                        .border_1()
                        .border_color(theme.border)
                        .font_family(theme.mono_font_family.clone())
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(format!("Models: {preview}")),
                )
            })
            .child(
                v_flex()
                    .gap_2()
                    .child(
                        div()
                            .text_xs()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(theme.muted_foreground)
                            .child("Configured providers"),
                    )
                    .when(self.providers.is_empty(), |this| {
                        this.child(
                            div()
                                .text_xs()
                                .text_color(theme.muted_foreground)
                                .child("No providers configured yet. Pick a preset above to begin."),
                        )
                    })
                    .children(self.providers.iter().map(|provider| {
                        let stored = provider.clone();
                        let edit_provider = stored.clone();
                        let clear_provider = stored.clone();
                        let delete_provider = stored.clone();
                        let test_id = stored.instance.id.clone();
                        let test_name = stored.instance.display_name.clone();
                        let is_local = stored
                            .instance
                            .endpoint
                            .as_deref()
                            .is_some_and(is_local_url);
                        let key_tag = if stored.instance.kind == ProviderKind::CodexAppServer {
                            Tag::secondary().outline().small().child("Official CLI")
                        } else if stored.instance.kind == ProviderKind::OpenCode {
                            if stored.has_credential {
                                let mask = stored
                                    .masked_last4
                                    .as_deref()
                                    .map_or_else(|| "••••".to_owned(), |tail| format!("••••{tail}"));
                                Tag::success().outline().small().child(mask)
                            } else if stored.instance.endpoint.is_some() {
                                Tag::secondary().outline().small().child("OpenCode server")
                            } else {
                                Tag::secondary().outline().small().child("OpenCode · local")
                            }
                        } else if stored.has_credential {
                            let mask = stored
                                .masked_last4
                                .as_deref()
                                .map_or_else(|| "••••".to_owned(), |tail| format!("••••{tail}"));
                            Tag::success().outline().small().child(mask)
                        } else if is_local {
                            Tag::secondary().outline().small().child("Local · No key")
                        } else {
                            Tag::warning().outline().small().child("Key missing")
                        };
                        let row_id = ElementId::from(SharedString::from(format!(
                            "provider-row:{}",
                            stored.instance.id
                        )));
                        let edit_id = ElementId::from(SharedString::from(format!(
                            "provider-edit:{}",
                            stored.instance.id
                        )));
                        let test_btn_id = ElementId::from(SharedString::from(format!(
                            "provider-test:{}",
                            stored.instance.id
                        )));
                        let clear_id = ElementId::from(SharedString::from(format!(
                            "provider-clear-key:{}",
                            stored.instance.id
                        )));
                        let del_id = ElementId::from(SharedString::from(format!(
                            "provider-delete:{}",
                            stored.instance.id
                        )));

                        h_flex()
                            .id(row_id)
                            .test_support()
                            .w_full()
                            .min_w_0()
                            .items_center()
                            .gap_2()
                            .p_2()
                            .rounded(theme.radius)
                            .bg(theme.group_box)
                            .border_1()
                            .border_color(theme.border)
                            .child(
                                v_flex()
                                    .flex_1()
                                    .min_w_0()
                                    .gap_0p5()
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_2()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .text_color(theme.foreground)
                                                    .child(stored.instance.display_name.clone()),
                                            )
                                            .child(key_tag),
                                    )
                                    .child(
                                        div()
                                            .font_family(theme.mono_font_family.clone())
                                            .text_xs()
                                            .text_color(theme.muted_foreground)
                                            .truncate()
                                            .child(
                                                stored.instance.endpoint.clone().unwrap_or_else(|| {
                                                    match stored.instance.kind {
                                                        ProviderKind::CodexAppServer => {
                                                            "CLI harness".to_owned()
                                                        }
                                                        ProviderKind::OpenCode => {
                                                            "Local `opencode serve` (auto-start)"
                                                                .to_owned()
                                                        }
                                                        ProviderKind::OpenAiCompatible => {
                                                            "No endpoint".to_owned()
                                                        }
                                                    }
                                                }),
                                            ),
                                    ),
                            )
                            .when(
                                matches!(
                                    stored.instance.kind,
                                    ProviderKind::OpenAiCompatible | ProviderKind::OpenCode
                                ),
                                |this| {
                                    this.child(
                                        Button::new(edit_id)
                                            .ghost()
                                            .xsmall()
                                            .label("Edit")
                                            .on_click(cx.listener(move |this, _, window, cx| {
                                                this.begin_edit(&edit_provider, window, cx);
                                            })),
                                    )
                                    .child(
                                        Button::new(test_btn_id)
                                            .ghost()
                                            .xsmall()
                                            .disabled(self.busy)
                                            .label("Test")
                                            .on_click(cx.listener(move |this, _, window, cx| {
                                                this.test_provider(
                                                    test_id.clone(),
                                                    test_name.clone(),
                                                    window,
                                                    cx,
                                                );
                                            })),
                                    )
                                },
                            )
                            .when(stored.has_credential, |this| {
                                this.child(
                                    Button::new(clear_id)
                                        .ghost()
                                        .xsmall()
                                        .label("Clear key…")
                                        .on_click(cx.listener(move |this, _, window, cx| {
                                            this.confirm_clear_key(&clear_provider, window, cx);
                                        })),
                                )
                            })
                            .child(
                                Button::new(del_id)
                                    .ghost()
                                    .xsmall()
                                    .accessibility_label(format!(
                                        "Delete {}",
                                        stored.instance.display_name
                                    ))
                                    .label("Delete…")
                                    .on_click(cx.listener(move |this, _, window, cx| {
                                        this.confirm_delete_provider(&delete_provider, window, cx);
                                    })),
                            )
                    })),
            )
    }
}

fn is_local_url(endpoint: &str) -> bool {
    endpoint.starts_with("http://127.0.0.1")
        || endpoint.starts_with("http://localhost")
        || endpoint.starts_with("http://[::1]")
}

/// Short status label for the credential store shown in the status bar and
/// provider setup dialog.
#[must_use]
pub const fn secret_status_label(status: SecretStoreStatus) -> &'static str {
    match status {
        SecretStoreStatus::KeyringReady => "Keyring ready",
        SecretStoreStatus::VaultUnlocked => "Vault unlocked",
        SecretStoreStatus::VaultLocked => "Vault locked",
        SecretStoreStatus::VaultNotCreated => "Vault not created",
        SecretStoreStatus::MemoryReady => "In-memory store",
        SecretStoreStatus::Unavailable => "Store unavailable",
    }
}

fn secret_status_description(status: SecretStoreStatus) -> &'static str {
    match status {
        SecretStoreStatus::KeyringReady => {
            "API keys are saved in your native OS keyring. Zero plaintext keys touch SQLite."
        }
        SecretStoreStatus::VaultUnlocked => {
            "Using your unlocked Argon2id + XChaCha20-Poly1305 encrypted local vault."
        }
        SecretStoreStatus::VaultLocked => {
            "OS keyring unavailable; unlock your encrypted local vault to read or save API keys."
        }
        SecretStoreStatus::VaultNotCreated => {
            "OS keyring unavailable; create a passphrase-protected local vault to save API keys."
        }
        SecretStoreStatus::MemoryReady => {
            "Playground / ephemeral in-memory secret store. Credentials are cleared on exit."
        }
        SecretStoreStatus::Unavailable => {
            "No credential backend is reachable. Check keyring permissions or vault file mode."
        }
    }
}
