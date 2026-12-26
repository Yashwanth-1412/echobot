//! Interactive single-use approval card and compact post-decision receipt.
//!
//! Follows the Harbor workbench aesthetic, borrowing Foundry's untruncated
//! monospace exact-command block and Atelier's plain-language decision copy.

use std::rc::Rc;

use core::protocol::{ApprovalDecisionKind, ApprovalPromptState, SandboxOwner, ToolCallId, TurnId};
use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::tag::Tag;
use gpui_kit::component::{ActiveTheme as _, Icon, IconName, Sizable as _, h_flex, v_flex};
use gpui_kit::{
    App, ElementId, FontWeight, InteractiveElement as _, IntoElement, ParentElement as _,
    RenderOnce, Role, SharedString, StatefulInteractiveElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _,
};

use crate::components::trust_badge::{TrustBadge, sandbox_owner_description};
use crate::view_model::approval_state_label;

/// Callback invoked when the user chooses an approval decision.
pub type ApprovalActionCallback =
    Rc<dyn Fn(TurnId, ToolCallId, ApprovalDecisionKind, &mut Window, &mut App)>;

/// Single-use approval checkpoint card, or a compact receipt row once decided.
#[derive(IntoElement)]
pub struct ApprovalCard {
    row_id: String,
    turn_id: TurnId,
    tool_call_id: ToolCallId,
    tool_name: String,
    target_summary: String,
    title: String,
    exact_args: String,
    sandbox_owner: SandboxOwner,
    state: ApprovalPromptState,
    allow_file_scope: bool,
    file_scope_target: Option<String>,
    on_decide: ApprovalActionCallback,
}

impl ApprovalCard {
    /// Creates an approval checkpoint card bound to one tool call.
    #[must_use]
    pub fn new(
        row_id: String,
        turn_id: TurnId,
        tool_call_id: ToolCallId,
        tool_name: String,
        sandbox_owner: SandboxOwner,
        on_decide: ApprovalActionCallback,
    ) -> Self {
        Self {
            row_id,
            turn_id,
            tool_call_id,
            tool_name,
            target_summary: String::new(),
            title: String::new(),
            exact_args: String::new(),
            sandbox_owner,
            state: ApprovalPromptState::Pending,
            allow_file_scope: false,
            file_scope_target: None,
            on_decide,
        }
    }

    /// Sets the concise target summary displayed in post-decision receipts.
    #[must_use]
    pub fn target_summary(mut self, target_summary: String) -> Self {
        self.target_summary = target_summary;
        self
    }

    /// Sets the plain-language approval decision heading.
    #[must_use]
    pub fn title(mut self, title: String) -> Self {
        self.title = title;
        self
    }

    /// Sets the exact untruncated command or arguments payload.
    #[must_use]
    pub fn exact_args(mut self, exact_args: String) -> Self {
        self.exact_args = exact_args;
        self
    }

    /// Sets the current approval resolution state.
    #[must_use]
    pub const fn state(mut self, state: ApprovalPromptState) -> Self {
        self.state = state;
        self
    }

    /// Configures narrow file-scope `AlwaysAllow` eligibility (never `exec`).
    #[must_use]
    pub fn file_scope(mut self, eligible: bool, target: Option<String>) -> Self {
        self.allow_file_scope = eligible;
        self.file_scope_target = target;
        self
    }
}

impl RenderOnce for ApprovalCard {
    fn render(self, _: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = cx.theme();
        let card_id = ElementId::from(SharedString::from(format!(
            "approval-card-{}",
            self.tool_call_id
        )));
        let badge_id = ElementId::from(SharedString::from(format!(
            "approval-badge-{}",
            self.tool_call_id
        )));

        if self.state != ApprovalPromptState::Pending {
            let (status_icon, status_color) = match self.state {
                ApprovalPromptState::AcceptedOnce
                | ApprovalPromptState::AcceptedAlwaysFileScope => {
                    (IconName::CircleCheck, theme.success)
                }
                ApprovalPromptState::Declined => (IconName::CircleX, theme.danger),
                ApprovalPromptState::Cancelled | ApprovalPromptState::Pending => {
                    (IconName::Ban, theme.muted_foreground)
                }
            };
            let receipt_target = if self.target_summary.is_empty() {
                self.exact_args.lines().next().unwrap_or("")
            } else {
                self.target_summary.as_str()
            };
            let receipt = format!(
                "{} · {} · {}",
                approval_state_label(self.state),
                self.tool_name,
                receipt_target
            );
            return div()
                .id(card_id)
                .role(Role::Status)
                .test_support()
                .aria_label(receipt.clone())
                .w_full()
                .min_w_0()
                .px_3()
                .py_2()
                .rounded(theme.radius)
                .bg(theme.muted)
                .border_1()
                .border_color(theme.border)
                .child(
                    h_flex()
                        .w_full()
                        .min_w_0()
                        .items_center()
                        .gap_2()
                        .child(Icon::new(status_icon).small().text_color(status_color))
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .overflow_hidden()
                                .whitespace_nowrap()
                                .truncate()
                                .font_family(theme.mono_font_family.clone())
                                .text_xs()
                                .text_color(theme.muted_foreground)
                                .child(receipt),
                        )
                        .child(TrustBadge::new(badge_id, self.sandbox_owner)),
                )
                .into_any_element();
        }

        let scope_copy = sandbox_owner_description(self.sandbox_owner);
        let deny_id = ElementId::from(SharedString::from(format!(
            "approval-deny-{}",
            self.tool_call_id
        )));
        let approve_id = ElementId::from(SharedString::from(format!(
            "approval-once-{}",
            self.tool_call_id
        )));
        let always_id = ElementId::from(SharedString::from(format!(
            "approval-always-{}",
            self.tool_call_id
        )));

        let turn_for_deny = self.turn_id.clone();
        let call_for_deny = self.tool_call_id.clone();
        let cb_deny = Rc::clone(&self.on_decide);

        let turn_for_once = self.turn_id.clone();
        let call_for_once = self.tool_call_id.clone();
        let cb_once = Rc::clone(&self.on_decide);

        let turn_for_always = self.turn_id.clone();
        let call_for_always = self.tool_call_id.clone();
        let cb_always = Rc::clone(&self.on_decide);

        let always_label = match &self.file_scope_target {
            Some(path) => format!("Always allow {} for {path}", self.tool_name),
            None => format!("Always allow {} in workspace", self.tool_name),
        };

        v_flex()
            .id(card_id)
            .role(Role::Region)
            .test_support()
            .aria_label(format!("Approval required: {}", self.title))
            .w_full()
            .min_w_0()
            .gap_3()
            .p_4()
            .rounded(theme.radius_lg)
            .bg(theme.group_box)
            .border_1()
            .border_color(theme.warning)
            .child(
                h_flex()
                    .w_full()
                    .min_w_0()
                    .items_center()
                    .gap_2()
                    .flex_wrap()
                    .child(
                        Icon::new(IconName::TriangleAlert)
                            .small()
                            .text_color(theme.warning),
                    )
                    .child(
                        div()
                            .text_xs()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(theme.warning)
                            .child("Approval required"),
                    )
                    .child(Tag::secondary().outline().small().child("Single use"))
                    .child(div().flex_1())
                    .child(TrustBadge::new(badge_id, self.sandbox_owner)),
            )
            .child(
                div()
                    .text_sm()
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(theme.foreground)
                    .child(self.title),
            )
            .child(
                div()
                    .id(ElementId::from(SharedString::from(format!(
                        "approval-args:{}",
                        self.row_id
                    ))))
                    .w_full()
                    .min_w_0()
                    .p_3()
                    .rounded(theme.radius)
                    .bg(theme.muted)
                    .border_1()
                    .border_color(theme.border)
                    .font_family(theme.mono_font_family.clone())
                    .text_xs()
                    .text_color(theme.foreground)
                    .child(self.exact_args),
            )
            .child(
                div()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(scope_copy),
            )
            .child(
                h_flex()
                    .w_full()
                    .items_center()
                    .gap_2()
                    .flex_wrap()
                    .child(Button::new(deny_id).small().label("Deny").on_click(
                        move |_, window, cx| {
                            cb_deny(
                                turn_for_deny.clone(),
                                call_for_deny.clone(),
                                ApprovalDecisionKind::Decline,
                                window,
                                cx,
                            );
                        },
                    ))
                    .child(
                        Button::new(approve_id)
                            .primary()
                            .small()
                            .label("Approve once")
                            .on_click(move |_, window, cx| {
                                cb_once(
                                    turn_for_once.clone(),
                                    call_for_once.clone(),
                                    ApprovalDecisionKind::AcceptOnce,
                                    window,
                                    cx,
                                );
                            }),
                    )
                    .when(self.allow_file_scope, |this| {
                        this.child(Button::new(always_id).small().label(always_label).on_click(
                            move |_, window, cx| {
                                cb_always(
                                    turn_for_always.clone(),
                                    call_for_always.clone(),
                                    ApprovalDecisionKind::AcceptAlwaysFileScope,
                                    window,
                                    cx,
                                );
                            },
                        ))
                    }),
            )
            .into_any_element()
    }
}
