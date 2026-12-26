//! Row dispatcher rendering canonical [`TranscriptRow`] items inside the
//! virtualized `MessageScroller`.

use std::rc::Rc;

use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::alert::Alert;
use gpui_kit::component::bubble::{Bubble, BubbleVariant};
use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::collapsible::Collapsible;
use gpui_kit::component::message::{Message, MessageAlignment, MessageContent, MessageFooter};
use gpui_kit::component::shimmer::ShimmerText;
use gpui_kit::component::text::TextView;
use gpui_kit::component::{ActiveTheme as _, Icon, IconName, Sizable as _, h_flex, v_flex};
use gpui_kit::{
    AnyElement, App, ElementId, FontWeight, InteractiveElement as _, IntoElement,
    ParentElement as _, Role, SharedString, StatefulInteractiveElement as _, Styled as _, Window,
    div, prelude::FluentBuilder as _, rems,
};

use crate::components::{ApprovalActionCallback, ApprovalCard, ToolCard, TrustBadge};
use crate::view_model::{NoticeTone, TranscriptRow, TranscriptRowKind};

/// Callback invoked when a collapsible transcript row is toggled.
pub type RowToggleCallback = Rc<dyn Fn(String, &mut Window, &mut App)>;

/// Callbacks wired from `WorkspaceView` into virtualized transcript rows.
#[derive(Clone)]
pub struct TranscriptRowCallbacks {
    on_toggle_expand: RowToggleCallback,
    on_approval_decision: ApprovalActionCallback,
}

impl TranscriptRowCallbacks {
    /// Creates a callback bundle for rendering transcript rows.
    #[must_use]
    pub fn new(
        on_toggle_expand: RowToggleCallback,
        on_approval_decision: ApprovalActionCallback,
    ) -> Self {
        Self {
            on_toggle_expand,
            on_approval_decision,
        }
    }
}

/// Renders one [`TranscriptRow`] inside the Harbor 46 rem reading column.
#[must_use]
pub fn render_transcript_row(
    row: &TranscriptRow,
    expanded: bool,
    callbacks: &TranscriptRowCallbacks,
    _window: &mut Window,
    cx: &App,
) -> AnyElement {
    let theme = cx.theme();
    let row_id = row.id().to_owned();
    let outer_id = ElementId::from(SharedString::from(format!("row:{row_id}")));

    let content: AnyElement = match row.kind() {
        TranscriptRowKind::UserMessage { text, is_steer } => {
            let mut message = Message::new().alignment(MessageAlignment::End).content(
                MessageContent::new().bubble(
                    Bubble::new()
                        .with_variant(BubbleVariant::Tinted)
                        .child(text.clone()),
                ),
            );
            if *is_steer {
                message = message.footer(MessageFooter::new().child("Sent mid-turn"));
            }
            message.into_any_element()
        }
        TranscriptRowKind::AssistantMessage { text, streaming } => {
            let md_id = ElementId::from(SharedString::from(format!("md:{row_id}")));
            let mut column = v_flex()
                .w_full()
                .min_w_0()
                .gap_1()
                .child(TextView::markdown(md_id, text.clone()).selectable(true));
            if *streaming {
                column = column.child(
                    div()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(ShimmerText::new("Streaming…")),
                );
            }
            Message::new()
                .alignment(MessageAlignment::Start)
                .content(MessageContent::new().child(column))
                .into_any_element()
        }
        TranscriptRowKind::Thinking {
            text,
            redacted,
            streaming,
        } => {
            let toggle = Rc::clone(&callbacks.on_toggle_expand);
            let toggle_row_id = row_id.clone();
            let toggle_id =
                ElementId::from(SharedString::from(format!("thinking-toggle:{row_id}")));
            let chevron = if expanded {
                IconName::ChevronDown
            } else {
                IconName::ChevronRight
            };
            let label_el: AnyElement = if *streaming {
                ShimmerText::new("Thinking…").into_any_element()
            } else if *redacted {
                div().child("Thought (redacted)").into_any_element()
            } else {
                div().child("Thought").into_any_element()
            };
            let body_text = if *redacted {
                "Reasoning trace was redacted by the provider.".to_owned()
            } else {
                text.clone()
            };
            Collapsible::new()
                .open(expanded)
                .child(
                    h_flex()
                        .items_center()
                        .gap_1()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(
                            Button::new(toggle_id)
                                .ghost()
                                .xsmall()
                                .accessibility_label("Toggle thinking trace")
                                .icon(chevron)
                                .on_click(move |_, window, cx| {
                                    toggle(toggle_row_id.clone(), window, cx);
                                }),
                        )
                        .child(label_el),
                )
                .content(
                    div()
                        .w_full()
                        .min_w_0()
                        .mt_1()
                        .p_3()
                        .rounded(theme.radius)
                        .bg(theme.muted)
                        .border_1()
                        .border_color(theme.border)
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(body_text),
                )
                .into_any_element()
        }
        TranscriptRowKind::ToolCall {
            name,
            target_summary,
            arguments_json,
            arguments_complete,
            status,
            sandbox_owner,
            result,
            ..
        } => {
            let toggle = Rc::clone(&callbacks.on_toggle_expand);
            let toggle_row_id = row_id.clone();
            ToolCard::new(
                row_id,
                name.clone(),
                target_summary.clone(),
                *sandbox_owner,
                Rc::new(move |window, cx| toggle(toggle_row_id.clone(), window, cx)),
            )
            .arguments(arguments_json.clone(), *arguments_complete)
            .status(*status)
            .result(result.clone())
            .expanded(expanded)
            .into_any_element()
        }
        TranscriptRowKind::StandaloneToolResult {
            tool_call_id,
            result,
            sandbox_owner,
        } => {
            let badge_id = ElementId::from(SharedString::from(format!("result-badge:{row_id}")));
            let border = if result.is_error() {
                theme.danger
            } else {
                theme.border
            };
            v_flex()
                .w_full()
                .min_w_0()
                .gap_2()
                .p_3()
                .rounded(theme.radius_lg)
                .bg(theme.group_box)
                .border_1()
                .border_color(border)
                .child(
                    h_flex()
                        .items_center()
                        .gap_2()
                        .child(
                            div()
                                .text_xs()
                                .font_weight(FontWeight::MEDIUM)
                                .text_color(theme.muted_foreground)
                                .child(format!("Tool result · {tool_call_id}")),
                        )
                        .child(div().flex_1())
                        .child(TrustBadge::new(badge_id, *sandbox_owner)),
                )
                .child(
                    div()
                        .w_full()
                        .min_w_0()
                        .p_2()
                        .rounded(theme.radius)
                        .bg(theme.muted)
                        .font_family(theme.mono_font_family.clone())
                        .text_xs()
                        .text_color(if result.is_error() {
                            theme.danger
                        } else {
                            theme.foreground
                        })
                        .child(result.output().to_owned()),
                )
                .into_any_element()
        }
        TranscriptRowKind::ApprovalPrompt {
            tool_call_id,
            tool_name,
            target_summary,
            title,
            exact_args,
            sandbox_owner,
            state,
            allow_file_scope,
            file_scope_target,
        } => ApprovalCard::new(
            row_id,
            row.turn_id().clone(),
            tool_call_id.clone(),
            tool_name.clone(),
            *sandbox_owner,
            Rc::clone(&callbacks.on_approval_decision),
        )
        .target_summary(target_summary.clone())
        .title(title.clone())
        .exact_args(exact_args.clone())
        .state(*state)
        .file_scope(*allow_file_scope, file_scope_target.clone())
        .into_any_element(),
        TranscriptRowKind::DiffSummary {
            path,
            added_lines,
            removed_lines,
            summary,
        } => v_flex()
            .w_full()
            .min_w_0()
            .gap_1()
            .px_3()
            .py_2()
            .rounded(theme.radius_lg)
            .bg(theme.group_box)
            .border_1()
            .border_color(theme.border)
            .child(
                h_flex()
                    .w_full()
                    .min_w_0()
                    .items_center()
                    .gap_2()
                    .child(
                        Icon::new(IconName::FileText)
                            .small()
                            .text_color(theme.muted_foreground),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .overflow_hidden()
                            .whitespace_nowrap()
                            .truncate()
                            .font_family(theme.mono_font_family.clone())
                            .text_xs()
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(theme.foreground)
                            .child(path.clone()),
                    )
                    .child(
                        div()
                            .font_family(theme.mono_font_family.clone())
                            .text_xs()
                            .text_color(theme.success)
                            .child(format!("+{added_lines}")),
                    )
                    .child(
                        div()
                            .font_family(theme.mono_font_family.clone())
                            .text_xs()
                            .text_color(theme.danger)
                            .child(format!("-{removed_lines}")),
                    ),
            )
            .when(!summary.is_empty(), |this| {
                this.child(
                    div()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(summary.clone()),
                )
            })
            .into_any_element(),
        TranscriptRowKind::RedactedOutput {
            summary,
            original_bytes,
        } => h_flex()
            .w_full()
            .items_center()
            .gap_2()
            .px_3()
            .py_2()
            .rounded(theme.radius)
            .bg(theme.muted)
            .border_1()
            .border_color(theme.border)
            .text_xs()
            .text_color(theme.muted_foreground)
            .child(Icon::new(IconName::EyeOff).xsmall())
            .child(format!("{summary} ({original_bytes} bytes redacted)"))
            .into_any_element(),
        TranscriptRowKind::Error {
            code,
            message,
            recoverable,
        } => {
            let alert_id = ElementId::from(SharedString::from(format!("err:{row_id}")));
            let title = if *recoverable {
                format!("Error ({code})")
            } else {
                format!("Fatal error ({code})")
            };
            Alert::error(alert_id, message.clone())
                .title(title)
                .small()
                .into_any_element()
        }
        TranscriptRowKind::TurnNotice { label, tone, .. } => {
            let notice_id = ElementId::from(SharedString::from(format!("notice:{row_id}")));
            match tone {
                NoticeTone::Streaming => h_flex()
                    .id(notice_id)
                    .role(Role::Status)
                    .test_support()
                    .aria_label(label.clone())
                    .items_center()
                    .gap_2()
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(ShimmerText::new(label.clone()))
                    .into_any_element(),
                NoticeTone::Neutral => div()
                    .id(notice_id)
                    .role(Role::Status)
                    .test_support()
                    .aria_label(label.clone())
                    .text_xs()
                    .text_color(theme.muted_foreground)
                    .child(label.clone())
                    .into_any_element(),
                NoticeTone::Warning => h_flex()
                    .id(notice_id)
                    .role(Role::Status)
                    .test_support()
                    .aria_label(label.clone())
                    .items_center()
                    .gap_1()
                    .text_xs()
                    .text_color(theme.warning)
                    .child(Icon::new(IconName::Ban).xsmall())
                    .child(label.clone())
                    .into_any_element(),
                NoticeTone::Danger => h_flex()
                    .id(notice_id)
                    .role(Role::Status)
                    .test_support()
                    .aria_label(label.clone())
                    .items_center()
                    .gap_1()
                    .text_xs()
                    .text_color(theme.danger)
                    .child(Icon::new(IconName::CircleX).xsmall())
                    .child(label.clone())
                    .into_any_element(),
            }
        }
    };

    div()
        .id(outer_id)
        .w_full()
        .px_6()
        .py_2()
        .child(
            div()
                .w_full()
                .max_w(rems(46.))
                .mx_auto()
                .min_w_0()
                .child(content),
        )
        .into_any_element()
}
