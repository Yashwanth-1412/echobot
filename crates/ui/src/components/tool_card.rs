//! Collapsible tool call and result card following the Harbor workbench layout.

use std::rc::Rc;

use core::protocol::{ItemStatus, SandboxOwner};
use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::collapsible::Collapsible;
use gpui_kit::component::spinner::Spinner;
use gpui_kit::component::{ActiveTheme as _, Icon, IconName, Sizable as _, h_flex, v_flex};
use gpui_kit::{
    App, ElementId, FontWeight, InteractiveElement as _, IntoElement, ParentElement as _,
    RenderOnce, SharedString, Styled as _, Window, div, prelude::FluentBuilder as _,
};

use crate::components::TrustBadge;
use crate::view_model::ToolCallResultView;

type ToggleCallback = Rc<dyn Fn(&mut Window, &mut App)>;

/// Single-line collapsible tool execution card pairing invocation arguments
/// with redacted output and honest sandbox provenance.
#[derive(IntoElement)]
pub struct ToolCard {
    row_id: String,
    tool_name: String,
    target_summary: String,
    arguments_json: String,
    arguments_complete: bool,
    status: ItemStatus,
    sandbox_owner: SandboxOwner,
    result: Option<ToolCallResultView>,
    expanded: bool,
    on_toggle: ToggleCallback,
}

impl ToolCard {
    /// Creates a new tool execution card with required identity and provenance.
    #[must_use]
    pub fn new(
        row_id: String,
        tool_name: String,
        target_summary: String,
        sandbox_owner: SandboxOwner,
        on_toggle: ToggleCallback,
    ) -> Self {
        Self {
            row_id,
            tool_name,
            target_summary,
            arguments_json: String::new(),
            arguments_complete: true,
            status: ItemStatus::Completed,
            sandbox_owner,
            result: None,
            expanded: false,
            on_toggle,
        }
    }

    /// Sets the rendered arguments JSON payload and completion state.
    #[must_use]
    pub fn arguments(mut self, arguments_json: String, complete: bool) -> Self {
        self.arguments_json = arguments_json;
        self.arguments_complete = complete;
        self
    }

    /// Sets the tool item lifecycle status.
    #[must_use]
    pub const fn status(mut self, status: ItemStatus) -> Self {
        self.status = status;
        self
    }

    /// Attaches the paired tool execution result if available.
    #[must_use]
    pub fn result(mut self, result: Option<ToolCallResultView>) -> Self {
        self.result = result;
        self
    }

    /// Controls whether the card body is expanded.
    #[must_use]
    pub const fn expanded(mut self, expanded: bool) -> Self {
        self.expanded = expanded;
        self
    }
}

impl RenderOnce for ToolCard {
    fn render(self, _: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = cx.theme();
        let has_error = self.status == ItemStatus::Failed
            || self
                .result
                .as_ref()
                .is_some_and(ToolCallResultView::is_error);
        let is_running = self.status == ItemStatus::InProgress;
        let tool_icon = icon_for_tool(&self.tool_name);
        let chevron = if self.expanded {
            IconName::ChevronDown
        } else {
            IconName::ChevronRight
        };
        let border_color = if has_error {
            theme.danger
        } else {
            theme.border
        };
        let on_toggle = self.on_toggle;
        let toggle_id = ElementId::from(SharedString::from(format!("tool-toggle:{}", self.row_id)));
        let badge_id = ElementId::from(SharedString::from(format!("tool-badge:{}", self.row_id)));
        let card_id = ElementId::from(SharedString::from(format!("tool-card:{}", self.row_id)));
        let toggle_label = format!(
            "{} {} {}",
            if self.expanded { "Collapse" } else { "Expand" },
            self.tool_name,
            self.target_summary
        );

        let status_indicator = if is_running {
            Spinner::new().xsmall().into_any_element()
        } else if has_error {
            Icon::new(IconName::CircleX)
                .xsmall()
                .text_color(theme.danger)
                .into_any_element()
        } else if self.status == ItemStatus::Interrupted {
            Icon::new(IconName::Ban)
                .xsmall()
                .text_color(theme.warning)
                .into_any_element()
        } else {
            Icon::new(IconName::CircleCheck)
                .xsmall()
                .text_color(theme.success)
                .into_any_element()
        };

        let header = h_flex()
            .w_full()
            .min_w_0()
            .items_center()
            .gap_2()
            .px_3()
            .py_2()
            .child(
                Button::new(toggle_id)
                    .ghost()
                    .xsmall()
                    .accessibility_label(toggle_label)
                    .icon(chevron)
                    .on_click(move |_, window, cx| on_toggle(window, cx)),
            )
            .child(
                Icon::new(tool_icon)
                    .small()
                    .text_color(theme.muted_foreground),
            )
            .child(
                div()
                    .font_family(theme.mono_font_family.clone())
                    .text_xs()
                    .font_weight(FontWeight::MEDIUM)
                    .text_color(theme.foreground)
                    .child(self.tool_name.clone()),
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
                    .text_color(theme.muted_foreground)
                    .child(self.target_summary.clone()),
            )
            .child(TrustBadge::new(badge_id, self.sandbox_owner))
            .child(status_indicator);

        let body = v_flex()
            .w_full()
            .min_w_0()
            .gap_2()
            .px_3()
            .pb_3()
            .pt_2()
            .border_t_1()
            .border_color(theme.border)
            .child(
                v_flex()
                    .gap_1()
                    .child(
                        div()
                            .text_xs()
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(theme.muted_foreground)
                            .child(if self.arguments_complete {
                                "Arguments"
                            } else {
                                "Arguments (streaming…)"
                            }),
                    )
                    .child(
                        div()
                            .w_full()
                            .min_w_0()
                            .p_2()
                            .rounded(theme.radius)
                            .bg(theme.muted)
                            .border_1()
                            .border_color(theme.border)
                            .font_family(theme.mono_font_family.clone())
                            .text_xs()
                            .text_color(theme.foreground)
                            .child(self.arguments_json),
                    ),
            )
            .when_some(self.result, |this, result| {
                let heading = match (result.is_error(), result.is_redacted()) {
                    (true, true) => "Error output (secrets redacted)",
                    (true, false) => "Error output",
                    (false, true) => "Output (secrets redacted)",
                    (false, false) => "Output",
                };
                let output_border = if result.is_error() {
                    theme.danger
                } else {
                    theme.border
                };
                let output_color = if result.is_error() {
                    theme.danger
                } else {
                    theme.foreground
                };
                this.child(
                    v_flex()
                        .gap_1()
                        .child(
                            div()
                                .text_xs()
                                .font_weight(FontWeight::MEDIUM)
                                .text_color(if result.is_error() {
                                    theme.danger
                                } else {
                                    theme.muted_foreground
                                })
                                .child(heading),
                        )
                        .child(
                            div()
                                .w_full()
                                .min_w_0()
                                .p_2()
                                .rounded(theme.radius)
                                .bg(theme.muted)
                                .border_1()
                                .border_color(output_border)
                                .font_family(theme.mono_font_family.clone())
                                .text_xs()
                                .text_color(output_color)
                                .child(result.output().to_owned()),
                        ),
                )
            });

        div()
            .id(card_id)
            .test_support()
            .w_full()
            .min_w_0()
            .rounded(theme.radius_lg)
            .bg(theme.group_box)
            .border_1()
            .border_color(border_color)
            .child(
                Collapsible::new()
                    .open(self.expanded)
                    .child(header)
                    .content(body),
            )
    }
}

fn icon_for_tool(tool_name: &str) -> IconName {
    match tool_name {
        "read" => IconName::FileText,
        "write" | "edit" => IconName::File,
        "exec" => IconName::SquareTerminal,
        _ => IconName::Cpu,
    }
}
