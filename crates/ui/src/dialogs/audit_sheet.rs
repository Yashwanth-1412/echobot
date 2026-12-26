//! Redacted audit trail and workspace hygiene drawer rendered inside a `Sheet`.

use std::rc::Rc;

use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::tag::Tag;
use gpui_kit::component::{ActiveTheme as _, Icon, IconName, Sizable as _, h_flex, v_flex};
use gpui_kit::{
    AnyElement, App, ElementId, FontWeight, InteractiveElement as _, IntoElement,
    ParentElement as _, SharedString, Styled as _, Window, div, prelude::FluentBuilder as _,
};

use crate::components::TrustBadge;
use crate::view_model::AuditEntry;

/// Callback invoked by an action inside the audit drawer.
pub type SheetActionCallback = Rc<dyn Fn(&mut Window, &mut App)>;

/// Actions wired into the audit & workspace hygiene sheet.
#[derive(Clone)]
pub struct AuditSheetActions {
    on_export: SheetActionCallback,
    on_delete_thread: SheetActionCallback,
}

impl AuditSheetActions {
    /// Creates an action bundle for the audit drawer.
    #[must_use]
    pub fn new(on_export: SheetActionCallback, on_delete_thread: SheetActionCallback) -> Self {
        Self {
            on_export,
            on_delete_thread,
        }
    }
}

/// Renders the redacted audit log body for the active thread.
#[must_use]
pub fn render_audit_sheet(
    thread_title: &str,
    entries: &[AuditEntry],
    actions: &AuditSheetActions,
    cx: &App,
) -> AnyElement {
    let theme = cx.theme();
    let tool_count = entries.iter().filter(|e| e.category() == "Tool").count();
    let approval_count = entries
        .iter()
        .filter(|e| e.category() == "Approval")
        .count();
    let error_count = entries.iter().filter(|e| e.category() == "Error").count();
    let on_export = Rc::clone(&actions.on_export);
    let on_delete = Rc::clone(&actions.on_delete_thread);

    v_flex()
        .id("audit-sheet-body")
        .test_support()
        .w_full()
        .min_w_0()
        .gap_4()
        .child(
            v_flex()
                .gap_2()
                .p_3()
                .rounded(theme.radius)
                .bg(theme.muted)
                .border_1()
                .border_color(theme.border)
                .child(
                    div()
                        .text_xs()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(theme.foreground)
                        .child(format!("Thread: {thread_title}")),
                )
                .child(
                    h_flex()
                        .gap_3()
                        .font_family(theme.mono_font_family.clone())
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(format!("{tool_count} tools"))
                        .child("·")
                        .child(format!("{approval_count} approvals"))
                        .child("·")
                        .child(format!("{error_count} errors")),
                )
                .child(
                    div()
                        .text_xs()
                        .text_color(theme.muted_foreground)
                        .child(
                            "Every transcript and audit record passes through SecretRedactor before persistence. Append-only SQLite audit rows attach here in Slice 3.",
                        ),
                ),
        )
        .child(
            h_flex()
                .gap_2()
                .flex_wrap()
                .child(
                    Button::new("audit-export-btn")
                        .small()
                        .icon(Icon::new(IconName::Copy).xsmall())
                        .label("Export JSON…")
                        .on_click(move |_, window, cx| on_export(window, cx)),
                )
                .child(
                    Button::new("audit-delete-thread-btn")
                        .danger()
                        .small()
                        .label("Delete thread…")
                        .on_click(move |_, window, cx| on_delete(window, cx)),
                ),
        )
        .child(
            v_flex()
                .gap_2()
                .child(
                    div()
                        .text_xs()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(theme.muted_foreground)
                        .child("Redacted event trail"),
                )
                .when(entries.is_empty(), |this| {
                    this.child(
                        div()
                            .p_3()
                            .rounded(theme.radius)
                            .bg(theme.group_box)
                            .border_1()
                            .border_color(theme.border)
                            .text_xs()
                            .text_color(theme.muted_foreground)
                            .child("No tool calls, approvals, or completed turns recorded in this thread yet."),
                    )
                })
                .children(entries.iter().map(|entry| {
                    let row_id = ElementId::from(SharedString::from(entry.id().to_owned()));
                    let badge_id = ElementId::from(SharedString::from(format!(
                        "audit-badge:{}",
                        entry.id()
                    )));
                    v_flex()
                        .id(row_id)
                        .test_support()
                        .w_full()
                        .min_w_0()
                        .gap_1()
                        .p_2()
                        .rounded(theme.radius)
                        .bg(theme.group_box)
                        .border_1()
                        .border_color(theme.border)
                        .child(
                            h_flex()
                                .w_full()
                                .items_center()
                                .gap_2()
                                .child(
                                    Tag::secondary()
                                        .outline()
                                        .small()
                                        .child(entry.category().to_owned()),
                                )
                                .child(
                                    div()
                                        .text_xs()
                                        .font_weight(FontWeight::MEDIUM)
                                        .text_color(theme.foreground)
                                        .child(entry.status().to_owned()),
                                )
                                .child(div().flex_1())
                                .when_some(entry.sandbox_owner(), |row, owner| {
                                    row.child(TrustBadge::new(badge_id, owner))
                                }),
                        )
                        .child(
                            div()
                                .w_full()
                                .min_w_0()
                                .overflow_hidden()
                                .whitespace_nowrap()
                                .truncate()
                                .font_family(theme.mono_font_family.clone())
                                .text_xs()
                                .text_color(theme.muted_foreground)
                                .child(entry.summary().to_owned()),
                        )
                })),
        )
        .into_any_element()
}
