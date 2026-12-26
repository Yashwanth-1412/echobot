//! Honest sandbox-ownership badge (`echobot-sandboxed` vs `Harness-managed`).

use core::protocol::SandboxOwner;
use gpui_kit::base::TestSupportExt as _;
use gpui_kit::component::tag::Tag;
use gpui_kit::component::tooltip::Tooltip;
use gpui_kit::component::{Icon, IconName, Sizable as _, h_flex};
use gpui_kit::{
    App, ElementId, InteractiveElement as _, IntoElement, ParentElement as _, RenderOnce, Role,
    StatefulInteractiveElement as _, Styled as _, Window, div,
};

/// Returns the canonical human-facing label for `owner`.
#[must_use]
pub const fn sandbox_owner_label(owner: SandboxOwner) -> &'static str {
    match owner {
        SandboxOwner::Echobot => "echobot-sandboxed",
        SandboxOwner::Harness => "Harness-managed",
    }
}

/// Returns the plain-language scope explanation for `owner`.
#[must_use]
pub const fn sandbox_owner_description(owner: SandboxOwner) -> &'static str {
    match owner {
        SandboxOwner::Echobot => {
            "Executed inside echobot's fail-closed OS sandbox (workspace-only, cleared env, network off by default)."
        }
        SandboxOwner::Harness => {
            "Executed outside echobot's sandbox by the external CLI harness; approvals and isolation are managed by that harness."
        }
    }
}

/// Presentational trust badge communicating which security boundary owns tool
/// execution without encoding meaning by color alone.
#[derive(IntoElement)]
pub struct TrustBadge {
    id: ElementId,
    owner: SandboxOwner,
}

impl TrustBadge {
    /// Creates a trust badge with a stable domain-derived element identifier.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, owner: SandboxOwner) -> Self {
        Self {
            id: id.into(),
            owner,
        }
    }
}

impl RenderOnce for TrustBadge {
    fn render(self, _: &mut Window, _: &mut App) -> impl IntoElement {
        let label = sandbox_owner_label(self.owner);
        let description = sandbox_owner_description(self.owner);
        let (icon, tag) = match self.owner {
            SandboxOwner::Echobot => (IconName::CircleCheck, Tag::info().outline()),
            SandboxOwner::Harness => (IconName::SquareTerminal, Tag::warning().outline()),
        };

        div()
            .id(self.id)
            .role(Role::Status)
            .test_support()
            .aria_label(label)
            .tooltip(move |window, cx| Tooltip::new(description).build(window, cx))
            .child(
                tag.small().rounded_full().child(
                    h_flex()
                        .items_center()
                        .gap_1()
                        .child(Icon::new(icon).xsmall())
                        .child(label),
                ),
            )
    }
}
