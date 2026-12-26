//! Thin `gpui-kit` desktop workspace shell for `echobot`.
//!
//! `crates/ui` renders canonical `core::protocol` snapshots and coalesced
//! events supplied by `app::RuntimeHandle`, keeping all I/O, credential
//! injection, SQLite persistence, and streaming reducers inside `app` and
//! `core`.

pub mod bridge;
pub mod components;
pub mod dialogs;
pub mod playground;
pub mod theme;
pub mod view_model;
pub mod workspace;

pub use bridge::{BootstrapError, UiBridge};
pub use playground::{PlaygroundScenario, PlaygroundSeed, build_playground_seed};
pub use theme::init_harbor_theme;
pub use view_model::{
    AuditEntry, ComposerPolicy, NoticeTone, PendingApprovalRef, TranscriptPatch, TranscriptRow,
    TranscriptRowKind, TranscriptViewModel,
};
pub use workspace::{ModelOption, WorkspaceInitialSelection, WorkspaceView, bind_workspace_keys};
