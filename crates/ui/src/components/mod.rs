//! Domain-specific presentational components for the `echobot` workspace.

pub mod approval_card;
pub mod tool_card;
pub mod transcript_row;
pub mod trust_badge;

pub use approval_card::{ApprovalActionCallback, ApprovalCard};
pub use tool_card::ToolCard;
pub use transcript_row::{TranscriptRowCallbacks, render_transcript_row};
pub use trust_badge::TrustBadge;
