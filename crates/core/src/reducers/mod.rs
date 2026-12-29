//! Pure wire-protocol reducers that turn provider frames into canonical events.

pub mod openai_sse;
pub mod opencode;

use crate::protocol::{EventId, EventPayload};
use serde::{Deserialize, Serialize};

/// A canonical event produced by a reducer, ready for `SeqLog::append` and,
/// once sequenced, `Session::apply_event`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReducedEvent {
    /// Deterministic idempotency key.
    pub id: EventId,
    /// Canonical event body.
    pub payload: EventPayload,
}
