//! Creating or resuming the native session behind a thread, with `echobot`'s
//! supervised permission rules.

use serde_json::{Value, json};

use super::client::{OpenCodeClient, SessionInfo, model_json};
use super::{ModelSelection, OpenCodeError};
use crate::store::NativeSession;

const WORKSPACE_CHANGED: &str = "The agent's workspace changed, so a new OpenCode session was \
                                 started without the earlier context.";
const SESSION_MISSING: &str = "The previous OpenCode session was not found, so a new one was \
                               started without the earlier context.";

/// `(action, resource, effect)` rules applied after the agent's own rules, so
/// the later match wins. Everything asks by default; reads and searches inside
/// the workspace are allowed; `execute` is denied because calls it makes skip
/// permission checks, and tools that start work outside this turn are denied.
const SUPERVISED_RULES: [(&str, &str, &str); 18] = [
    ("*", "*", "ask"),
    ("read", "*", "allow"),
    ("read", "*.env", "ask"),
    ("read", "*.env.*", "ask"),
    ("read", "*.env.example", "allow"),
    ("glob", "*", "allow"),
    ("grep", "*", "allow"),
    ("skill", "*", "allow"),
    ("question", "*", "allow"),
    ("shell", "*", "ask"),
    ("edit", "*", "ask"),
    ("external_directory", "*", "ask"),
    ("browser", "*", "deny"),
    ("skill", "browser", "deny"),
    ("execute", "*", "deny"),
    ("subagent", "*", "deny"),
    ("automation_*", "*", "deny"),
    ("opencode_session_*", "*", "deny"),
];

/// Thread settings mirrored onto its native session on every turn.
pub(crate) struct SessionSettings<'a> {
    pub(crate) workspace_root: &'a str,
    pub(crate) title: &'a str,
    pub(crate) instructions: &'a str,
    pub(crate) model: &'a ModelSelection,
}

/// The session to prompt, and a notice when earlier context was lost.
pub(crate) struct EnsuredSession {
    pub(crate) session_id: String,
    pub(crate) notice: Option<&'static str>,
}

/// Reuses the thread's session when it still exists for the same workspace,
/// otherwise creates one.
pub(crate) async fn ensure_session(
    client: &OpenCodeClient,
    existing: Option<&NativeSession>,
    settings: &SessionSettings<'_>,
) -> Result<EnsuredSession, OpenCodeError> {
    let notice = match existing {
        Some(native) if native.workspace_root != settings.workspace_root => Some(WORKSPACE_CHANGED),
        Some(native) => match client.session(&native.session_id).await? {
            Some(info) => {
                resume(client, &native.session_id, &info, settings).await?;
                return Ok(EnsuredSession {
                    session_id: native.session_id.clone(),
                    notice: None,
                });
            }
            None => Some(SESSION_MISSING),
        },
        None => None,
    };
    let body = json!({
        "title": settings.title,
        "location": { "directory": settings.workspace_root },
        "model": model_json(settings.model),
        "permissions": permission_rules(),
    });
    let session_id = client.create_session(&body).await?;
    client
        .set_instructions(&session_id, settings.instructions)
        .await?;
    Ok(EnsuredSession { session_id, notice })
}

/// Stops leftover work and queued input from earlier turns, then applies the
/// current settings.
async fn resume(
    client: &OpenCodeClient,
    session_id: &str,
    info: &SessionInfo,
    settings: &SessionSettings<'_>,
) -> Result<(), OpenCodeError> {
    client.interrupt(session_id).await?;
    for inbox_id in client.inbox(session_id).await? {
        client.cancel_inbox(session_id, &inbox_id).await?;
    }
    client
        .update_session(session_id, settings.title, permission_rules())
        .await?;
    if info.model.as_ref() != Some(settings.model) {
        client.switch_model(session_id, settings.model).await?;
    }
    client
        .set_instructions(session_id, settings.instructions)
        .await
}

fn permission_rules() -> Value {
    SUPERVISED_RULES
        .iter()
        .map(|(action, resource, effect)| {
            json!({ "action": action, "resource": resource, "effect": effect })
        })
        .collect()
}
