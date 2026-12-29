//! Creating or resuming the native session behind a thread, with `echobot`'s
//! supervised permission rules.

use serde_json::{Value, json};

use super::client::{OpenCodeClient, SessionInfo, model_json, validate_mcp_server_name};
use super::{McpServerConfig, ModelSelection, OpenCodeError};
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
    pub(crate) mcp_servers: &'a [(String, McpServerConfig)],
}

/// The session to prompt, registered MCP server names, and a notice when earlier context was lost.
pub(crate) struct EnsuredSession {
    pub(crate) session_id: String,
    pub(crate) mcp_server_names: Vec<String>,
    pub(crate) notice: Option<&'static str>,
}

/// Reuses the thread's session when it still exists for the same workspace,
/// otherwise creates one. Registers configured MCP servers and grants only
/// their validated tool namespaces.
pub(crate) async fn ensure_session(
    client: &OpenCodeClient,
    existing: Option<&NativeSession>,
    settings: &SessionSettings<'_>,
) -> Result<EnsuredSession, OpenCodeError> {
    let mcp_server_names = register_mcp_servers(client, settings).await?;
    let permissions = permission_rules_for(&mcp_server_names);
    let notice = match existing {
        Some(native) if native.workspace_root != settings.workspace_root => Some(WORKSPACE_CHANGED),
        Some(native) => match client.session(&native.session_id).await? {
            Some(info) => {
                resume(client, &native.session_id, &info, settings, permissions).await?;
                return Ok(EnsuredSession {
                    session_id: native.session_id.clone(),
                    mcp_server_names,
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
        "permissions": permissions,
    });
    let session_id = client.create_session(&body).await?;
    client
        .set_instructions(&session_id, settings.instructions)
        .await?;
    Ok(EnsuredSession {
        session_id,
        mcp_server_names,
        notice,
    })
}

async fn register_mcp_servers(
    client: &OpenCodeClient,
    settings: &SessionSettings<'_>,
) -> Result<Vec<String>, OpenCodeError> {
    let mut names = Vec::with_capacity(settings.mcp_servers.len());
    let location = (!settings.workspace_root.is_empty()).then_some(settings.workspace_root);
    for (name, config) in settings.mcp_servers {
        let valid = validate_mcp_server_name(name)?.to_owned();
        client.put_mcp_server(&valid, location, config).await?;
        client.connect_mcp_server(&valid, location).await?;
        names.push(valid);
    }
    Ok(names)
}

/// Stops leftover work and queued input from earlier turns, then applies the
/// current settings.
async fn resume(
    client: &OpenCodeClient,
    session_id: &str,
    info: &SessionInfo,
    settings: &SessionSettings<'_>,
    permissions: Value,
) -> Result<(), OpenCodeError> {
    client.interrupt(session_id).await?;
    for inbox_id in client.inbox(session_id).await? {
        client.cancel_inbox(session_id, &inbox_id).await?;
    }
    client
        .update_session(session_id, settings.title, permissions)
        .await?;
    if info.model.as_ref() != Some(settings.model) {
        client.switch_model(session_id, settings.model).await?;
    }
    client
        .set_instructions(session_id, settings.instructions)
        .await
}

pub(crate) fn permission_rules_for(allowed_mcp_servers: &[String]) -> Value {
    let mut rules: Vec<Value> = SUPERVISED_RULES
        .iter()
        .map(|(action, resource, effect)| {
            json!({ "action": action, "resource": resource, "effect": effect })
        })
        .collect();
    for server in allowed_mcp_servers {
        if let Ok(valid) = validate_mcp_server_name(server) {
            rules.push(json!({
                "action": format!("{valid}_*"),
                "resource": "*",
                "effect": "allow"
            }));
        }
    }
    Value::Array(rules)
}
