//! Authenticated HTTP calls to one OpenCode 2 server. Response bodies are
//! bounded, redirects are refused, and loopback requests bypass proxies so the
//! password never leaves the machine in plain text.

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::StreamExt;
use reqwest::header::ACCEPT;
use reqwest::{Method, RequestBuilder, Response, StatusCode, redirect};
use serde_json::{Value, json};

use super::{
    MAX_ATTACHMENT_BYTES, McpServerConfig, McpServerInfo, McpServerStatus, ModelSelection,
    OpenCodeCatalog, OpenCodeError, OpenCodeModelInfo, OpenCodeProviderInfo, OpenCodeUsageLimits,
    SessionMessagesPage, UsageBudget, UsageMeter,
};
use crate::chat_model::{ChatModelError, ModelInfo, validate_base_url};
use crate::runtime::is_loopback_endpoint;
use crate::secrets::SecretValue;

const USERNAME: &str = "opencode";
const INSTRUCTIONS_KEY: &str = "echobot";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BODY_BYTES: usize = 4 << 20;
const MAX_CATALOG_BYTES: usize = 32 << 20;
const MAX_ERROR_BODY_BYTES: usize = 64 << 10;
const MAX_DETAIL_BYTES: usize = 4096;
const MAX_MCP_NAME_BYTES: usize = 64;
const ALLOWED_DATA_MIMES: [&str; 6] = [
    "image/png",
    "image/jpeg",
    "image/webp",
    "image/gif",
    "text/plain",
    "application/pdf",
];

/// File attachment sent with an OpenCode 2 prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromptFile {
    pub(crate) uri: String,
    pub(crate) name: Option<String>,
}

/// Request payload for `POST /api/session/{id}/prompt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromptRequest<'a> {
    pub(crate) id: Option<&'a str>,
    pub(crate) text: &'a str,
    pub(crate) files: &'a [PromptFile],
    pub(crate) delivery: Option<&'a str>,
}

/// Settings read back from an existing native session.
pub(crate) struct SessionInfo {
    pub(crate) outcome: Option<String>,
    pub(crate) model: Option<ModelSelection>,
}

pub(crate) struct OpenCodeClient {
    http: reqwest::Client,
    base: String,
    password: Option<SecretValue>,
    request_timeout: Duration,
}

impl OpenCodeClient {
    pub(crate) fn new(
        endpoint: &str,
        password: Option<SecretValue>,
        request_timeout: Duration,
    ) -> Result<Self, OpenCodeError> {
        let base = validate_base_url(endpoint).map_err(|error| match error {
            ChatModelError::InvalidEndpoint { reason } => {
                OpenCodeError::InvalidEndpoint(reason.to_owned())
            }
            other => OpenCodeError::InvalidEndpoint(other.to_string()),
        })?;
        let mut builder = reqwest::Client::builder()
            .redirect(redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT);
        if is_loopback_endpoint(&base) {
            builder = builder.no_proxy();
        }
        let http = builder
            .build()
            .map_err(|_| OpenCodeError::Transport("failed to initialize the HTTP client"))?;
        Ok(Self {
            http,
            base,
            password,
            request_timeout,
        })
    }

    fn unbounded_request(&self, method: Method, path: &str) -> RequestBuilder {
        let builder = self.http.request(method, format!("{}{path}", self.base));
        match &self.password {
            Some(password) => builder.basic_auth(USERNAME, Some(password.expose_secret())),
            None => builder,
        }
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.unbounded_request(method, path)
            .header(ACCEPT, "application/json")
            .timeout(self.request_timeout)
    }

    /// Sends a request and returns its JSON body, or `None` for an empty one.
    async fn send(
        &self,
        request: RequestBuilder,
        limit: usize,
    ) -> Result<Option<Value>, OpenCodeError> {
        let response = request.send().await.map_err(|error| transport(&error))?;
        let status = response.status();
        if !status.is_success() {
            return Err(error_status(response).await);
        }
        let (body, truncated) = read_body(response, limit).await?;
        if truncated {
            return Err(OpenCodeError::Protocol("response is too large"));
        }
        if body.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(&body)
            .map(Some)
            .map_err(|_| OpenCodeError::Protocol("response is not JSON"))
    }

    async fn get_data(&self, path: &str, limit: usize) -> Result<Value, OpenCodeError> {
        data(self.send(self.request(Method::GET, path), limit).await?)
    }

    async fn call(&self, request: RequestBuilder) -> Result<(), OpenCodeError> {
        self.send(request, MAX_BODY_BYTES).await.map(|_| ())
    }

    /// Checks that the endpoint is a reachable OpenCode 2 server that accepts the
    /// password, returning the verified version string. Falls back from `/api/info`
    /// to `/global/health` while still requiring OpenCode major version 2.
    pub(crate) async fn verify(&self) -> Result<String, OpenCodeError> {
        let info = self
            .send(self.request(Method::GET, "/api/info"), MAX_BODY_BYTES)
            .await;
        match info {
            Ok(Some(body)) => {
                if let Some(version) = body.get("version").and_then(Value::as_str) {
                    return ensure_v2_version(version);
                }
            }
            Ok(None)
            | Err(OpenCodeError::Status {
                status: 404 | 405, ..
            })
            | Err(OpenCodeError::Protocol(_)) => {}
            Err(other) => return Err(other),
        }
        let health = self
            .send(self.request(Method::GET, "/global/health"), MAX_BODY_BYTES)
            .await
            .map_err(|error| match error {
                OpenCodeError::Status {
                    status: 404 | 405, ..
                }
                | OpenCodeError::Protocol(_) => {
                    OpenCodeError::Unsupported("no OpenCode 2 server information".to_owned())
                }
                other => other,
            })?;
        let Some(version) = health
            .as_ref()
            .and_then(|body| body.get("version"))
            .and_then(Value::as_str)
        else {
            return Err(OpenCodeError::Unsupported(
                "server information has no version".to_owned(),
            ));
        };
        ensure_v2_version(version)
    }

    /// Enabled chat models as `provider/model`. Only ids and names are read,
    /// because other catalog fields can hold provider API keys.
    pub(crate) async fn models(&self) -> Result<Vec<ModelInfo>, OpenCodeError> {
        let entries = self.get_data("/api/model", MAX_CATALOG_BYTES).await?;
        let entries = entries
            .as_array()
            .ok_or(OpenCodeError::Protocol("model list is not an array"))?;
        Ok(entries.iter().filter_map(model_info).collect())
    }

    /// Reads enriched model metadata, default model, and provider display names
    /// without inspecting headers, bodies, settings, or credential fields.
    pub(crate) async fn catalog(
        &self,
        location: Option<&str>,
    ) -> Result<OpenCodeCatalog, OpenCodeError> {
        let model_path = with_location("/api/model", location);
        let entries = self.get_data(&model_path, MAX_CATALOG_BYTES).await?;
        let entries = entries
            .as_array()
            .ok_or(OpenCodeError::Protocol("model list is not an array"))?;
        let providers = self.providers(location).await.unwrap_or_default();
        let provider_names: BTreeMap<&str, &str> = providers
            .iter()
            .map(|provider| (provider.id.as_str(), provider.name.as_str()))
            .collect();
        let default_model_id = self.default_model_id(location).await.unwrap_or(None);
        let models = entries
            .iter()
            .filter_map(|entry| enriched_model_info(entry, &provider_names))
            .collect();
        Ok(OpenCodeCatalog {
            default_model_id,
            models,
            providers,
        })
    }

    async fn default_model_id(
        &self,
        location: Option<&str>,
    ) -> Result<Option<String>, OpenCodeError> {
        let path = with_location("/api/model/default", location);
        let body = self
            .send(self.request(Method::GET, &path), MAX_BODY_BYTES)
            .await?;
        let Some(data) = body.and_then(|mut body| body.get_mut("data").map(Value::take)) else {
            return Ok(None);
        };
        if data.is_null() {
            return Ok(None);
        }
        let provider_id = str_field(&data, "providerID");
        let model_id = str_field(&data, "id");
        Ok(match (provider_id, model_id) {
            (Some(provider), Some(model)) => Some(format!("{provider}/{model}")),
            _ => None,
        })
    }

    async fn providers(
        &self,
        location: Option<&str>,
    ) -> Result<Vec<OpenCodeProviderInfo>, OpenCodeError> {
        let path = with_location("/api/provider", location);
        let data = self.get_data(&path, MAX_BODY_BYTES).await?;
        let Some(entries) = data.as_array() else {
            return Ok(Vec::new());
        };
        Ok(entries
            .iter()
            .filter_map(|entry| {
                Some(OpenCodeProviderInfo {
                    id: str_field(entry, "id")?.to_owned(),
                    name: str_field(entry, "name")?.to_owned(),
                    activation: str_field(entry, "activation").unwrap_or("auto").to_owned(),
                    integration_id: str_field(entry, "integrationID").map(str::to_owned),
                })
            })
            .collect())
    }

    /// Reads workspace usage limits when supported by the server.
    pub(crate) async fn usage_limits(
        &self,
        location: Option<&str>,
    ) -> Result<Option<OpenCodeUsageLimits>, OpenCodeError> {
        let path = with_location("/api/experimental/usage/limits", location);
        let body = match self
            .send(self.request(Method::GET, &path), MAX_BODY_BYTES)
            .await
        {
            Ok(body) => body,
            Err(OpenCodeError::Status {
                status: 404 | 405, ..
            })
            | Err(OpenCodeError::Protocol(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let Some(data) = body.and_then(|mut body| body.get_mut("data").map(Value::take)) else {
            return Ok(None);
        };
        if data.is_null() {
            return Ok(None);
        }
        Ok(parse_usage_limits(&data))
    }

    /// Registers or updates an MCP server definition for an optional location.
    pub(crate) async fn put_mcp_server(
        &self,
        server: &str,
        location: Option<&str>,
        config: &McpServerConfig,
    ) -> Result<(), OpenCodeError> {
        let server = validate_mcp_server_name(server)?;
        let path = with_location(&format!("/api/experimental/mcp/{server}"), location);
        let body = json!({ "config": mcp_config_json(config)? });
        self.call(self.request(Method::PUT, &path).json(&body))
            .await
    }

    /// Removes a registered MCP server definition for an optional location.
    pub(crate) async fn delete_mcp_server(
        &self,
        server: &str,
        location: Option<&str>,
    ) -> Result<(), OpenCodeError> {
        let server = validate_mcp_server_name(server)?;
        let path = with_location(&format!("/api/experimental/mcp/{server}"), location);
        self.call(self.request(Method::DELETE, &path)).await
    }

    /// Connects a registered MCP server.
    pub(crate) async fn connect_mcp_server(
        &self,
        server: &str,
        location: Option<&str>,
    ) -> Result<(), OpenCodeError> {
        let server = validate_mcp_server_name(server)?;
        let path = with_location(&format!("/api/experimental/mcp/{server}/connect"), location);
        self.call(self.request(Method::POST, &path)).await
    }

    /// Disconnects a registered MCP server.
    pub(crate) async fn disconnect_mcp_server(
        &self,
        server: &str,
        location: Option<&str>,
    ) -> Result<(), OpenCodeError> {
        let server = validate_mcp_server_name(server)?;
        let path = with_location(
            &format!("/api/experimental/mcp/{server}/disconnect"),
            location,
        );
        self.call(self.request(Method::POST, &path)).await
    }

    /// Lists MCP servers and their statuses for an optional location.
    pub(crate) async fn list_mcp_servers(
        &self,
        location: Option<&str>,
    ) -> Result<Vec<McpServerInfo>, OpenCodeError> {
        let path = with_location("/api/mcp", location);
        let entries = list(self.get_data(&path, MAX_BODY_BYTES).await?)?;
        Ok(entries.iter().filter_map(parse_mcp_server_info).collect())
    }

    pub(crate) async fn create_session(&self, body: &Value) -> Result<String, OpenCodeError> {
        let request = self.request(Method::POST, "/api/session").json(body);
        let session = data(self.send(request, MAX_BODY_BYTES).await?)?;
        let id = str_field(&session, "id")
            .ok_or(OpenCodeError::Protocol("created session has no id"))?;
        Ok(segment(id)?.to_owned())
    }

    /// Reads a session, or `None` when the server no longer has it.
    pub(crate) async fn session(&self, id: &str) -> Result<Option<SessionInfo>, OpenCodeError> {
        let path = format!("/api/session/{}", segment(id)?);
        let session = match self.get_data(&path, MAX_BODY_BYTES).await {
            Ok(session) => session,
            Err(OpenCodeError::Status {
                status: 404, tag, ..
            }) if tag == "SessionNotFoundError" => return Ok(None),
            Err(error) => return Err(error),
        };
        let model = session.get("model").and_then(|model| {
            Some(ModelSelection {
                provider_id: str_field(model, "providerID")?.to_owned(),
                model_id: str_field(model, "id")?.to_owned(),
                variant: str_field(model, "variant")
                    .filter(|variant| *variant != "default")
                    .map(str::to_owned),
            })
        });
        Ok(Some(SessionInfo {
            outcome: str_field(&session, "outcome").map(str::to_owned),
            model,
        }))
    }

    pub(crate) async fn update_session(
        &self,
        id: &str,
        title: &str,
        permissions: Value,
    ) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}", segment(id)?);
        let body = json!({ "title": title, "permissions": permissions });
        self.call(self.request(Method::PATCH, &path).json(&body))
            .await
    }

    pub(crate) async fn switch_model(
        &self,
        id: &str,
        model: &ModelSelection,
    ) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}/model", segment(id)?);
        let body = json!({ "model": model_json(model) });
        self.call(self.request(Method::POST, &path).json(&body))
            .await
    }

    /// Attaches the agent's instructions to the session, or removes them.
    pub(crate) async fn set_instructions(
        &self,
        id: &str,
        instructions: &str,
    ) -> Result<(), OpenCodeError> {
        let path = format!(
            "/api/experimental/session/{}/instructions/entries/{INSTRUCTIONS_KEY}",
            segment(id)?
        );
        if instructions.trim().is_empty() {
            return self.call(self.request(Method::DELETE, &path)).await;
        }
        let body = json!({ "value": instructions });
        self.call(self.request(Method::PUT, &path).json(&body))
            .await
    }

    /// Sends a prompt with optional idempotency id, file attachments, and delivery mode.
    pub(crate) async fn prompt_with_request(
        &self,
        id: &str,
        req: &PromptRequest<'_>,
    ) -> Result<String, OpenCodeError> {
        let path = format!("/api/session/{}/prompt", segment(id)?);
        let mut body = json!({ "text": req.text });
        if let Some(prompt_id) = req.id {
            body["id"] = json!(prompt_id);
        }
        if !req.files.is_empty() {
            let files: Vec<Value> = req
                .files
                .iter()
                .map(|file| match &file.name {
                    Some(name) => json!({ "uri": file.uri, "name": name }),
                    None => json!({ "uri": file.uri }),
                })
                .collect();
            body["files"] = Value::Array(files);
        }
        if let Some(delivery) = req.delivery {
            body["delivery"] = json!(delivery);
        }
        let request = self.request(Method::POST, &path).json(&body);
        let entry = data(self.send(request, MAX_BODY_BYTES).await?)?;
        let inbox_id =
            str_field(&entry, "id").ok_or(OpenCodeError::Protocol("prompt response has no id"))?;
        Ok(inbox_id.to_owned())
    }

    /// Forks a session (optionally before `before_message_id`), returning the new session id.
    pub(crate) async fn fork_session(
        &self,
        id: &str,
        before_message_id: Option<&str>,
    ) -> Result<String, OpenCodeError> {
        let path = format!("/api/session/{}/fork", segment(id)?);
        let body = match before_message_id {
            Some(before) => json!({ "before": segment(before)? }),
            None => json!({}),
        };
        let request = self.request(Method::POST, &path).json(&body);
        let forked = data(self.send(request, MAX_BODY_BYTES).await?)?;
        let new_id =
            str_field(&forked, "id").ok_or(OpenCodeError::Protocol("forked session has no id"))?;
        Ok(segment(new_id)?.to_owned())
    }

    /// Deletes a session on the server, stopping any background work it owns.
    pub(crate) async fn delete_session(&self, id: &str) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}", segment(id)?);
        self.call(self.request(Method::DELETE, &path)).await
    }

    /// Stages a revert to `message_id` (and optional `part_id`).
    pub(crate) async fn stage_revert(
        &self,
        id: &str,
        message_id: &str,
        part_id: Option<&str>,
    ) -> Result<Value, OpenCodeError> {
        let path = format!("/api/session/{}/revert/stage", segment(id)?);
        let mut body = json!({ "messageID": segment(message_id)? });
        if let Some(part_id) = part_id {
            body["partID"] = json!(part_id);
        }
        let request = self.request(Method::POST, &path).json(&body);
        data(self.send(request, MAX_BODY_BYTES).await?)
    }

    /// Commits any staged revert on the session.
    pub(crate) async fn commit_revert(&self, id: &str) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}/revert/commit", segment(id)?);
        self.call(self.request(Method::POST, &path)).await
    }

    /// Clears any staged revert on the session.
    pub(crate) async fn clear_revert(&self, id: &str) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}/revert", segment(id)?);
        self.call(self.request(Method::DELETE, &path)).await
    }

    /// Reads one page of session messages for history sync or fork/revert inspection.
    pub(crate) async fn list_messages(
        &self,
        id: &str,
        limit: Option<u32>,
        order: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<SessionMessagesPage, OpenCodeError> {
        let mut path = format!("/api/session/{}/message", segment(id)?);
        let mut query = Vec::new();
        if let Some(limit) = limit {
            query.push(format!("limit={limit}"));
        }
        if let Some(order) = order {
            query.push(format!("order={}", percent_encode(order)));
        }
        if let Some(cursor) = cursor {
            query.push(format!("cursor={}", percent_encode(cursor)));
        }
        if !query.is_empty() {
            path.push('?');
            path.push_str(&query.join("&"));
        }
        let body = self
            .send(self.request(Method::GET, &path), MAX_BODY_BYTES)
            .await?
            .ok_or(OpenCodeError::Protocol("message list response is empty"))?;
        let messages = body
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .ok_or(OpenCodeError::Protocol("message list has no data array"))?;
        let cursors = body.get("cursor");
        Ok(SessionMessagesPage {
            messages,
            previous_cursor: cursors
                .and_then(|c| str_field(c, "previous"))
                .map(str::to_owned),
            next_cursor: cursors
                .and_then(|c| str_field(c, "next"))
                .map(str::to_owned),
        })
    }

    /// Stops OpenCode 2.3+ background jobs owned by `id` by forking its history
    /// and deleting the original session. Returns `Ok(None)` when the server
    /// does not support fork/delete or when deleting the original fails (rolling
    /// back the fork so no orphan remains).
    pub(crate) async fn reset_background_work(
        &self,
        id: &str,
    ) -> Result<Option<String>, OpenCodeError> {
        let fork_id = match self.fork_session(id, None).await {
            Ok(fork_id) => fork_id,
            Err(OpenCodeError::Status {
                status: 404 | 405 | 501,
                ..
            }) => return Ok(None),
            Err(error) => return Err(error),
        };
        match self.delete_session(id).await {
            Ok(()) => Ok(Some(fork_id)),
            Err(_) => {
                let _ = self.delete_session(&fork_id).await;
                Ok(None)
            }
        }
    }

    /// Stops the session's execution; a no-op when it is idle.
    pub(crate) async fn interrupt(&self, id: &str) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}/interrupt", segment(id)?);
        self.call(self.request(Method::POST, &path)).await
    }

    /// Ids of inbox entries still waiting for delivery.
    pub(crate) async fn inbox(&self, id: &str) -> Result<Vec<String>, OpenCodeError> {
        let path = format!("/api/session/{}/inbox", segment(id)?);
        let entries = self.get_data(&path, MAX_BODY_BYTES).await?;
        Ok(entries
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| str_field(entry, "id").map(str::to_owned))
            .collect())
    }

    pub(crate) async fn cancel_inbox(&self, id: &str, inbox_id: &str) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}/inbox/{}", segment(id)?, segment(inbox_id)?);
        self.call(self.request(Method::DELETE, &path)).await
    }

    pub(crate) async fn reply_permission(
        &self,
        id: &str,
        request_id: &str,
        decision: &str,
        message: Option<&str>,
    ) -> Result<(), OpenCodeError> {
        let path = format!(
            "/api/session/{}/permission/{}/reply",
            segment(id)?,
            segment(request_id)?
        );
        let mut body = json!({ "decision": decision });
        if let Some(message) = message {
            body["message"] = json!(message);
        }
        self.call(self.request(Method::POST, &path).json(&body))
            .await
    }

    pub(crate) async fn pending_permissions(&self, id: &str) -> Result<Vec<Value>, OpenCodeError> {
        let path = format!("/api/session/{}/permission", segment(id)?);
        list(self.get_data(&path, MAX_BODY_BYTES).await?)
    }

    pub(crate) async fn pending_forms(&self, id: &str) -> Result<Vec<Value>, OpenCodeError> {
        let path = format!("/api/session/{}/form", segment(id)?);
        list(self.get_data(&path, MAX_BODY_BYTES).await?)
    }

    pub(crate) async fn reply_form(
        &self,
        id: &str,
        form_id: &str,
        answer: &BTreeMap<String, Value>,
    ) -> Result<(), OpenCodeError> {
        let path = format!(
            "/api/session/{}/form/{}/reply",
            segment(id)?,
            segment(form_id)?
        );
        let body = json!({ "answer": answer });
        self.call(self.request(Method::POST, &path).json(&body))
            .await
    }

    pub(crate) async fn cancel_form(
        &self,
        id: &str,
        form_id: &str,
        message: &str,
    ) -> Result<(), OpenCodeError> {
        let path = format!("/api/session/{}/form/{}", segment(id)?, segment(form_id)?);
        let request = self
            .request(Method::DELETE, &path)
            .query(&[("message", message)]);
        self.call(request).await
    }

    /// Whether the server is running an execution for the session.
    pub(crate) async fn is_active(&self, id: &str) -> Result<bool, OpenCodeError> {
        let active = self.get_data("/api/session/active", MAX_BODY_BYTES).await?;
        Ok(active.get(id).is_some())
    }

    /// Opens the server-sent event stream, which has no overall timeout.
    pub(crate) async fn events(&self) -> Result<Response, OpenCodeError> {
        let response = self
            .unbounded_request(Method::GET, "/api/event")
            .header(ACCEPT, "text/event-stream")
            .send()
            .await
            .map_err(|error| transport(&error))?;
        if response.status().is_success() {
            Ok(response)
        } else {
            Err(error_status(response).await)
        }
    }
}

pub(crate) fn model_json(model: &ModelSelection) -> Value {
    let mut value = json!({ "providerID": model.provider_id, "id": model.model_id });
    if let Some(variant) = &model.variant {
        value["variant"] = json!(variant);
    }
    value
}

fn ensure_v2_version(version: &str) -> Result<String, OpenCodeError> {
    let trimmed = version.trim();
    let major = trimmed.trim_start_matches('v').split('.').next();
    if major == Some("2") {
        Ok(sanitize(trimmed, 64))
    } else {
        Err(OpenCodeError::Unsupported(format!(
            "version {}",
            sanitize(trimmed, 64)
        )))
    }
}

fn with_location(path: &str, location: Option<&str>) -> String {
    match location.filter(|loc| !loc.trim().is_empty()) {
        Some(directory) => format!("{path}?location[directory]={}", percent_encode(directory)),
        None => path.to_owned(),
    }
}

fn percent_encode(input: &str) -> String {
    let mut encoded = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

/// Validates an MCP server name so it is safe as both a URL segment and permission namespace.
pub(crate) fn validate_mcp_server_name(name: &str) -> Result<&str, OpenCodeError> {
    let valid = !name.is_empty()
        && name.len() <= MAX_MCP_NAME_BYTES
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
    if valid {
        Ok(name)
    } else {
        Err(OpenCodeError::InvalidEndpoint(
            "MCP server name must contain only ASCII letters, digits, '-' or '_'".to_owned(),
        ))
    }
}

fn mcp_config_json(config: &McpServerConfig) -> Result<Value, OpenCodeError> {
    match config {
        McpServerConfig::Local {
            command,
            cwd,
            environment,
            disabled,
        } => {
            if command.is_empty() || command[0].trim().is_empty() {
                return Err(OpenCodeError::InvalidEndpoint(
                    "local MCP server command cannot be empty".to_owned(),
                ));
            }
            let mut value = json!({
                "type": "local",
                "command": command,
            });
            if let Some(cwd) = cwd {
                value["cwd"] = json!(cwd);
            }
            if !environment.is_empty() {
                value["environment"] = json!(environment);
            }
            if *disabled {
                value["disabled"] = json!(true);
            }
            Ok(value)
        }
        McpServerConfig::Remote {
            url,
            headers,
            oauth_disabled,
            disabled,
        } => {
            let validated = validate_base_url(url).map_err(|error| {
                OpenCodeError::InvalidEndpoint(format!("invalid MCP remote URL: {error}"))
            })?;
            let mut value = json!({
                "type": "remote",
                "url": validated,
            });
            if !headers.is_empty() {
                value["headers"] = json!(headers);
            }
            if *oauth_disabled {
                value["oauth"] = json!(false);
            }
            if *disabled {
                value["disabled"] = json!(true);
            }
            Ok(value)
        }
    }
}

fn parse_mcp_server_info(entry: &Value) -> Option<McpServerInfo> {
    let name = str_field(entry, "name")?.to_owned();
    let title = str_field(entry, "title").map(str::to_owned);
    let raw_status = entry.get("status");
    let status = match raw_status.and_then(|s| {
        if let Some(text) = s.as_str() {
            Some(text)
        } else {
            str_field(s, "status").or_else(|| str_field(s, "type"))
        }
    }) {
        Some("connected") => McpServerStatus::Connected,
        Some("pending") => McpServerStatus::Pending,
        Some("disabled") => McpServerStatus::Disabled,
        Some("needs_auth") => McpServerStatus::NeedsAuth,
        Some("failed") => {
            let reason = raw_status
                .and_then(|s| str_field(s, "error").or_else(|| str_field(s, "message")))
                .map(|text| sanitize(text, MAX_DETAIL_BYTES))
                .unwrap_or_else(|| "connection failed".to_owned());
            McpServerStatus::Failed(reason)
        }
        Some(other) => McpServerStatus::Unknown(sanitize(other, 64)),
        None => McpServerStatus::Unknown("unknown".to_owned()),
    };
    Some(McpServerInfo {
        name,
        status,
        title,
    })
}

fn enriched_model_info(
    entry: &Value,
    provider_names: &BTreeMap<&str, &str>,
) -> Option<OpenCodeModelInfo> {
    let chat = str_field(entry, "type").is_none_or(|kind| kind == "chat");
    if !chat || entry.get("enabled").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let provider_id = str_field(entry, "providerID")?;
    let model_id = str_field(entry, "id")?;
    let limit = entry.get("limit");
    let context_limit = limit.and_then(|l| l.get("context")).and_then(Value::as_u64);
    let input_limit = limit.and_then(|l| l.get("input")).and_then(Value::as_u64);
    let output_limit = limit.and_then(|l| l.get("output")).and_then(Value::as_u64);
    let variants: Vec<String> = entry
        .get("variants")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|variant| str_field(variant, "id").map(str::to_owned))
        .collect();
    let default_variant = entry
        .get("experimental")
        .and_then(|exp| str_field(exp, "defaultVariant"))
        .map(str::to_owned);
    let first_cost = entry
        .get("cost")
        .and_then(Value::as_array)
        .and_then(|costs| costs.first());
    let input_cost_per_million = first_cost
        .and_then(|c| c.get("input"))
        .and_then(Value::as_f64);
    let output_cost_per_million = first_cost
        .and_then(|c| c.get("output"))
        .and_then(Value::as_f64);
    let is_free = matches!(
        (input_cost_per_million, output_cost_per_million),
        (Some(input), Some(output)) if input <= 0.0 && output <= 0.0
    );
    let capabilities = entry.get("capabilities");
    let supports_tools = capabilities
        .and_then(|c| c.get("tools"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let modalities = |key: &str| -> Vec<String> {
        capabilities
            .and_then(|c| c.get(key))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    };
    Some(OpenCodeModelInfo {
        id: format!("{provider_id}/{model_id}"),
        provider_id: provider_id.to_owned(),
        provider_name: provider_names.get(provider_id).copied().map(str::to_owned),
        model_id: model_id.to_owned(),
        display_name: str_field(entry, "name").map(str::to_owned),
        family: str_field(entry, "family").map(str::to_owned),
        status: str_field(entry, "status").map(str::to_owned),
        variants,
        default_variant,
        context_limit,
        input_limit,
        output_limit,
        input_cost_per_million,
        output_cost_per_million,
        is_free,
        supports_tools,
        input_modalities: modalities("input"),
        output_modalities: modalities("output"),
    })
}

fn parse_usage_limits(data: &Value) -> Option<OpenCodeUsageLimits> {
    let workspace = data.get("workspace")?;
    let workspace_id = str_field(workspace, "id")?.to_owned();
    let workspace_name = str_field(workspace, "name").map(|name| sanitize(name, 128));
    let usage_url = str_field(workspace, "usageURL")
        .filter(|url| url.starts_with("http://") || url.starts_with("https://"))
        .map(str::to_owned);
    let go = data.get("go");
    let parse_meter = |value: Option<&Value>| -> Option<UsageMeter> {
        let value = value?;
        Some(UsageMeter {
            percent: value.get("percent")?.as_f64()?.clamp(0.0, 100.0),
            limited: value.get("limited")?.as_bool()?,
            resets_at_ms: value.get("resetsAt")?.as_f64()? as i64,
        })
    };
    let budgets = data
        .get("budgets")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|budget| {
            let model_ids = budget
                .get("models")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|model| {
                    Some(format!(
                        "{}/{}",
                        str_field(model, "providerID")?,
                        str_field(model, "modelID")?
                    ))
                })
                .collect();
            Some(UsageBudget {
                id: str_field(budget, "id")?.to_owned(),
                limit_usd: budget.get("limit")?.as_f64()?,
                spent_usd: budget.get("spent")?.as_f64()?,
                scope: str_field(budget, "scope").unwrap_or("each").to_owned(),
                per: str_field(budget, "per").unwrap_or("set").to_owned(),
                coverage: str_field(budget, "coverage").unwrap_or("all").to_owned(),
                model_ids,
                shared: budget
                    .get("shared")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                resets_at_ms: budget.get("resetsAt")?.as_f64()? as i64,
            })
        })
        .collect();
    Some(OpenCodeUsageLimits {
        workspace_id,
        workspace_name,
        usage_url,
        go_rolling: parse_meter(go.and_then(|g| g.get("rolling"))),
        go_weekly: parse_meter(go.and_then(|g| g.get("weekly"))),
        go_monthly: parse_meter(go.and_then(|g| g.get("monthly"))),
        budgets,
    })
}

/// Validates a prompt attachment URI, MIME type, size limit, and path hygiene.
pub fn validate_attachment_uri(
    uri: &str,
    declared_mime: &str,
    declared_size: u64,
) -> Result<String, OpenCodeError> {
    if declared_size > MAX_ATTACHMENT_BYTES {
        return Err(OpenCodeError::InvalidEndpoint(format!(
            "attachment exceeds {MAX_ATTACHMENT_BYTES} bytes"
        )));
    }
    if uri.contains('\0') {
        return Err(OpenCodeError::InvalidEndpoint(
            "attachment URI contains NUL byte".to_owned(),
        ));
    }
    if let Some(rest) = uri.strip_prefix("data:") {
        let Some((header, payload)) = rest.split_once(',') else {
            return Err(OpenCodeError::InvalidEndpoint(
                "data URI is missing comma separator".to_owned(),
            ));
        };
        let Some(mime) = header.strip_suffix(";base64") else {
            return Err(OpenCodeError::InvalidEndpoint(
                "data URI must be base64-encoded".to_owned(),
            ));
        };
        if !ALLOWED_DATA_MIMES
            .iter()
            .any(|allowed| mime.eq_ignore_ascii_case(allowed))
        {
            return Err(OpenCodeError::InvalidEndpoint(format!(
                "unsupported attachment MIME type: {}",
                sanitize(mime, 64)
            )));
        }
        if !declared_mime.is_empty() && !declared_mime.eq_ignore_ascii_case(mime) {
            return Err(OpenCodeError::InvalidEndpoint(
                "attachment MIME type does not match data URI".to_owned(),
            ));
        }
        let approx_decoded = u64::try_from(payload.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(3)
            / 4;
        if approx_decoded > MAX_ATTACHMENT_BYTES.saturating_add(3) {
            return Err(OpenCodeError::InvalidEndpoint(format!(
                "data URI payload exceeds {MAX_ATTACHMENT_BYTES} bytes"
            )));
        }
        return Ok(uri.to_owned());
    }
    if let Some(path) = uri.strip_prefix("file://") {
        if !path.starts_with('/') {
            return Err(OpenCodeError::InvalidEndpoint(
                "file attachment URI must use an absolute path".to_owned(),
            ));
        }
        let decoded_path = path.split('?').next().unwrap_or(path);
        if decoded_path.split('/').any(|seg| seg == "..") {
            return Err(OpenCodeError::InvalidEndpoint(
                "file attachment path cannot contain '..'".to_owned(),
            ));
        }
        if is_sensitive_attachment_path(decoded_path) {
            return Err(OpenCodeError::InvalidEndpoint(
                "file attachment path points to a restricted credential file".to_owned(),
            ));
        }
        return Ok(uri.to_owned());
    }
    Err(OpenCodeError::InvalidEndpoint(
        "attachment URI must use data: or file:// scheme".to_owned(),
    ))
}

fn is_sensitive_attachment_path(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    let sensitive_segments = [
        "/.ssh/",
        "/.gnupg/",
        "/.aws/",
        "/.kube/",
        "/.codex/",
        "/.opencode/",
        "/id_rsa",
        "/id_ed25519",
        "/auth.json",
        "/credentials",
    ];
    if sensitive_segments
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return true;
    }
    let filename = lower.rsplit('/').next().unwrap_or(&lower);
    filename == ".env" || (filename.starts_with(".env.") && filename != ".env.example")
}

fn model_info(entry: &Value) -> Option<ModelInfo> {
    let chat = str_field(entry, "type").is_none_or(|kind| kind == "chat");
    if !chat || entry.get("enabled").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let provider_id = str_field(entry, "providerID")?;
    let model_id = str_field(entry, "id")?;
    Some(ModelInfo {
        id: format!("{provider_id}/{model_id}"),
        display_name: str_field(entry, "name").map(str::to_owned),
        owned_by: Some(provider_id.to_owned()),
        created: None,
    })
}

fn str_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn data(body: Option<Value>) -> Result<Value, OpenCodeError> {
    body.and_then(|mut body| body.get_mut("data").map(Value::take))
        .ok_or(OpenCodeError::Protocol("response has no data"))
}

fn list(data: Value) -> Result<Vec<Value>, OpenCodeError> {
    match data {
        Value::Array(entries) => Ok(entries),
        _ => Err(OpenCodeError::Protocol("response data is not a list")),
    }
}

/// Accepts only server ids that are safe as a URL path segment.
fn segment(id: &str) -> Result<&str, OpenCodeError> {
    let safe = !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
    if safe {
        Ok(id)
    } else {
        Err(OpenCodeError::Protocol(
            "server id has unexpected characters",
        ))
    }
}

async fn read_body(response: Response, limit: usize) -> Result<(Vec<u8>, bool), OpenCodeError> {
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| transport(&error))?;
        let room = limit.saturating_sub(body.len());
        if chunk.len() > room {
            body.extend_from_slice(chunk.get(..room).unwrap_or_default());
            return Ok((body, true));
        }
        body.extend_from_slice(&chunk);
    }
    Ok((body, false))
}

async fn error_status(response: Response) -> OpenCodeError {
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED {
        return OpenCodeError::Unauthorized;
    }
    let body = read_body(response, MAX_ERROR_BODY_BYTES)
        .await
        .map(|(body, _)| body)
        .unwrap_or_default();
    let parsed = serde_json::from_slice::<Value>(&body).ok();
    let field = |key: &str| {
        parsed
            .as_ref()
            .and_then(|value| str_field(value, key))
            .map(|text| sanitize(text, MAX_DETAIL_BYTES))
    };
    OpenCodeError::Status {
        status: status.as_u16(),
        tag: field("_tag").unwrap_or_default(),
        message: field("message")
            .unwrap_or_else(|| sanitize(&String::from_utf8_lossy(&body), MAX_DETAIL_BYTES)),
    }
}

fn sanitize(text: &str, max_bytes: usize) -> String {
    let mut sanitized = String::new();
    for character in text.trim().chars() {
        let character = if character.is_control() {
            ' '
        } else {
            character
        };
        if sanitized.len() + character.len_utf8() > max_bytes {
            break;
        }
        sanitized.push(character);
    }
    sanitized
}

fn transport(error: &reqwest::Error) -> OpenCodeError {
    OpenCodeError::Transport(if error.is_timeout() {
        "request timed out"
    } else if error.is_connect() {
        "connection failed"
    } else if error.is_redirect() {
        "redirects are not followed"
    } else {
        "HTTP transport error"
    })
}
