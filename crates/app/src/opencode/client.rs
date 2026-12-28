//! Authenticated HTTP calls to one OpenCode 2 server. Response bodies are
//! bounded, redirects are refused, and loopback requests bypass proxies so the
//! password never leaves the machine in plain text.

use std::time::Duration;

use futures_util::StreamExt;
use reqwest::header::ACCEPT;
use reqwest::{Method, RequestBuilder, Response, StatusCode, redirect};
use serde_json::{Value, json};

use super::{ModelSelection, OpenCodeError};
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
    /// password.
    pub(crate) async fn verify(&self) -> Result<(), OpenCodeError> {
        let info = self
            .send(self.request(Method::GET, "/api/info"), MAX_BODY_BYTES)
            .await
            .map_err(|error| match error {
                OpenCodeError::Status { status: 404, .. } | OpenCodeError::Protocol(_) => {
                    OpenCodeError::Unsupported("no OpenCode 2 server information".to_owned())
                }
                other => other,
            })?;
        let Some(version) = info
            .as_ref()
            .and_then(|info| info.get("version"))
            .and_then(Value::as_str)
        else {
            return Err(OpenCodeError::Unsupported(
                "server information has no version".to_owned(),
            ));
        };
        let major = version.trim_start_matches('v').split('.').next();
        if major == Some("2") {
            Ok(())
        } else {
            Err(OpenCodeError::Unsupported(format!(
                "version {}",
                sanitize(version, 64)
            )))
        }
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

    /// Sends a prompt, returning the inbox entry id that announces its delivery.
    pub(crate) async fn prompt(
        &self,
        id: &str,
        text: &str,
        delivery: Option<&str>,
    ) -> Result<String, OpenCodeError> {
        let path = format!("/api/session/{}/prompt", segment(id)?);
        let mut body = json!({ "text": text });
        if let Some(delivery) = delivery {
            body["delivery"] = json!(delivery);
        }
        let request = self.request(Method::POST, &path).json(&body);
        let entry = data(self.send(request, MAX_BODY_BYTES).await?)?;
        let inbox_id =
            str_field(&entry, "id").ok_or(OpenCodeError::Protocol("prompt response has no id"))?;
        Ok(inbox_id.to_owned())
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
