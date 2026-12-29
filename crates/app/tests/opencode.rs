use std::error::Error;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use app::chat_model::{OpenAiCompatChatModel, OpenAiCompatConfig};
use app::opencode::{
    McpServerConfig, McpServerStatus, OpenCodeOptions, build_server_env, validate_attachment_uri,
};
use app::runtime::{EventBatch, RuntimeConfig, RuntimeHandle, ThreadSubscription};
use app::secrets::MemorySecretStore;
use app::store::{AgentSpec, NativeSession, Store};
use core::protocol::{
    AgentId, ApprovalDecisionKind, ApprovalPromptState, Block, Capabilities, Command, Cursor,
    Event, EventPayload, ItemKind, ModelRef, ProviderInstance, ProviderInstanceId, ProviderKind,
    QuestionId, QuestionPromptState, SessionStatus, ThreadId, ToolCallId, TurnId,
    TurnTerminalStatus,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, watch};

type TestResult = Result<(), Box<dyn Error>>;

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);

const SESSION_ID: &str = "ses_mock";
const PASSWORD: &str = "OpenCode-Password-123456";

fn fail(message: &str) -> Box<dyn Error> {
    io::Error::other(message.to_owned()).into()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn run_async<F>(future: F) -> TestResult
where
    F: Future<Output = TestResult>,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(future)
}

macro_rules! async_test {
    ($name:ident, $body:block) => {
        #[test]
        fn $name() -> TestResult {
            run_async(async move $body)
        }
    };
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Result<Self, Box<dyn Error>> {
        let unique = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "echobot-opencode-test-{}-{label}-{unique}",
            std::process::id()
        ));
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn db_path(&self) -> PathBuf {
        self.path.join("echobot.sqlite")
    }

    fn workspace(&self) -> PathBuf {
        self.path.join("workspace")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.path));
    }
}

#[derive(Debug, Clone)]
struct HttpRequest {
    method: String,
    path: String,
    body: String,
    authorization: Option<String>,
}

struct MockSignals {
    prompts: watch::Receiver<u64>,
    interrupts: watch::Receiver<u64>,
    permission_replies: watch::Receiver<u64>,
    form_replies: watch::Receiver<u64>,
    form_cancels: watch::Receiver<u64>,
    session_creates: watch::Receiver<u64>,
    session_deletes: watch::Receiver<u64>,
}

struct MockConfig {
    info_status: u16,
    info_version: String,
    health_version: String,
    fail_prompts_remaining: u32,
    reject_image_name: Option<String>,
    support_fork_delete: bool,
}

impl Default for MockConfig {
    fn default() -> Self {
        Self {
            info_status: 200,
            info_version: "2.6.7".to_owned(),
            health_version: "2.6.7".to_owned(),
            fail_prompts_remaining: 0,
            reject_image_name: None,
            support_fork_delete: true,
        }
    }
}

struct MockState {
    requests: Mutex<Vec<HttpRequest>>,
    config: Mutex<MockConfig>,
    events: broadcast::Sender<Value>,
    next_event: AtomicU64,
    prompt_count: watch::Sender<u64>,
    interrupt_count: watch::Sender<u64>,
    permission_reply_count: watch::Sender<u64>,
    form_reply_count: watch::Sender<u64>,
    form_cancel_count: watch::Sender<u64>,
    session_create_count: watch::Sender<u64>,
    session_delete_count: watch::Sender<u64>,
    expected_authorization: String,
}

impl MockState {
    fn emit(&self, kind: &str, mut data: Value) {
        if data.get("sessionID").is_none() {
            data["sessionID"] = json!(SESSION_ID);
        }
        let id = format!(
            "evt_{}",
            self.next_event.fetch_add(1, Ordering::Relaxed) + 1
        );
        let event = json!({ "id": id, "type": kind, "data": data });
        let _ = self.events.send(event);
    }

    fn bump(counter: &watch::Sender<u64>) {
        counter.send_modify(|count| *count = count.saturating_add(1));
    }

    fn requests(&self) -> Vec<HttpRequest> {
        lock(&self.requests).clone()
    }
}

struct MockOpenCode {
    endpoint: String,
    state: Arc<MockState>,
    signals: MockSignals,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MockOpenCode {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockOpenCode {
    async fn start() -> Result<Self, Box<dyn Error>> {
        Self::start_with_config(MockConfig::default()).await
    }

    async fn start_with_config(config: MockConfig) -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (events, _) = broadcast::channel(256);
        let (prompt_tx, prompt_rx) = watch::channel(0);
        let (interrupt_tx, interrupt_rx) = watch::channel(0);
        let (permission_tx, permission_rx) = watch::channel(0);
        let (form_reply_tx, form_reply_rx) = watch::channel(0);
        let (form_tx, form_rx) = watch::channel(0);
        let (session_tx, session_rx) = watch::channel(0);
        let (delete_tx, delete_rx) = watch::channel(0);
        let state = Arc::new(MockState {
            requests: Mutex::new(Vec::new()),
            config: Mutex::new(config),
            events,
            next_event: AtomicU64::new(0),
            prompt_count: prompt_tx,
            interrupt_count: interrupt_tx,
            permission_reply_count: permission_tx,
            form_reply_count: form_reply_tx,
            form_cancel_count: form_tx,
            session_create_count: session_tx,
            session_delete_count: delete_tx,
            expected_authorization: format!(
                "Basic {}",
                base64(format!("opencode:{PASSWORD}").as_bytes())
            ),
        });
        let server_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let connection_state = Arc::clone(&server_state);
                tokio::spawn(async move {
                    let _ = handle_connection(stream, connection_state).await;
                });
            }
        });
        Ok(Self {
            endpoint: format!("http://{address}"),
            state,
            signals: MockSignals {
                prompts: prompt_rx,
                interrupts: interrupt_rx,
                permission_replies: permission_rx,
                form_replies: form_reply_rx,
                form_cancels: form_rx,
                session_creates: session_rx,
                session_deletes: delete_rx,
            },
            task,
        })
    }

    fn signals(&self) -> MockSignals {
        MockSignals {
            prompts: self.signals.prompts.clone(),
            interrupts: self.signals.interrupts.clone(),
            permission_replies: self.signals.permission_replies.clone(),
            form_replies: self.signals.form_replies.clone(),
            form_cancels: self.signals.form_cancels.clone(),
            session_creates: self.signals.session_creates.clone(),
            session_deletes: self.signals.session_deletes.clone(),
        }
    }

    fn emit(&self, kind: &str, data: Value) {
        self.state.emit(kind, data);
    }

    fn requests(&self) -> Vec<HttpRequest> {
        self.state.requests()
    }
}

async fn handle_connection(mut stream: TcpStream, state: Arc<MockState>) -> io::Result<()> {
    let Some(request) = read_request(&mut stream).await? else {
        return Ok(());
    };
    if request.authorization.as_deref() != Some(state.expected_authorization.as_str()) {
        return write_response(
            &mut stream,
            401,
            "application/json",
            r#"{"_tag":"UnauthorizedError","message":"Authentication required"}"#,
        )
        .await;
    }
    lock(&state.requests).push(request.clone());
    if request.method == "GET" && request.path == "/api/event" {
        return serve_events(stream, state).await;
    }
    let (status, body) = route(&request, &state);
    match body {
        Some(body) => write_response(&mut stream, status, "application/json", &body).await,
        None => write_empty_response(&mut stream, status).await,
    }
}

fn route(request: &HttpRequest, state: &MockState) -> (u16, Option<String>) {
    let raw_path = request.path.as_str();
    let path = raw_path.split('?').next().unwrap_or(raw_path);
    let method = request.method.as_str();
    if method == "GET" && path == "/api/info" {
        let cfg = lock(&state.config);
        if cfg.info_status != 200 {
            return (
                cfg.info_status,
                Some(json!({ "_tag": "NotFound", "message": "no info" }).to_string()),
            );
        }
        return (
            200,
            Some(json!({ "version": cfg.info_version, "pid": 42 }).to_string()),
        );
    }
    if method == "GET" && path == "/global/health" {
        let version = lock(&state.config).health_version.clone();
        return (
            200,
            Some(json!({ "healthy": true, "version": version }).to_string()),
        );
    }
    if method == "POST" && path == "/api/session/ses_mock/prompt" {
        let mut cfg = lock(&state.config);
        if cfg.fail_prompts_remaining > 0 {
            cfg.fail_prompts_remaining -= 1;
            return (
                503,
                Some(json!({ "_tag": "ServiceUnavailable", "message": "try again" }).to_string()),
            );
        }
        if let Some(bad_name) = cfg.reject_image_name.clone()
            && request.body.contains(&bad_name)
        {
            return (
                400,
                Some(
                    json!({
                        "_tag": "InvalidRequestError",
                        "message": format!("Image could not be decoded: {bad_name}")
                    })
                    .to_string(),
                ),
            );
        }
        drop(cfg);
        state.prompt_count.send_modify(|count| {
            *count = count.saturating_add(1);
        });
        let next = *state.prompt_count.borrow();
        return (
            200,
            Some(
                json!({
                    "data": {
                        "id": format!("msg_inbox_{next}"),
                        "sessionID": SESSION_ID,
                        "time": { "created": 1 },
                        "type": "user",
                        "payload": { "text": "prompt" },
                        "delivery": "steer"
                    }
                })
                .to_string(),
            ),
        );
    }
    if method == "POST" && path == "/api/session/ses_mock/fork" {
        let supported = lock(&state.config).support_fork_delete;
        if !supported {
            return (
                404,
                Some(json!({ "_tag": "NotFound", "message": "not found" }).to_string()),
            );
        }
        return (
            200,
            Some(json!({ "data": { "id": "ses_forked" } }).to_string()),
        );
    }
    if method == "DELETE" && (path == "/api/session/ses_mock" || path == "/api/session/ses_forked")
    {
        let supported = lock(&state.config).support_fork_delete;
        if !supported {
            return (
                404,
                Some(json!({ "_tag": "NotFound", "message": "not found" }).to_string()),
            );
        }
        MockState::bump(&state.session_delete_count);
        return (204, None);
    }
    let response = match (method, path) {
        ("GET", "/api/model") => Some(
            json!({
                "location": { "directory": "/tmp" },
                "data": [{
                    "id": "mock-model",
                    "modelID": "mock-model",
                    "providerID": "opencode",
                    "type": "chat",
                    "name": "Mock Model",
                    "family": "mock",
                    "status": "active",
                    "enabled": true,
                    "variants": [{ "id": "high" }, { "id": "low" }],
                    "experimental": { "defaultVariant": "high" },
                    "cost": [{ "input": 0.0, "output": 0.0, "cache": { "read": 0.0, "write": 0.0 } }],
                    "capabilities": { "tools": true, "input": ["text", "image"], "output": ["text"] },
                    "limit": { "context": 128000, "input": 120000, "output": 8192 },
                    "headers": { "Authorization": "Bearer secret-do-not-read" }
                }]
            })
            .to_string(),
        ),
        ("GET", "/api/model/default") => Some(
            json!({
                "location": { "directory": "/tmp" },
                "data": { "providerID": "opencode", "id": "mock-model" }
            })
            .to_string(),
        ),
        ("GET", "/api/provider") => Some(
            json!({
                "location": { "directory": "/tmp" },
                "data": [{
                    "id": "opencode",
                    "name": "OpenCode Zen",
                    "activation": "enabled",
                    "integrationID": "opencode"
                }]
            })
            .to_string(),
        ),
        ("GET", "/api/experimental/usage/limits") => Some(
            json!({
                "location": { "directory": "/tmp" },
                "data": {
                    "workspace": {
                        "id": "ws_1",
                        "name": "Local WS",
                        "usageURL": "https://opencode.ai/usage"
                    },
                    "go": {
                        "rolling": { "percent": 12.5, "limited": false, "resetsAt": 1900000000000.0 },
                        "weekly": { "percent": 40.0, "limited": false, "resetsAt": 1900000000000.0 },
                        "monthly": { "percent": 55.0, "limited": false, "resetsAt": 1900000000000.0 }
                    },
                    "budgets": [{
                        "id": "b1",
                        "limit": 50.0,
                        "spent": 10.0,
                        "scope": "combined",
                        "per": "set",
                        "coverage": "models",
                        "models": [{ "providerID": "opencode", "modelID": "mock-model", "name": "Mock" }],
                        "shared": true,
                        "resetsAt": 1900000000000.0
                    }]
                }
            })
            .to_string(),
        ),
        ("GET", "/api/mcp") => Some(
            json!({
                "location": { "directory": "/workspace/mock" },
                "data": [{
                    "name": "orch",
                    "status": { "status": "connected" },
                    "title": "Orchestration"
                }]
            })
            .to_string(),
        ),
        ("PUT" | "DELETE", p) if p.starts_with("/api/experimental/mcp/") => None,
        ("POST", p)
            if p.starts_with("/api/experimental/mcp/")
                && (p.ends_with("/connect") || p.ends_with("/disconnect")) =>
        {
            None
        }
        ("POST", "/api/session") => {
            MockState::bump(&state.session_create_count);
            Some(
                json!({
                    "data": {
                        "id": SESSION_ID,
                        "projectID": "global",
                        "model": { "id": "mock-model", "providerID": "opencode" },
                        "cost": 0,
                        "tokens": { "input": 0, "output": 0, "reasoning": 0, "cache": { "read": 0, "write": 0 } },
                        "time": { "created": 1, "updated": 1 },
                        "location": { "directory": "/tmp" }
                    }
                })
                .to_string(),
            )
        }
        ("GET", "/api/session/active") => Some(json!({ "data": {} }).to_string()),
        ("GET", "/api/session/ses_mock") => Some(
            json!({
                "data": {
                    "id": SESSION_ID,
                    "model": { "id": "mock-model", "providerID": "opencode" },
                    "cost": 0,
                    "tokens": { "input": 0, "output": 0, "reasoning": 0, "cache": { "read": 0, "write": 0 } },
                    "time": { "created": 1, "updated": 1 },
                    "location": { "directory": "/tmp" }
                }
            })
            .to_string(),
        ),
        ("PATCH", "/api/session/ses_mock") => None,
        ("POST", "/api/session/ses_mock/model") => None,
        ("PUT" | "DELETE", "/api/experimental/session/ses_mock/instructions/entries/echobot") => None,
        ("GET", "/api/session/ses_mock/inbox") => Some(json!({ "data": [] }).to_string()),
        ("POST", "/api/session/ses_mock/interrupt") => {
            MockState::bump(&state.interrupt_count);
            Some(json!({ "interrupted": true }).to_string())
        }
        ("POST", "/api/session/ses_mock/revert/stage") => Some(
            json!({ "data": { "messageID": "msg_a1" } }).to_string(),
        ),
        ("POST", "/api/session/ses_mock/revert/commit") => None,
        ("DELETE", "/api/session/ses_mock/revert") => None,
        ("GET", "/api/session/ses_mock/message") => Some(
            json!({
                "data": [{ "id": "msg_a1", "role": "assistant" }],
                "cursor": { "previous": null, "next": "cur_2" }
            })
            .to_string(),
        ),
        ("POST", path) if path.starts_with("/api/session/ses_mock/permission/") => {
            MockState::bump(&state.permission_reply_count);
            None
        }
        ("POST", path)
            if path.starts_with("/api/session/ses_mock/form/") && path.ends_with("/reply") =>
        {
            MockState::bump(&state.form_reply_count);
            None
        }
        ("DELETE", path) if path.starts_with("/api/session/ses_mock/form/") => {
            MockState::bump(&state.form_cancel_count);
            None
        }
        _ => Some(json!({ "_tag": "NotFound", "message": "not found" }).to_string()),
    };
    let status = if body_is_error(&response, method, path) {
        404
    } else if response.is_some() {
        200
    } else {
        204
    };
    (status, response)
}

fn body_is_error(body: &Option<String>, _method: &str, _path: &str) -> bool {
    body.as_deref()
        .is_some_and(|text| text.contains("\"_tag\":\"NotFound\""))
}

async fn serve_events(mut stream: TcpStream, state: Arc<MockState>) -> io::Result<()> {
    let mut receiver = state.events.subscribe();
    stream
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
        )
        .await?;
    let connected = json!({ "id": "evt_connected", "type": "server.connected", "data": {} });
    stream
        .write_all(format!("data: {connected}\n\n").as_bytes())
        .await?;
    stream.flush().await?;
    loop {
        match receiver.recv().await {
            Ok(event) => {
                let line = format!("data: {event}\n\n");
                if stream.write_all(line.as_bytes()).await.is_err() {
                    return Ok(());
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return Ok(()),
        }
    }
}

async fn write_response(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &str,
) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        401 => "Unauthorized",
        404 => "Not Found",
        _ => "Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

async fn write_empty_response(stream: &mut TcpStream, status: u16) -> io::Result<()> {
    let reason = if status == 204 { "No Content" } else { "OK" };
    let response =
        format!("HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

async fn read_request(stream: &mut TcpStream) -> io::Result<Option<HttpRequest>> {
    let mut buffer = Vec::new();
    let header_end = loop {
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
        if buffer.len() > 64 * 1024 {
            return Err(io::Error::other("request headers too large"));
        }
        let mut chunk = [0_u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let header_text = String::from_utf8_lossy(&buffer[..header_end]);
    let mut lines = header_text.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| io::Error::other("missing request line"))?;
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| io::Error::other("missing method"))?
        .to_owned();
    let path = parts
        .next()
        .ok_or_else(|| io::Error::other("missing path"))?
        .to_owned();
    let mut content_length = 0_usize;
    let mut authorization = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("content-length") {
            content_length = value.trim().parse().unwrap_or_default();
        } else if name.eq_ignore_ascii_case("authorization") {
            authorization = Some(value.trim().to_owned());
        }
    }
    let body_start = header_end + 4;
    while buffer.len() < body_start.saturating_add(content_length) {
        let mut chunk = [0_u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body_end = body_start.saturating_add(content_length).min(buffer.len());
    let body = String::from_utf8_lossy(&buffer[body_start..body_end]).into_owned();
    Ok(Some(HttpRequest {
        method,
        path,
        body,
        authorization,
    }))
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::new();
    for chunk in bytes.chunks(3) {
        let first = chunk.first().copied().unwrap_or_default();
        let second = chunk.get(1).copied().unwrap_or_default();
        let third = chunk.get(2).copied().unwrap_or_default();
        output.push(char::from(ALPHABET[usize::from(first >> 2)]));
        output.push(char::from(
            ALPHABET[usize::from((first & 0b11) << 4 | (second >> 4))],
        ));
        if chunk.len() > 1 {
            output.push(char::from(
                ALPHABET[usize::from((second & 0b1111) << 2 | (third >> 6))],
            ));
        } else {
            output.push('=');
        }
        if chunk.len() > 2 {
            output.push(char::from(ALPHABET[usize::from(third & 0b11_1111)]));
        } else {
            output.push('=');
        }
    }
    output
}

async fn wait_count(receiver: &mut watch::Receiver<u64>, target: u64, label: &str) -> TestResult {
    let wait = receiver.wait_for(|count| *count >= target);
    let outcome = tokio::time::timeout(Duration::from_secs(5), wait).await;
    match outcome {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(_)) => Err(fail(&format!(
            "{label} signal closed before reaching {target}"
        ))),
        Err(_) => Err(fail(&format!("timed out waiting for {label} {target}"))),
    }
}

async fn collect_until_terminal(
    subscription: &mut ThreadSubscription,
    turn_id: &TurnId,
    timeout: Duration,
) -> Result<Vec<Event>, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut events = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(fail("timed out collecting OpenCode turn events"));
        }
        let batch: EventBatch = match tokio::time::timeout(remaining, subscription.recv()).await {
            Ok(Some(batch)) => batch,
            Ok(None) => return Err(fail("subscription closed while collecting turn")),
            Err(_) => return Err(fail("timed out waiting for OpenCode event batch")),
        };
        let mut done = false;
        for event in batch.events {
            if matches!(
                &event.payload,
                EventPayload::TurnCompleted { turn_id: completed, .. } if completed == turn_id
            ) {
                done = true;
            }
            events.push(event);
        }
        if done {
            return Ok(events);
        }
    }
}

async fn collect_until_approval(
    subscription: &mut ThreadSubscription,
    turn_id: &TurnId,
    timeout: Duration,
) -> Result<(Vec<Event>, ToolCallId), Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut events = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(fail("timed out waiting for approval request"));
        }
        let batch: EventBatch = match tokio::time::timeout(remaining, subscription.recv()).await {
            Ok(Some(batch)) => batch,
            Ok(None) => return Err(fail("subscription closed while waiting for approval")),
            Err(_) => return Err(fail("timed out waiting for approval batch")),
        };
        for event in batch.events {
            let tool_call_id = match &event.payload {
                EventPayload::ApprovalRequested {
                    turn_id: requested,
                    tool_call_id,
                    ..
                } if requested == turn_id => Some(tool_call_id.clone()),
                _ => None,
            };
            events.push(event);
            if let Some(tool_call_id) = tool_call_id {
                return Ok((events, tool_call_id));
            }
        }
    }
}

async fn collect_until_question(
    subscription: &mut ThreadSubscription,
    turn_id: &TurnId,
    timeout: Duration,
) -> Result<(Vec<Event>, QuestionId), Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut events = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(fail("timed out waiting for question request"));
        }
        let batch: EventBatch = match tokio::time::timeout(remaining, subscription.recv()).await {
            Ok(Some(batch)) => batch,
            Ok(None) => return Err(fail("subscription closed while waiting for question")),
            Err(_) => return Err(fail("timed out waiting for question batch")),
        };
        for event in batch.events {
            let question_id = match &event.payload {
                EventPayload::QuestionRequested {
                    turn_id: requested,
                    question_id,
                    ..
                } if requested == turn_id => Some(question_id.clone()),
                _ => None,
            };
            events.push(event);
            if let Some(question_id) = question_id {
                return Ok((events, question_id));
            }
        }
    }
}

fn assistant_text(blocks: &[Block]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            Block::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn session_capabilities() -> Capabilities {
    Capabilities::opencode_default()
}

fn setup_runtime(
    store: Store,
    secrets: Arc<MemorySecretStore>,
) -> Result<RuntimeHandle, Box<dyn Error>> {
    let chat_model = OpenAiCompatChatModel::new(OpenAiCompatConfig::default())?;
    Ok(RuntimeHandle::with_opencode_options(
        store,
        secrets,
        Arc::new(chat_model),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
        OpenCodeOptions::default(),
    ))
}

async fn seed_provider(
    runtime: &RuntimeHandle,
    mock: &MockOpenCode,
) -> Result<(AgentId, ThreadId, ModelRef), Box<dyn Error>> {
    let provider_id = ProviderInstanceId::new("opencode");
    runtime.upsert_provider(&ProviderInstance {
        id: provider_id.clone(),
        kind: ProviderKind::OpenCode,
        display_name: "OpenCode".to_owned(),
        endpoint: Some(mock.endpoint.clone()),
    })?;
    runtime.set_provider_secret(&provider_id, PASSWORD)?;
    let agent_id = AgentId::new("agent-open");
    runtime.create_agent(
        &agent_id,
        &AgentSpec {
            name: "OpenCode Agent".to_owned(),
            workspace_root: "/workspace/mock".to_owned(),
            instructions: "Be precise.".to_owned(),
            default_provider_id: Some(provider_id.clone()),
            default_model_id: Some("opencode/mock-model".to_owned()),
        },
    )?;
    let thread_id = ThreadId::new("thread-open");
    let model = ModelRef::new(provider_id, "opencode/mock-model");
    runtime.create_thread(&thread_id, &agent_id, "OpenCode thread", &model)?;
    let _ = session_capabilities();
    Ok((agent_id, thread_id, model))
}

fn assert_export_has_no_password(runtime: &RuntimeHandle, thread_id: &ThreadId) -> TestResult {
    let export = runtime.export_thread(thread_id)?;
    let text = serde_json::to_string(&export)?;
    if text.contains(PASSWORD) {
        return Err(fail("provider password leaked into exported thread"));
    }
    Ok(())
}

async_test!(opencode_models_session_reuse_resume_and_redaction, {
    let temp = TempDir::new("simple")?;
    let workspace = temp.workspace();
    std::fs::create_dir_all(&workspace)?;
    let mock = MockOpenCode::start().await?;
    let db_path = temp.db_path();
    let secrets = Arc::new(MemorySecretStore::new());
    let runtime = setup_runtime(Store::open(&db_path)?, Arc::clone(&secrets))?;
    let (_, thread_id, model) = seed_provider(&runtime, &mock).await?;
    let mut mock_signals = mock.signals();

    let models = runtime.list_models(&model.provider).await?;
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "opencode/mock-model");
    assert_eq!(models[0].display_name.as_deref(), Some("Mock Model"));

    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_one = TurnId::new("turn-open-1");
    runtime
        .start_turn(
            &thread_id,
            turn_one.clone(),
            vec![Block::Text {
                text: "Hello OpenCode".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut mock_signals.prompts, 1, "prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({
            "inboxID": "msg_inbox_1",
            "item": { "type": "user", "payload": { "text": "Hello OpenCode" }, "delivery": "steer" }
        }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_1" }),
    );
    mock.emit(
        "session.reasoning.started",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0 }),
    );
    mock.emit(
        "session.reasoning.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "Checking." }),
    );
    mock.emit(
        "session.reasoning.ended",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "text": "Checking." }),
    );
    mock.emit(
        "session.text.started",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0 }),
    );
    mock.emit(
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "Hello " }),
    );
    mock.emit(
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "secret OpenCode-Pass" }),
    );
    mock.emit(
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "word-123456 " }),
    );
    mock.emit(
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "from OpenCode." }),
    );
    mock.emit(
        "session.text.ended",
        json!({
            "assistantMessageID": "msg_a1",
            "ordinal": 0,
            "text": format!("Hello secret {PASSWORD} from OpenCode.")
        }),
    );
    mock.emit(
        "session.step.ended",
        json!({
            "assistantMessageID": "msg_a1",
            "finish": "stop",
            "rawFinish": "stop",
            "cost": 0,
            "tokens": { "input": 10, "output": 4, "reasoning": 2, "cache": { "read": 3, "write": 1 } }
        }),
    );
    mock.emit("session.execution.succeeded", json!({}));

    let events =
        collect_until_terminal(&mut subscription, &turn_one, Duration::from_secs(5)).await?;
    let completed = events.iter().find_map(|event| match &event.payload {
        EventPayload::TurnCompleted {
            turn_id,
            status,
            usage,
            ..
        } if turn_id == &turn_one => Some((*status, *usage)),
        _ => None,
    });
    let Some((status, usage)) = completed else {
        return Err(fail("missing turn completion"));
    };
    assert_eq!(status, TurnTerminalStatus::Completed);
    assert_eq!(usage.input_tokens, 14);
    assert_eq!(usage.output_tokens, 6);
    let export = runtime.export_thread(&thread_id)?;
    let session = export
        .snapshot
        .ok_or_else(|| fail("missing snapshot"))?
        .session;
    assert_eq!(session.status, SessionStatus::Idle);
    let assistant = session.turns[0]
        .items
        .iter()
        .find(|item| item.kind == ItemKind::AssistantMessage)
        .ok_or_else(|| fail("missing assistant item"))?;
    assert_eq!(
        assistant_text(&assistant.blocks),
        "Hello secret [REDACTED] from OpenCode."
    );
    assert!(
        session.turns[0]
            .items
            .iter()
            .any(|item| item.kind == ItemKind::Thinking)
    );
    assert_eq!(
        runtime
            .get_provider(&model.provider)?
            .ok_or_else(|| fail("missing provider"))?
            .instance
            .kind,
        ProviderKind::OpenCode
    );
    assert_eq!(
        *mock_signals.session_creates.borrow(),
        1,
        "first turn creates one native session"
    );
    let stored = Store::open(&db_path)?
        .native_session(&thread_id, &model.provider)?
        .ok_or_else(|| fail("missing persisted native session"))?;
    assert_eq!(
        stored,
        NativeSession {
            session_id: SESSION_ID.to_owned(),
            workspace_root: "/workspace/mock".to_owned(),
            parent_session_id: None,
            last_message_id: Some("msg_a1".to_owned()),
            mcp_servers: Vec::new(),
            server_version: Some("2.6.7".to_owned()),
        }
    );
    let requests = mock.requests();
    assert!(
        requests
            .iter()
            .any(|request| request.method == "POST" && request.path == "/api/session")
    );
    let prompt_bodies: Vec<&str> = requests
        .iter()
        .filter(|request| request.path == "/api/session/ses_mock/prompt")
        .map(|request| request.body.as_str())
        .collect();
    assert_eq!(prompt_bodies.len(), 1);
    assert!(prompt_bodies[0].contains("Hello OpenCode"));
    assert_export_has_no_password(&runtime, &thread_id)?;

    runtime.shutdown().await?;

    let runtime_two = setup_runtime(Store::open(&db_path)?, Arc::clone(&secrets))?;
    let (_, mut subscription_two) = runtime_two.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_two = TurnId::new("turn-open-2");
    runtime_two
        .start_turn(
            &thread_id,
            turn_two.clone(),
            vec![Block::Text {
                text: "Second turn".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut mock_signals.prompts, 2, "prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({
            "inboxID": "msg_inbox_2",
            "item": { "type": "user", "payload": { "text": "Second turn" }, "delivery": "steer" }
        }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_2" }),
    );
    mock.emit(
        "session.text.ended",
        json!({ "assistantMessageID": "msg_a2", "ordinal": 0, "text": "Second reply." }),
    );
    mock.emit(
        "session.step.ended",
        json!({
            "assistantMessageID": "msg_a2",
            "finish": "stop",
            "rawFinish": "stop",
            "cost": 0,
            "tokens": { "input": 5, "output": 2, "reasoning": 0, "cache": { "read": 0, "write": 0 } }
        }),
    );
    mock.emit("session.execution.succeeded", json!({}));
    let events_two =
        collect_until_terminal(&mut subscription_two, &turn_two, Duration::from_secs(5)).await?;
    assert!(events_two.iter().any(|event| matches!(
        &event.payload,
        EventPayload::TurnCompleted { turn_id, status: TurnTerminalStatus::Completed, .. }
            if turn_id == &turn_two
    )));
    assert_eq!(
        *mock_signals.session_creates.borrow(),
        1,
        "restart must reuse the persisted native session"
    );
    runtime_two.shutdown().await?;
    Ok(())
});

async_test!(opencode_tool_approval_and_form_cancel_flow, {
    let mock = MockOpenCode::start().await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let runtime = setup_runtime(Store::open_in_memory()?, Arc::clone(&secrets))?;
    let (_, thread_id, _) = seed_provider(&runtime, &mock).await?;
    let mut signals = mock.signals();
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_id = TurnId::new("turn-tools");
    runtime
        .start_turn(
            &thread_id,
            turn_id.clone(),
            vec![Block::Text {
                text: "Run echo".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut signals.prompts, 1, "prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({
            "inboxID": "msg_inbox_1",
            "item": { "type": "user", "payload": { "text": "Run echo" }, "delivery": "steer" }
        }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_1" }),
    );
    mock.emit(
        "session.tool.input.started",
        json!({
            "assistantMessageID": "msg_a1",
            "id": "call_1",
            "name": "shell"
        }),
    );
    mock.emit(
        "session.tool.input.ended",
        json!({
            "assistantMessageID": "msg_a1",
            "id": "call_1",
            "text": "{\"command\":\"echo FIRST\"}"
        }),
    );
    mock.emit(
        "session.tool.called",
        json!({
            "assistantMessageID": "msg_a1",
            "id": "call_1",
            "input": { "command": "echo FIRST" },
            "executed": false
        }),
    );
    mock.emit(
        "permission.asked",
        json!({
            "id": "per_1",
            "action": "shell",
            "resources": ["echo FIRST"],
            "save": ["echo *"],
            "source": { "type": "tool", "messageID": "msg_a1", "id": "call_1" }
        }),
    );
    let (events, tool_call_id) =
        collect_until_approval(&mut subscription, &turn_id, Duration::from_secs(5)).await?;
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ApprovalRequested { tool_name, .. } if tool_name == "shell"
    )));
    let resume = runtime.resume_thread(&thread_id, Cursor::ZERO)?;
    assert!(
        resume
            .events
            .iter()
            .any(|event| matches!(&event.payload, EventPayload::ApprovalRequested { .. }))
    );
    runtime
        .send_command(Command::RespondApproval {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            tool_call_id: tool_call_id.clone(),
            decision: ApprovalDecisionKind::AcceptOnce,
        })
        .await?;
    wait_count(&mut signals.permission_replies, 1, "permission reply").await?;
    let reply = mock
        .requests()
        .into_iter()
        .find(|request| request.path == "/api/session/ses_mock/permission/per_1/reply")
        .ok_or_else(|| fail("missing permission reply request"))?;
    let reply_json: Value = serde_json::from_str(&reply.body)?;
    assert_eq!(reply_json["decision"], "once");

    mock.emit(
        "permission.replied",
        json!({ "requestID": "per_1", "reply": "once" }),
    );
    mock.emit(
        "session.tool.success",
        json!({
            "assistantMessageID": "msg_a1",
            "id": "call_1",
            "content": [{ "type": "text", "text": "FIRST\n" }],
            "executed": false
        }),
    );
    mock.emit(
        "session.tool.input.started",
        json!({
            "assistantMessageID": "msg_a1",
            "id": "call_2",
            "name": "shell"
        }),
    );
    mock.emit(
        "session.tool.called",
        json!({
            "assistantMessageID": "msg_a1",
            "id": "call_2",
            "input": { "command": "rm -rf /tmp/nope" },
            "executed": false
        }),
    );
    mock.emit(
        "permission.asked",
        json!({
            "id": "per_2",
            "action": "shell",
            "resources": ["rm -rf /tmp/nope"],
            "source": { "type": "tool", "messageID": "msg_a1", "id": "call_2" }
        }),
    );
    let (_events_two, tool_call_two) =
        collect_until_approval(&mut subscription, &turn_id, Duration::from_secs(5)).await?;
    runtime
        .send_command(Command::RespondApproval {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            tool_call_id: tool_call_two,
            decision: ApprovalDecisionKind::Decline,
        })
        .await?;
    wait_count(
        &mut signals.permission_replies,
        2,
        "second permission reply",
    )
    .await?;
    let reply_two = mock
        .requests()
        .into_iter()
        .find(|request| request.path == "/api/session/ses_mock/permission/per_2/reply")
        .ok_or_else(|| fail("missing second permission reply request"))?;
    let reply_two_json: Value = serde_json::from_str(&reply_two.body)?;
    assert_eq!(reply_two_json["decision"], "reject");
    assert!(
        reply_two_json
            .get("message")
            .and_then(Value::as_str)
            .is_some()
    );
    mock.emit(
        "permission.replied",
        json!({ "requestID": "per_2", "reply": "reject" }),
    );
    mock.emit(
        "session.tool.failed",
        json!({
            "assistantMessageID": "msg_a1",
            "id": "call_2",
            "error": { "type": "tool.execution", "message": "The user declined this request." },
            "executed": false
        }),
    );
    mock.emit(
        "form.created",
        json!({
            "form": {
                "id": "frm_1",
                "sessionID": SESSION_ID,
                "title": "Questions",
                "fields": [{
                    "key": "q0",
                    "title": "Choice",
                    "description": "Pick a color",
                    "type": "string"
                }]
            }
        }),
    );
    let (_q_events, question_id) =
        collect_until_question(&mut subscription, &turn_id, Duration::from_secs(5)).await?;
    let mut answer = BTreeMap::new();
    answer.insert("q0".to_owned(), json!("blue"));
    runtime
        .send_command(Command::RespondQuestion {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            question_id,
            answer: Some(answer),
        })
        .await?;
    wait_count(&mut signals.form_replies, 1, "form reply").await?;
    let form_reply = mock
        .requests()
        .into_iter()
        .find(|request| {
            request.method == "POST" && request.path == "/api/session/ses_mock/form/frm_1/reply"
        })
        .ok_or_else(|| fail("missing form reply request"))?;
    let form_reply_json: Value = serde_json::from_str(&form_reply.body)?;
    assert_eq!(form_reply_json, json!({ "answer": { "q0": "blue" } }));
    mock.emit(
        "form.replied",
        json!({ "id": "frm_1", "sessionID": SESSION_ID, "answer": { "q0": "blue" } }),
    );
    mock.emit(
        "session.step.ended",
        json!({
            "assistantMessageID": "msg_a1",
            "finish": "tool-calls",
            "rawFinish": "tool_calls",
            "cost": 0,
            "tokens": { "input": 20, "output": 5, "reasoning": 0, "cache": { "read": 0, "write": 0 } }
        }),
    );
    mock.emit("session.execution.succeeded", json!({}));
    let events_all =
        collect_until_terminal(&mut subscription, &turn_id, Duration::from_secs(5)).await?;
    assert!(events_all.iter().any(|event| matches!(
        &event.payload,
        EventPayload::TurnCompleted { turn_id: completed, status: TurnTerminalStatus::Completed, .. }
            if completed == &turn_id
    )));
    let export = runtime.export_thread(&thread_id)?;
    let session = export
        .snapshot
        .ok_or_else(|| fail("missing snapshot"))?
        .session;
    let states: Vec<ApprovalPromptState> = session
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .flat_map(|item| &item.blocks)
        .filter_map(|block| match block {
            Block::ApprovalPrompt { state, .. } => Some(*state),
            _ => None,
        })
        .collect();
    assert_eq!(
        states,
        vec![
            ApprovalPromptState::AcceptedOnce,
            ApprovalPromptState::Declined
        ]
    );
    let tool_results: Vec<(bool, String)> = session
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .flat_map(|item| &item.blocks)
        .filter_map(|block| match block {
            Block::ToolResult {
                is_error, output, ..
            } => Some((*is_error, output.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(tool_results.len(), 2);
    assert!(!tool_results[0].0);
    assert!(tool_results[0].1.contains("FIRST"));
    assert!(tool_results[1].0);
    let question_state = session
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .flat_map(|item| &item.blocks)
        .find_map(|block| match block {
            Block::QuestionPrompt {
                state, answer_json, ..
            } => Some((*state, answer_json.clone())),
            _ => None,
        });
    assert_eq!(
        question_state,
        Some((
            QuestionPromptState::Answered,
            Some(r#"{"q0":"blue"}"#.to_owned())
        ))
    );
    runtime.shutdown().await?;
    Ok(())
});

async_test!(opencode_steer_and_interrupt_control_the_running_turn, {
    let mock = MockOpenCode::start().await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let runtime = setup_runtime(Store::open_in_memory()?, Arc::clone(&secrets))?;
    let (_, thread_id, _) = seed_provider(&runtime, &mock).await?;
    let mut signals = mock.signals();
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;

    let turn_one = TurnId::new("turn-steer");
    runtime
        .start_turn(
            &thread_id,
            turn_one.clone(),
            vec![Block::Text {
                text: "Start".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut signals.prompts, 1, "prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({
            "inboxID": "msg_inbox_1",
            "item": { "type": "user", "payload": { "text": "Start" }, "delivery": "steer" }
        }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_1" }),
    );
    mock.emit(
        "session.text.started",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0 }),
    );
    mock.emit(
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "Working..." }),
    );
    runtime
        .send_command(Command::SteerTurn {
            thread_id: thread_id.clone(),
            turn_id: turn_one.clone(),
            prompt: "Focus on tests".to_owned(),
        })
        .await?;
    wait_count(&mut signals.prompts, 2, "steer prompt").await?;
    let steer_request = mock
        .requests()
        .into_iter()
        .filter(|request| request.path == "/api/session/ses_mock/prompt")
        .nth(1)
        .ok_or_else(|| fail("missing steer prompt request"))?;
    let steer_json: Value = serde_json::from_str(&steer_request.body)?;
    assert_eq!(steer_json["delivery"], "steer");
    assert_eq!(steer_json["text"], "Focus on tests");
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_2" }),
    );
    mock.emit(
        "session.text.ended",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "text": "Working... focused." }),
    );
    mock.emit(
        "session.step.ended",
        json!({
            "assistantMessageID": "msg_a1",
            "finish": "stop",
            "rawFinish": "stop",
            "cost": 0,
            "tokens": { "input": 8, "output": 2, "reasoning": 0, "cache": { "read": 0, "write": 0 } }
        }),
    );
    mock.emit("session.execution.succeeded", json!({}));
    let events_one =
        collect_until_terminal(&mut subscription, &turn_one, Duration::from_secs(5)).await?;
    assert!(events_one.iter().any(|event| matches!(
        &event.payload,
        EventPayload::TurnSteered { text, .. } if text == "Focus on tests"
    )));

    let turn_two = TurnId::new("turn-interrupt");
    runtime
        .start_turn(
            &thread_id,
            turn_two.clone(),
            vec![Block::Text {
                text: "Wait".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut signals.prompts, 3, "third prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({
            "inboxID": "msg_inbox_3",
            "item": { "type": "user", "payload": { "text": "Wait" }, "delivery": "steer" }
        }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_3" }),
    );
    mock.emit(
        "session.text.started",
        json!({ "assistantMessageID": "msg_a2", "ordinal": 0 }),
    );
    mock.emit(
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a2", "ordinal": 0, "delta": "Still running" }),
    );
    let interrupt_runtime = runtime.clone();
    let interrupt_thread = thread_id.clone();
    let interrupt_turn = turn_two.clone();
    let interrupt_task = tokio::spawn(async move {
        interrupt_runtime
            .send_command(Command::InterruptTurn {
                thread_id: interrupt_thread,
                turn_id: interrupt_turn,
            })
            .await
    });
    wait_count(&mut signals.interrupts, 1, "interrupt request").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit("session.execution.interrupted", json!({ "reason": "user" }));
    interrupt_task.await??;
    let events_two =
        collect_until_terminal(&mut subscription, &turn_two, Duration::from_secs(5)).await?;
    assert!(events_two.iter().any(|event| matches!(
        &event.payload,
        EventPayload::TurnCompleted { turn_id, status: TurnTerminalStatus::Interrupted, .. }
            if turn_id == &turn_two
    )));
    runtime.shutdown().await?;
    Ok(())
});

#[cfg(unix)]
#[test]
fn opencode_embedded_server_lifecycle_and_shutdown() -> TestResult {
    use std::os::unix::fs::PermissionsExt as _;

    run_async(async {
        let temp = TempDir::new("embedded")?;
        let script = temp.path.join("fake-opencode");
        let metadata = temp.path.join("metadata.json");
        let script_text = r#"#!/usr/bin/env python3
import base64, http.server, json, os, sys

METADATA_PATH = __METADATA_PATH__
args = sys.argv[1:]
if args == ["--version"]:
    print("opencode v2.6.7", flush=True)
    sys.exit(0)
password = os.environ.get("OPENCODE_PASSWORD", "")
metadata = {
    "args": args,
    "password": password,
    "legacy": os.environ.get("OPENCODE_SERVER_PASSWORD"),
    "pid": os.getpid(),
}
with open(METADATA_PATH, "w") as handle:
    json.dump(metadata, handle)
expected = "Basic " + base64.b64encode(("opencode:" + password).encode()).decode()

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.headers.get("Authorization") != expected:
            self.reply(401, {"_tag": "UnauthorizedError", "message": "Authentication required"})
        elif self.path == "/api/info":
            self.reply(200, {"version": "2.6.7"})
        elif self.path == "/api/model":
            self.reply(200, {
                "location": {"directory": "/tmp"},
                "data": [{
                    "id": "embedded-model",
                    "providerID": "opencode",
                    "type": "chat",
                    "name": "Embedded Model",
                    "enabled": True,
                }],
            })
        else:
            self.send_response(404)
            self.end_headers()

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
print(f"server listening on http://127.0.0.1:{server.server_address[1]}", flush=True)
server.serve_forever()
"#
        .replace(
            "__METADATA_PATH__",
            &json!(metadata.to_string_lossy()).to_string(),
        );
        std::fs::write(&script, script_text)?;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))?;
        let runtime = RuntimeHandle::with_opencode_options(
            Store::open_in_memory()?,
            Arc::new(MemorySecretStore::new()),
            Arc::new(OpenAiCompatChatModel::new(OpenAiCompatConfig::default())?),
            RuntimeConfig::new(),
            OpenCodeOptions {
                binary: Some(script),
                ..OpenCodeOptions::default()
            },
        );
        let provider_id = ProviderInstanceId::new("local-opencode");
        runtime.upsert_provider(&ProviderInstance {
            id: provider_id.clone(),
            kind: ProviderKind::OpenCode,
            display_name: "Local OpenCode".to_owned(),
            endpoint: None,
        })?;
        let models = runtime.list_models(&provider_id).await?;
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "opencode/embedded-model");
        let recorded: Value = serde_json::from_slice(&std::fs::read(&metadata)?)?;
        let args = recorded["args"]
            .as_array()
            .ok_or_else(|| fail("missing recorded args"))?
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        assert_eq!(args, ["serve", "--hostname=127.0.0.1", "--port=0"]);
        let password = recorded["password"]
            .as_str()
            .ok_or_else(|| fail("missing generated password"))?;
        assert_eq!(password.len(), 64);
        assert!(password.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert!(recorded["legacy"].is_null());
        let pid = recorded["pid"]
            .as_i64()
            .and_then(|pid| i32::try_from(pid).ok())
            .and_then(rustix::process::Pid::from_raw)
            .ok_or_else(|| fail("missing recorded pid"))?;
        runtime.shutdown().await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while rustix::process::test_kill_process(pid).is_ok()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            rustix::process::test_kill_process(pid).is_err(),
            "embedded server still runs after runtime shutdown"
        );
        Ok(())
    })
}

async_test!(opencode_mcp_registration_and_permission_rules, {
    let mock = MockOpenCode::start().await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let chat_model = OpenAiCompatChatModel::new(OpenAiCompatConfig::default())?;
    let runtime = RuntimeHandle::with_opencode_options(
        Store::open_in_memory()?,
        secrets,
        Arc::new(chat_model),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
        OpenCodeOptions {
            mcp_servers: vec![(
                "orch".to_owned(),
                McpServerConfig::Remote {
                    url: "http://127.0.0.1:4321/mcp".to_owned(),
                    headers: BTreeMap::new(),
                    oauth_disabled: true,
                    disabled: false,
                },
            )],
            ..OpenCodeOptions::default()
        },
    );
    let (_, thread_id, model) = seed_provider(&runtime, &mock).await?;
    let mut signals = mock.signals();
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_id = TurnId::new("turn-mcp");
    runtime
        .start_turn(
            &thread_id,
            turn_id.clone(),
            vec![Block::Text {
                text: "Coordinate".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut signals.prompts, 1, "prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({ "inboxID": "msg_inbox_1", "item": { "type": "user", "payload": { "text": "Coordinate" }, "delivery": "steer" } }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_1" }),
    );
    mock.emit("session.execution.succeeded", json!({}));
    let _ = collect_until_terminal(&mut subscription, &turn_id, Duration::from_secs(5)).await?;

    let listed = runtime
        .list_opencode_mcp_servers(&model.provider, Some("/workspace/mock"))
        .await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "orch");
    assert_eq!(listed[0].status, McpServerStatus::Connected);

    runtime
        .remove_opencode_mcp_server(&model.provider, "orch", Some("/workspace/mock"))
        .await?;

    let requests = mock.requests();
    assert!(requests.iter().any(|req| {
        req.method == "PUT"
            && req.path == "/api/experimental/mcp/orch?location[directory]=%2Fworkspace%2Fmock"
            && req.body.contains("\"oauth\":false")
    }));
    assert!(requests.iter().any(|req| {
        req.method == "POST"
            && req
                .path
                .starts_with("/api/experimental/mcp/orch/connect?location[directory]=")
    }));
    assert!(requests.iter().any(|req| {
        req.method == "DELETE"
            && req
                .path
                .starts_with("/api/experimental/mcp/orch?location[directory]=")
    }));
    let session_create = requests
        .iter()
        .find(|req| req.method == "POST" && req.path == "/api/session")
        .ok_or_else(|| fail("missing session create"))?;
    let body: Value = serde_json::from_str(&session_create.body)?;
    let rules = body["permissions"]
        .as_array()
        .ok_or_else(|| fail("missing permissions array"))?;
    assert!(
        rules
            .iter()
            .any(|r| r["action"] == "orch_*" && r["effect"] == "allow")
    );
    assert!(
        rules
            .iter()
            .any(|r| r["action"] == "execute" && r["effect"] == "deny")
    );
    assert!(
        rules
            .iter()
            .any(|r| r["action"] == "subagent" && r["effect"] == "deny")
    );
    assert!(
        rules
            .iter()
            .any(|r| r["action"] == "automation_*" && r["effect"] == "deny")
    );
    runtime.shutdown().await?;
    Ok(())
});

async_test!(opencode_attachments_validation_and_undecodable_retry, {
    assert!(validate_attachment_uri("data:image/png;base64,iVBORw==", "image/png", 4).is_ok());
    assert!(validate_attachment_uri("file:///workspace/ok/cat.png", "image/png", 10).is_ok());
    assert!(validate_attachment_uri("file:///home/u/.ssh/id_rsa", "text/plain", 10).is_err());
    assert!(validate_attachment_uri("file:///workspace/../.env", "text/plain", 10).is_err());
    assert!(validate_attachment_uri("data:text/html;base64,PHNjcmlwdD4=", "text/html", 8).is_err());

    let mock = MockOpenCode::start_with_config(MockConfig {
        reject_image_name: Some("bad.png".to_owned()),
        ..MockConfig::default()
    })
    .await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let chat_model = OpenAiCompatChatModel::new(OpenAiCompatConfig::default())?;
    let runtime = RuntimeHandle::with_opencode_options(
        Store::open_in_memory()?,
        secrets,
        Arc::new(chat_model),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
        OpenCodeOptions {
            retry_base_delay: Duration::from_millis(10),
            ..OpenCodeOptions::default()
        },
    );
    let (_, thread_id, _) = seed_provider(&runtime, &mock).await?;
    let mut signals = mock.signals();
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_id = TurnId::new("turn-attach");
    runtime
        .start_turn(
            &thread_id,
            turn_id.clone(),
            vec![
                Block::Text {
                    text: "Inspect image".to_owned(),
                },
                Block::Attachment {
                    name: "bad.png".to_owned(),
                    mime_type: "image/png".to_owned(),
                    uri: "data:image/png;base64,AAAA".to_owned(),
                    size_bytes: 3,
                },
            ],
        )
        .await?;
    wait_count(&mut signals.prompts, 1, "prompt after skipping bad image").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({ "inboxID": "msg_inbox_1", "item": { "type": "user", "payload": { "text": "Inspect image" }, "delivery": "steer" } }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_1" }),
    );
    mock.emit("session.execution.succeeded", json!({}));
    let events =
        collect_until_terminal(&mut subscription, &turn_id, Duration::from_secs(5)).await?;
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ItemCompleted {
            kind: ItemKind::Notice,
            blocks,
            ..
        } if blocks.iter().any(|b| matches!(b, Block::Notice { kind, .. } if kind == "attachment_skipped"))
    )));
    runtime.shutdown().await?;
    Ok(())
});

async_test!(opencode_prompt_idempotency_and_transient_retry, {
    let mock = MockOpenCode::start_with_config(MockConfig {
        fail_prompts_remaining: 1,
        ..MockConfig::default()
    })
    .await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let chat_model = OpenAiCompatChatModel::new(OpenAiCompatConfig::default())?;
    let runtime = RuntimeHandle::with_opencode_options(
        Store::open_in_memory()?,
        secrets,
        Arc::new(chat_model),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
        OpenCodeOptions {
            max_prompt_retries: 2,
            retry_base_delay: Duration::from_millis(10),
            ..OpenCodeOptions::default()
        },
    );
    let (_, thread_id, _) = seed_provider(&runtime, &mock).await?;
    let mut signals = mock.signals();
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_id = TurnId::new("turn-retry-ok");
    runtime
        .start_turn(
            &thread_id,
            turn_id.clone(),
            vec![Block::Text {
                text: "Hello retry".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut signals.prompts, 1, "retried prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({ "inboxID": "msg_inbox_1", "item": { "type": "user", "payload": { "text": "Hello retry" }, "delivery": "steer" } }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_1" }),
    );
    mock.emit("session.execution.succeeded", json!({}));
    let _ = collect_until_terminal(&mut subscription, &turn_id, Duration::from_secs(5)).await?;

    let prompts: Vec<Value> = mock
        .requests()
        .into_iter()
        .filter(|req| req.method == "POST" && req.path == "/api/session/ses_mock/prompt")
        .filter_map(|req| serde_json::from_str(&req.body).ok())
        .collect();
    assert_eq!(prompts.len(), 2);
    assert_eq!(prompts[0]["id"], prompts[1]["id"]);
    assert_eq!(prompts[0]["id"], "msg_turn-retry-ok");
    runtime.shutdown().await?;
    Ok(())
});

async_test!(opencode_session_fork_revert_history_and_delete_cleanup, {
    let mock = MockOpenCode::start().await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let runtime = setup_runtime(Store::open_in_memory()?, Arc::clone(&secrets))?;
    let (_, thread_id, model) = seed_provider(&runtime, &mock).await?;
    let mut signals = mock.signals();
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_id = TurnId::new("turn-ops");
    runtime
        .start_turn(
            &thread_id,
            turn_id.clone(),
            vec![Block::Text {
                text: "Ops".to_owned(),
            }],
        )
        .await?;
    wait_count(&mut signals.prompts, 1, "prompt").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    mock.emit(
        "session.inbox.enqueued",
        json!({ "inboxID": "msg_inbox_1", "item": { "type": "user", "payload": { "text": "Ops" }, "delivery": "steer" } }),
    );
    mock.emit("session.execution.started", json!({}));
    mock.emit(
        "session.inbox.delivered",
        json!({ "inboxID": "msg_inbox_1" }),
    );
    mock.emit("session.execution.succeeded", json!({}));
    let _ = collect_until_terminal(&mut subscription, &turn_id, Duration::from_secs(5)).await?;

    let staged = runtime
        .stage_opencode_revert(&thread_id, &model.provider, "msg_a1", None)
        .await?;
    assert_eq!(staged["messageID"], "msg_a1");
    runtime
        .commit_opencode_revert(&thread_id, &model.provider)
        .await?;
    runtime
        .clear_opencode_revert(&thread_id, &model.provider)
        .await?;
    let page = runtime
        .list_opencode_messages(&thread_id, &model.provider, Some(10), Some("asc"), None)
        .await?;
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.next_cursor.as_deref(), Some("cur_2"));

    let forked = runtime
        .fork_opencode_session(&thread_id, &model.provider, Some("msg_a1"))
        .await?;
    assert_eq!(forked.session_id, "ses_forked");
    assert_eq!(forked.parent_session_id.as_deref(), Some(SESSION_ID));

    assert!(runtime.delete_thread(&thread_id)?);
    wait_count(&mut signals.session_deletes, 1, "remote session delete").await?;
    runtime.shutdown().await?;
    Ok(())
});

async_test!(opencode_catalog_usage_limits_and_health_fallback, {
    let mock = MockOpenCode::start_with_config(MockConfig {
        info_status: 404,
        health_version: "2.6.7".to_owned(),
        ..MockConfig::default()
    })
    .await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let runtime = setup_runtime(Store::open_in_memory()?, Arc::clone(&secrets))?;
    let (_, _, model) = seed_provider(&runtime, &mock).await?;

    let catalog = runtime
        .opencode_catalog(&model.provider, Some("/workspace/mock"))
        .await?;
    assert_eq!(
        catalog.default_model_id.as_deref(),
        Some("opencode/mock-model")
    );
    assert_eq!(catalog.providers.len(), 1);
    assert_eq!(catalog.providers[0].name, "OpenCode Zen");
    assert_eq!(catalog.models.len(), 1);
    let m = &catalog.models[0];
    assert_eq!(m.provider_name.as_deref(), Some("OpenCode Zen"));
    assert_eq!(m.variants, vec!["high", "low"]);
    assert_eq!(m.default_variant.as_deref(), Some("high"));
    assert_eq!(m.context_limit, Some(128000));
    assert!(m.is_free);
    assert!(m.supports_tools);
    let catalog_json = serde_json::to_string(&catalog)?;
    assert!(!catalog_json.contains("secret-do-not-read"));

    let limits = runtime
        .opencode_usage_limits(&model.provider, Some("/workspace/mock"))
        .await?
        .ok_or_else(|| fail("missing usage limits"))?;
    assert_eq!(limits.workspace_id, "ws_1");
    assert_eq!(limits.go_rolling.map(|m| m.percent), Some(12.5));
    assert_eq!(limits.budgets.len(), 1);
    runtime.shutdown().await?;

    let v1_mock = MockOpenCode::start_with_config(MockConfig {
        info_status: 404,
        health_version: "1.9.0".to_owned(),
        ..MockConfig::default()
    })
    .await?;
    let v1_runtime = setup_runtime(Store::open_in_memory()?, Arc::new(MemorySecretStore::new()))?;
    let v1_provider = ProviderInstanceId::new("opencode-v1");
    v1_runtime.upsert_provider(&ProviderInstance {
        id: v1_provider.clone(),
        kind: ProviderKind::OpenCode,
        display_name: "Old OpenCode".to_owned(),
        endpoint: Some(v1_mock.endpoint.clone()),
    })?;
    v1_runtime.set_provider_secret(&v1_provider, PASSWORD)?;
    let err = v1_runtime.list_models(&v1_provider).await;
    assert!(err.is_err(), "OpenCode 1.x server must be rejected");
    v1_runtime.shutdown().await?;
    Ok(())
});

#[test]
fn opencode_server_env_overrides_preserve_user_config() -> TestResult {
    let options = OpenCodeOptions::default();
    let (env, removed) = build_server_env(Some(r#"{"theme":"dark"}"#), "pw123", &options);
    assert_eq!(
        removed,
        vec![std::ffi::OsString::from("OPENCODE_SERVER_PASSWORD")]
    );
    let map: BTreeMap<String, String> = env
        .into_iter()
        .map(|(k, v)| {
            (
                k.to_string_lossy().into_owned(),
                v.to_string_lossy().into_owned(),
            )
        })
        .collect();
    assert_eq!(
        map.get("OPENCODE_PASSWORD").map(String::as_str),
        Some("pw123")
    );
    assert_eq!(
        map.get("OPENCODE_DISABLE_CLAUDE_CODE_PROMPT")
            .map(String::as_str),
        Some("1")
    );
    let merged: Value = serde_json::from_str(
        map.get("OPENCODE_CONFIG_CONTENT")
            .ok_or("missing config content")?,
    )?;
    assert_eq!(merged["theme"], "dark");
    assert_eq!(merged["compaction"]["background"], false);

    let (env_invalid, _) = build_server_env(Some("not-json{"), "pw123", &options);
    assert!(
        !env_invalid
            .iter()
            .any(|(k, _)| k == "OPENCODE_CONFIG_CONTENT"),
        "invalid user config must not be clobbered"
    );

    let (env_opt_in, _) = build_server_env(
        Some(r#"{"compaction":{"background":true}}"#),
        "pw123",
        &options,
    );
    let opt_in_val = env_opt_in
        .iter()
        .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
        .map(|(_, v)| v.to_string_lossy().into_owned())
        .ok_or("missing config content")?;
    let opt_in_json: Value = serde_json::from_str(&opt_in_val)?;
    assert_eq!(opt_in_json["compaction"]["background"], true);
    Ok(())
}
