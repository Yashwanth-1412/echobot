use std::error::Error;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use app::chat_model::{OpenAiCompatChatModel, OpenAiCompatConfig};
use app::opencode::OpenCodeOptions;
use app::runtime::{EventBatch, RuntimeConfig, RuntimeHandle, ThreadSubscription};
use app::secrets::MemorySecretStore;
use app::store::{AgentSpec, NativeSession, Store};
use core::protocol::{
    AgentId, ApprovalDecisionKind, ApprovalPromptState, Block, Capabilities, Command, Cursor,
    Event, EventPayload, ItemKind, ModelRef, ProviderInstance, ProviderInstanceId, ProviderKind,
    SessionStatus, ThreadId, ToolCallId, TurnId, TurnTerminalStatus,
};
use serde_json::{Value, json};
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
    form_cancels: watch::Receiver<u64>,
    session_creates: watch::Receiver<u64>,
}

struct MockState {
    requests: Mutex<Vec<HttpRequest>>,
    events: broadcast::Sender<Value>,
    next_event: AtomicU64,
    prompt_count: watch::Sender<u64>,
    interrupt_count: watch::Sender<u64>,
    permission_reply_count: watch::Sender<u64>,
    form_cancel_count: watch::Sender<u64>,
    session_create_count: watch::Sender<u64>,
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
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (events, _) = broadcast::channel(256);
        let (prompt_tx, prompt_rx) = watch::channel(0);
        let (interrupt_tx, interrupt_rx) = watch::channel(0);
        let (permission_tx, permission_rx) = watch::channel(0);
        let (form_tx, form_rx) = watch::channel(0);
        let (session_tx, session_rx) = watch::channel(0);
        let state = Arc::new(MockState {
            requests: Mutex::new(Vec::new()),
            events,
            next_event: AtomicU64::new(0),
            prompt_count: prompt_tx,
            interrupt_count: interrupt_tx,
            permission_reply_count: permission_tx,
            form_cancel_count: form_tx,
            session_create_count: session_tx,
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
                form_cancels: form_rx,
                session_creates: session_rx,
            },
            task,
        })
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
    let path = request.path.as_str();
    let method = request.method.as_str();
    let response = match (method, path) {
        ("GET", "/api/info") => Some(json!({ "version": "2.6.7", "pid": 42 }).to_string()),
        ("GET", "/api/model") => Some(
            json!({
                "location": { "directory": "/tmp" },
                "data": [{
                    "id": "mock-model",
                    "modelID": "mock-model",
                    "providerID": "opencode",
                    "type": "chat",
                    "name": "Mock Model",
                    "enabled": true,
                    "limit": { "context": 128000, "output": 8192 }
                }]
            })
            .to_string(),
        ),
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
        ("POST", "/api/session/ses_mock/prompt") => {
            state.prompt_count.send_modify(|count| {
                *count = count.saturating_add(1);
            });
            let next = *state.prompt_count.borrow();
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
            )
        }
        ("POST", path) if path.starts_with("/api/session/ses_mock/permission/") => {
            MockState::bump(&state.permission_reply_count);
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
    let mut mock_signals = MockSignals {
        prompts: mock.signals.prompts.clone(),
        interrupts: mock.signals.interrupts.clone(),
        permission_replies: mock.signals.permission_replies.clone(),
        form_cancels: mock.signals.form_cancels.clone(),
        session_creates: mock.signals.session_creates.clone(),
    };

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
    let mut signals = MockSignals {
        prompts: mock.signals.prompts.clone(),
        interrupts: mock.signals.interrupts.clone(),
        permission_replies: mock.signals.permission_replies.clone(),
        form_cancels: mock.signals.form_cancels.clone(),
        session_creates: mock.signals.session_creates.clone(),
    };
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
    wait_count(&mut signals.form_cancels, 1, "form cancel").await?;
    let form_delete = mock
        .requests()
        .into_iter()
        .find(|request| {
            request.method == "DELETE"
                && request.path.starts_with("/api/session/ses_mock/form/frm_1")
        })
        .ok_or_else(|| fail("missing form cancel request"))?;
    assert!(form_delete.path.contains("message="));
    mock.emit(
        "form.cancelled",
        json!({ "id": "frm_1", "sessionID": SESSION_ID }),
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
    let has_form_error = session
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .flat_map(|item| &item.blocks)
        .any(|block| {
            matches!(
                block,
                Block::Error { message, .. } if message.contains("interactive question")
            )
        });
    assert!(has_form_error);
    runtime.shutdown().await?;
    Ok(())
});

async_test!(opencode_steer_and_interrupt_control_the_running_turn, {
    let mock = MockOpenCode::start().await?;
    let secrets = Arc::new(MemorySecretStore::new());
    let runtime = setup_runtime(Store::open_in_memory()?, Arc::clone(&secrets))?;
    let (_, thread_id, _) = seed_provider(&runtime, &mock).await?;
    let mut signals = MockSignals {
        prompts: mock.signals.prompts.clone(),
        interrupts: mock.signals.interrupts.clone(),
        permission_replies: mock.signals.permission_replies.clone(),
        form_cancels: mock.signals.form_cancels.clone(),
        session_creates: mock.signals.session_creates.clone(),
    };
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
