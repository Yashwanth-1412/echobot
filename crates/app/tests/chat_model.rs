use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use app::chat_model::{
    ChatMessage, ChatModel, ChatModelError, ChatModelRequest, EndpointPreset, MAX_ERROR_BODY_BYTES,
    MAX_ERROR_DETAIL_BYTES, MAX_MODELS_BODY_BYTES, ModelInfo, OpenAiCompatChatModel,
    OpenAiCompatConfig, ToolDefinition, build_wire_messages, convert_turns_to_messages,
    validate_api_key, validate_base_url,
};
use core::protocol::{
    AgentId, ApprovalPromptState, Block, BlockDelta, Capabilities, CoreError, Event, EventId,
    EventPayload, Item, ItemId, ItemKind, ItemStatus, ModelRef, ProviderInstanceId, SandboxOwner,
    Seq, Session, SessionStatus, StopReason, StopReasonKind, StopReasonSource, ThreadId,
    ToolCallId, Turn, TurnId, TurnStatus, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use core::reducers::ReducedEvent;
use futures_util::future::join;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

type TestResult = Result<(), Box<dyn Error>>;

fn fail(message: &str) -> Box<dyn Error> {
    std::io::Error::other(message.to_owned()).into()
}

fn run_async<F>(future: F) -> TestResult
where
    F: Future<Output = TestResult>,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(future)
}

macro_rules! async_test {
    ($name:ident, $body:block) => {
        #[test]
        fn $name() -> TestResult {
            run_async(async move $body)
        }
    };
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    fn json_body(&self) -> Result<Value, Box<dyn Error>> {
        Ok(serde_json::from_slice(&self.body)?)
    }
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

async fn read_http_request(stream: &mut TcpStream) -> Result<RecordedRequest, Box<dyn Error>> {
    let mut buffer = Vec::new();
    let header_end = loop {
        if let Some(position) = find_header_end(&buffer) {
            break position;
        }
        if buffer.len() > 64 * 1024 {
            return Err(fail("request headers exceeded test limit"));
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(fail("unexpected EOF while reading request headers"));
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().ok_or_else(|| fail("missing request line"))?;
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| fail("missing method"))?
        .to_owned();
    let path = parts
        .next()
        .ok_or_else(|| fail("missing request target"))?
        .to_owned();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_owned();
            if name == "content-length" {
                content_length = value.parse()?;
            }
            headers.push((name, value));
        }
    }
    let body_start = header_end + 4;
    let mut body = match buffer.get(body_start..) {
        Some(rest) => rest.to_vec(),
        None => Vec::new(),
    };
    while body.len() < content_length {
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);
    Ok(RecordedRequest {
        method,
        path,
        headers,
        body,
    })
}

type BoxHandler = Arc<
    dyn Fn(RecordedRequest, TcpStream) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync,
>;

struct MockServer {
    base_url: String,
    requests: Arc<tokio::sync::Mutex<Vec<RecordedRequest>>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start<F, Fut>(handler: F) -> Result<Self, Box<dyn Error>>
    where
        F: Fn(RecordedRequest, TcpStream) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let port = addr.port();
        let requests = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let requests_for_task = Arc::clone(&requests);
        let handler: BoxHandler =
            Arc::new(move |request, stream| Box::pin(handler(request, stream)));
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let requests = Arc::clone(&requests_for_task);
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let Ok(request) = read_http_request(&mut stream).await else {
                        return;
                    };
                    requests.lock().await.push(request.clone());
                    handler(request, stream).await;
                });
            }
        });
        Ok(Self {
            base_url: format!("http://127.0.0.1:{port}"),
            requests,
            task,
        })
    }

    async fn recorded(&self) -> Vec<RecordedRequest> {
        self.requests.lock().await.clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn write_chunked_headers(
    stream: &mut TcpStream,
    status_line: &str,
    content_type: &str,
) -> std::io::Result<()> {
    let headers = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: {content_type}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(headers.as_bytes()).await
}

async fn write_chunk(stream: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    let length = data.len();
    let header = format!("{length:x}\r\n");
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(data).await?;
    stream.write_all(b"\r\n").await?;
    stream.flush().await
}

async fn finish_chunks(stream: &mut TcpStream) -> std::io::Result<()> {
    stream.write_all(b"0\r\n\r\n").await?;
    stream.flush().await
}

async fn write_response(
    stream: &mut TcpStream,
    status_line: &str,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let length = body.len();
    let headers = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

async fn write_json_response(
    stream: &mut TcpStream,
    status_line: &str,
    body: &str,
) -> std::io::Result<()> {
    write_response(stream, status_line, "application/json", body.as_bytes()).await
}

async fn serve_sse_chunks(stream: TcpStream, chunks: Vec<String>, delay: Duration) {
    let mut stream = stream;
    if write_chunked_headers(&mut stream, "200 OK", "text/event-stream")
        .await
        .is_err()
    {
        return;
    }
    for chunk in chunks {
        if write_chunk(&mut stream, chunk.as_bytes()).await.is_err() {
            return;
        }
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
    let _ = finish_chunks(&mut stream).await;
}

fn sse_data(value: &Value) -> String {
    format!("data: {value}\n\n")
}

fn text_completion_chunks(text: &str) -> Vec<String> {
    vec![
        sse_data(&json!({"choices":[{"index":0,"delta":{"content": text}}]})),
        sse_data(&json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})),
        "data: [DONE]\n\n".to_owned(),
    ]
}

fn simple_request(turn_id: &str, text: &str) -> ChatModelRequest {
    ChatModelRequest::new(
        TurnId::new(turn_id),
        "test-model",
        vec![ChatMessage::User {
            content: text.to_owned(),
        }],
    )
}

fn default_model() -> Result<OpenAiCompatChatModel, Box<dyn Error>> {
    Ok(OpenAiCompatChatModel::new(OpenAiCompatConfig::default())?)
}

async fn collect_events(
    receiver: &mut mpsc::Receiver<ReducedEvent>,
) -> Result<Vec<ReducedEvent>, Box<dyn Error>> {
    let mut events = Vec::new();
    while let Some(event) = receiver.recv().await {
        let terminal = matches!(event.payload, EventPayload::TurnCompleted { .. });
        events.push(event);
        if terminal {
            return Ok(events);
        }
    }
    Err(fail("event stream closed before TurnCompleted"))
}

async fn run_stream(
    model: &OpenAiCompatChatModel,
    endpoint: &str,
    request: ChatModelRequest,
    api_key: Option<&str>,
) -> Result<Vec<ReducedEvent>, Box<dyn Error>> {
    let (sender, mut receiver) = mpsc::channel(64);
    let (_cancel_sender, cancel_receiver) = watch::channel(false);
    let stream = model.stream_turn(endpoint, request, api_key, cancel_receiver, sender);
    let collect = collect_events(&mut receiver);
    let (stream_result, events_result) = join(stream, collect).await;
    stream_result?;
    events_result
}

async fn run_stream_with_sse_chunks(
    chunks: Vec<String>,
    delay: Duration,
    api_key: Option<&str>,
    request: ChatModelRequest,
) -> Result<(Vec<RecordedRequest>, Vec<ReducedEvent>), Box<dyn Error>> {
    let server = MockServer::start(move |_request, stream| {
        let chunks = chunks.clone();
        async move {
            serve_sse_chunks(stream, chunks, delay).await;
        }
    })
    .await?;
    let model = default_model()?;
    let events = run_stream(&model, &server.base_url, request, api_key).await?;
    let recorded = server.recorded().await;
    Ok((recorded, events))
}

async fn run_stream_with_response(
    status_line: &str,
    body: String,
    api_key: Option<&str>,
    request: ChatModelRequest,
) -> Result<(Vec<RecordedRequest>, Vec<ReducedEvent>), Box<dyn Error>> {
    let status_line_owned = status_line.to_owned();
    let server = MockServer::start(move |_request, stream| {
        let status_line = status_line_owned.clone();
        let body = body.clone();
        async move {
            let mut stream = stream;
            let _ = write_json_response(&mut stream, &status_line, &body).await;
        }
    })
    .await?;
    let model = default_model()?;
    let events = run_stream(&model, &server.base_url, request, api_key).await?;
    let recorded = server.recorded().await;
    Ok((recorded, events))
}

fn replay_events(turn_id: &TurnId, events: &[ReducedEvent]) -> Result<Session, Box<dyn Error>> {
    let thread_id = ThreadId::new("thread-test");
    let model = ModelRef::new(ProviderInstanceId::new("provider-test"), "test-model");
    let mut session = Session::new(
        thread_id.clone(),
        AgentId::new("agent-test"),
        model.clone(),
        Capabilities::chat_model_default(),
    );
    let started = Event {
        seq: Seq::new(1),
        id: EventId::new("test-turn-started"),
        thread_id: thread_id.clone(),
        payload: EventPayload::TurnStarted {
            turn_id: turn_id.clone(),
            model,
        },
    };
    session.apply_event(&started)?;
    for (index, reduced) in events.iter().enumerate() {
        let seq = u64::try_from(index)?.saturating_add(2);
        let event = Event {
            seq: Seq::new(seq),
            id: reduced.id.clone(),
            thread_id: thread_id.clone(),
            payload: reduced.payload.clone(),
        };
        session.apply_event(&event)?;
    }
    Ok(session)
}

fn find_turn<'a>(session: &'a Session, turn_id: &TurnId) -> Result<&'a Turn, Box<dyn Error>> {
    session
        .turns
        .iter()
        .find(|turn| &turn.id == turn_id)
        .ok_or_else(|| fail("turn missing from session"))
}

fn expect_invalid_url(raw: &str) -> TestResult {
    match validate_base_url(raw) {
        Err(ChatModelError::InvalidEndpoint { .. }) => Ok(()),
        Err(other) => Err(fail(&format!("expected InvalidEndpoint, got {other}"))),
        Ok(_) => Err(fail("expected invalid endpoint URL to be rejected")),
    }
}

async_test!(streams_multi_chunk_text_and_usage_through_session, {
    let chunks = vec![
        sse_data(&json!({"choices":[{"index":0,"delta":{"content":"Hello"}}]})),
        sse_data(&json!({"choices":[{"index":0,"delta":{"content":" world"}}]})),
        sse_data(&json!({
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {
                "prompt_tokens": 11,
                "completion_tokens": 7,
                "total_tokens": 18,
                "prompt_tokens_details": {"cached_tokens": 2},
                "completion_tokens_details": {"reasoning_tokens": 1}
            }
        })),
        "data: [DONE]\n\n".to_owned(),
    ];
    let server = MockServer::start(move |_request, stream| {
        let chunks = chunks.clone();
        async move {
            serve_sse_chunks(stream, chunks, Duration::from_millis(5)).await;
        }
    })
    .await?;

    let model = default_model()?;
    assert_eq!(model.capabilities(), Capabilities::chat_model_default());
    let endpoint = format!("{}/v1/", server.base_url);
    let turn_id = TurnId::new("turn-stream-text");
    let mut request = ChatModelRequest::new(
        turn_id.clone(),
        "gpt-test",
        vec![ChatMessage::User {
            content: "Say hello".to_owned(),
        }],
    );
    request.system_instructions = Some("Be concise.".to_owned());

    let events = run_stream(&model, &endpoint, request, None).await?;
    let deltas: Vec<&str> = events
        .iter()
        .filter_map(|event| match &event.payload {
            EventPayload::BlockDelta {
                delta: BlockDelta::TextDelta { text },
                ..
            } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, vec!["Hello", " world"]);

    let terminal = events
        .last()
        .ok_or_else(|| fail("missing terminal event"))?;
    match &terminal.payload {
        EventPayload::TurnCompleted {
            turn_id: completed_turn,
            status,
            stop_reason,
            usage,
            usage_mode,
        } => {
            assert_eq!(completed_turn, &turn_id);
            assert_eq!(*status, TurnTerminalStatus::Completed);
            assert_eq!(stop_reason.kind, StopReasonKind::EndTurn);
            assert_eq!(stop_reason.source, StopReasonSource::Provider);
            assert_eq!(stop_reason.raw.as_deref(), Some("stop"));
            assert_eq!(usage.input_tokens, 11);
            assert_eq!(usage.output_tokens, 7);
            assert_eq!(usage.cached_input_tokens, 2);
            assert_eq!(usage.reasoning_tokens, 1);
            assert_eq!(usage.total_tokens, 18);
            assert_eq!(*usage_mode, UsageUpdateMode::Cumulative);
        }
        _ => return Err(fail("expected TurnCompleted terminal event")),
    }

    let session = replay_events(&turn_id, &events)?;
    assert_eq!(session.status, SessionStatus::Idle);
    let turn = find_turn(&session, &turn_id)?;
    assert_eq!(turn.status, TurnStatus::Completed);
    let stop = turn
        .stop_reason
        .as_ref()
        .ok_or_else(|| fail("missing stop reason"))?;
    assert_eq!(stop.kind, StopReasonKind::EndTurn);
    assert_eq!(stop.source, StopReasonSource::Provider);
    assert_eq!(stop.raw.as_deref(), Some("stop"));
    assert_eq!(turn.usage.input_tokens, 11);
    assert_eq!(turn.usage.output_tokens, 7);
    assert_eq!(turn.usage.total_tokens, 18);
    let assistant = turn
        .items
        .iter()
        .find(|item| item.kind == ItemKind::AssistantMessage)
        .ok_or_else(|| fail("missing assistant message item"))?;
    assert_eq!(assistant.status, ItemStatus::Completed);
    assert_eq!(
        assistant.blocks,
        vec![Block::Text {
            text: "Hello world".to_owned()
        }]
    );

    let no_usage_model =
        OpenAiCompatChatModel::new(OpenAiCompatConfig::default().with_include_usage(false))?;
    let second_events = run_stream(
        &no_usage_model,
        &endpoint,
        simple_request("turn-no-usage", "Again"),
        None,
    )
    .await?;
    assert!(matches!(
        second_events.last().map(|event| &event.payload),
        Some(EventPayload::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        })
    ));

    let recorded = server.recorded().await;
    assert_eq!(recorded.len(), 2);
    let first = recorded
        .first()
        .ok_or_else(|| fail("missing first request"))?;
    assert_eq!(first.method, "POST");
    assert_eq!(first.path, "/v1/chat/completions");
    assert!(first.header("authorization").is_none());
    assert_eq!(first.header("accept"), Some("text/event-stream"));
    assert_eq!(first.header("content-type"), Some("application/json"));
    let body = first.json_body()?;
    assert_eq!(body.get("model").and_then(Value::as_str), Some("gpt-test"));
    assert_eq!(body.get("stream").and_then(Value::as_bool), Some(true));
    assert_eq!(
        body.pointer("/stream_options/include_usage")
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        body.pointer("/messages/0/role").and_then(Value::as_str),
        Some("system")
    );
    assert_eq!(
        body.pointer("/messages/0/content").and_then(Value::as_str),
        Some("Be concise.")
    );
    assert_eq!(
        body.pointer("/messages/1/role").and_then(Value::as_str),
        Some("user")
    );
    assert_eq!(
        body.pointer("/messages/1/content").and_then(Value::as_str),
        Some("Say hello")
    );

    let second = recorded
        .get(1)
        .ok_or_else(|| fail("missing second request"))?;
    let second_body = second.json_body()?;
    assert!(second_body.get("stream_options").is_none());
    Ok(())
});

async_test!(
    fragmented_tool_call_arguments_reassemble_into_complete_block,
    {
        let chunks = vec![
            sse_data(&json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_read_1",
                    "type": "function",
                    "function": {"name": "read_file", "arguments": "{\"path\":"}
                }]}}]
            })),
            sse_data(&json!({
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0,
                    "function": {"arguments": "\"src/lib.rs\"}"}
                }]}}]
            })),
            sse_data(&json!({
                "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
            })),
            "data: [DONE]\n\n".to_owned(),
        ];
        let turn_id = TurnId::new("turn-tool-call");
        let mut request = simple_request("turn-tool-call", "Read src/lib.rs");
        request.tools = vec![ToolDefinition {
            name: "read_file".to_owned(),
            description: "Read a file".to_owned(),
            parameters: json!({
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"]
            }),
        }];
        request.max_tokens = Some(256);
        request.temperature = Some(0.2);

        let (recorded, events) =
            run_stream_with_sse_chunks(chunks, Duration::from_millis(10), None, request).await?;
        assert_eq!(recorded.len(), 1);
        let first = recorded.first().ok_or_else(|| fail("missing request"))?;
        assert_eq!(first.path, "/chat/completions");
        let body = first.json_body()?;
        assert_eq!(
            body.pointer("/tools/0/type").and_then(Value::as_str),
            Some("function")
        );
        assert_eq!(
            body.pointer("/tools/0/function/name")
                .and_then(Value::as_str),
            Some("read_file")
        );
        assert_eq!(
            body.pointer("/tools/0/function/description")
                .and_then(Value::as_str),
            Some("Read a file")
        );
        assert_eq!(
            body.pointer("/tools/0/function/parameters/type")
                .and_then(Value::as_str),
            Some("object")
        );
        assert_eq!(body.get("max_tokens").and_then(Value::as_u64), Some(256));
        assert_eq!(body.get("temperature").and_then(Value::as_f64), Some(0.2));

        let session = replay_events(&turn_id, &events)?;
        let turn = find_turn(&session, &turn_id)?;
        assert_eq!(turn.status, TurnStatus::Completed);
        let stop = turn
            .stop_reason
            .as_ref()
            .ok_or_else(|| fail("missing stop reason"))?;
        assert_eq!(stop.kind, StopReasonKind::ToolUse);
        assert_eq!(stop.source, StopReasonSource::Provider);
        assert_eq!(stop.raw.as_deref(), Some("tool_calls"));
        let tool_item = turn
            .items
            .iter()
            .find(|item| item.kind == ItemKind::ToolCall)
            .ok_or_else(|| fail("missing tool call item"))?;
        assert_eq!(tool_item.status, ItemStatus::Completed);
        assert_eq!(
            tool_item.blocks,
            vec![Block::ToolUse {
                tool_call_id: ToolCallId::new("call_read_1"),
                name: "read_file".to_owned(),
                arguments_json: "{\"path\":\"src/lib.rs\"}".to_owned(),
                arguments_complete: true,
                sandbox_owner: SandboxOwner::Echobot,
            }]
        );
        Ok(())
    }
);

async_test!(authorization_header_is_runtime_injected_and_never_leaks, {
    let chunks = text_completion_chunks("ok");
    let server = MockServer::start(move |_request, stream| {
        let chunks = chunks.clone();
        async move {
            serve_sse_chunks(stream, chunks, Duration::ZERO).await;
        }
    })
    .await?;
    let model = default_model()?;

    let first_events = run_stream(
        &model,
        &server.base_url,
        simple_request("turn-auth-key", "hello"),
        Some("sk-runtime-secret-1234"),
    )
    .await?;
    assert!(matches!(
        first_events.last().map(|event| &event.payload),
        Some(EventPayload::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        })
    ));
    let second_events = run_stream(
        &model,
        &server.base_url,
        simple_request("turn-auth-none", "hello"),
        None,
    )
    .await?;
    assert!(matches!(
        second_events.last().map(|event| &event.payload),
        Some(EventPayload::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        })
    ));

    let openrouter_config = OpenAiCompatConfig::default()
        .with_openrouter_headers("https://app.example.test", "Echobot Test");
    let openrouter_model = OpenAiCompatChatModel::new(openrouter_config)?;
    let third_events = run_stream(
        &openrouter_model,
        &server.base_url,
        simple_request("turn-auth-headers", "hello"),
        None,
    )
    .await?;
    assert!(matches!(
        third_events.last().map(|event| &event.payload),
        Some(EventPayload::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        })
    ));

    let recorded = server.recorded().await;
    assert_eq!(recorded.len(), 3);
    let first = recorded
        .first()
        .ok_or_else(|| fail("missing first request"))?;
    assert_eq!(
        first.header("authorization"),
        Some("Bearer sk-runtime-secret-1234")
    );
    assert!(first.header("http-referer").is_none());
    assert!(first.header("x-title").is_none());
    let second = recorded
        .get(1)
        .ok_or_else(|| fail("missing second request"))?;
    assert!(second.header("authorization").is_none());
    assert!(second.header("http-referer").is_none());
    assert!(second.header("x-title").is_none());
    let third = recorded
        .get(2)
        .ok_or_else(|| fail("missing third request"))?;
    assert!(third.header("authorization").is_none());
    assert_eq!(
        third.header("http-referer"),
        Some("https://app.example.test")
    );
    assert_eq!(third.header("x-title"), Some("Echobot Test"));

    let debug = format!("{model:?}");
    assert!(!debug.contains("sk-runtime-secret-1234"));
    assert!(validate_api_key("sk-valid-key").is_ok());
    for bad_key in [
        "",
        "sk-bad\r\nX-Injected: 1",
        "sk-bad\nkey",
        "sk-bad\rkey",
        "sk-bad\0key",
    ] {
        let error = validate_api_key(bad_key)
            .err()
            .ok_or_else(|| fail("expected invalid API key error"))?;
        assert!(matches!(error, ChatModelError::InvalidApiKey { .. }));
        let rendered = format!("{error}|{error:?}");
        assert!(!rendered.contains("sk-bad"));
        assert!(!rendered.contains("X-Injected"));
    }

    let (sender, _receiver) = mpsc::channel(4);
    let (_cancel_sender, cancel_receiver) = watch::channel(false);
    let invalid_key_error = model
        .stream_turn(
            &server.base_url,
            simple_request("turn-bad-key", "hello"),
            Some("sk-bad\r\nX-Injected: evil"),
            cancel_receiver,
            sender,
        )
        .await
        .err()
        .ok_or_else(|| fail("expected invalid API key rejection"))?;
    assert!(matches!(
        invalid_key_error,
        ChatModelError::InvalidApiKey { .. }
    ));
    let rendered = format!("{invalid_key_error}|{invalid_key_error:?}");
    assert!(!rendered.contains("sk-bad"));
    assert!(!rendered.contains("X-Injected"));
    assert_eq!(server.recorded().await.len(), 3);

    let bad_header = OpenAiCompatChatModel::new(
        OpenAiCompatConfig::default().with_openrouter_headers("bad\r\nvalue", "Title"),
    );
    let header_error = bad_header
        .err()
        .ok_or_else(|| fail("expected invalid header config error"))?;
    assert!(matches!(
        header_error,
        ChatModelError::InvalidHeader {
            header: "HTTP-Referer",
            ..
        }
    ));
    assert!(!format!("{header_error}|{header_error:?}").contains("bad"));
    Ok(())
});

async_test!(endpoint_validation_and_redirects_never_leak_credentials, {
    assert_eq!(
        validate_base_url(EndpointPreset::OpenAi.base_url())?,
        "https://api.openai.com/v1"
    );
    assert_eq!(
        validate_base_url(EndpointPreset::OpenRouter.base_url())?,
        "https://openrouter.ai/api/v1"
    );
    assert_eq!(
        validate_base_url(EndpointPreset::OllamaLocal.base_url())?,
        "http://127.0.0.1:11434/v1"
    );
    assert_eq!(
        validate_base_url(EndpointPreset::LmStudioLocal.base_url())?,
        "http://127.0.0.1:1234/v1"
    );
    assert_eq!(
        validate_base_url("http://localhost:11434/v1/")?,
        "http://localhost:11434/v1"
    );
    assert_eq!(
        validate_base_url("http://[::1]:4321/v1//")?,
        "http://[::1]:4321/v1"
    );
    assert_eq!(
        validate_base_url("https://example.com/v1/")?,
        "https://example.com/v1"
    );
    assert_eq!(
        validate_base_url("http://127.0.0.1:11434/v1")?,
        "http://127.0.0.1:11434/v1"
    );
    for invalid in [
        "",
        "http://example.com/v1",
        "http://192.168.1.10:11434/v1",
        "http://[::2]:11434/v1",
        "https://user:secret-pass@api.openai.com/v1",
        "https://user@api.openai.com/v1",
        "https://api.openai.com/v1?key=abc",
        "https://api.openai.com/v1#frag",
        "ftp://api.openai.com/v1",
        "https://api.openai.com/v1 extra",
    ] {
        expect_invalid_url(invalid)?;
    }
    let userinfo_error = validate_base_url("https://user:secret-pass@api.openai.com/v1")
        .err()
        .ok_or_else(|| fail("expected userinfo rejection"))?;
    let rendered = format!("{userinfo_error}|{userinfo_error:?}");
    assert!(!rendered.contains("secret-pass"));

    let model = default_model()?;
    let (sender, _receiver) = mpsc::channel(4);
    let (_cancel_sender, cancel_receiver) = watch::channel(false);
    let invalid_endpoint_error = model
        .stream_turn(
            "https://user:secret-pass@api.openai.com/v1",
            simple_request("turn-bad-url", "hello"),
            Some("sk-secret-url"),
            cancel_receiver,
            sender,
        )
        .await
        .err()
        .ok_or_else(|| fail("expected invalid endpoint rejection"))?;
    assert!(matches!(
        invalid_endpoint_error,
        ChatModelError::InvalidEndpoint { .. }
    ));
    assert!(!format!("{invalid_endpoint_error}|{invalid_endpoint_error:?}").contains("secret"));

    let server_b = MockServer::start(|_request, stream| async move {
        let mut stream = stream;
        let _ = write_json_response(&mut stream, "200 OK", "{}").await;
    })
    .await?;
    let location = format!("{}/leak", server_b.base_url);
    let server_a = MockServer::start(move |_request, stream| {
        let location = location.clone();
        async move {
            let mut stream = stream;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.flush().await;
        }
    })
    .await?;

    let events = run_stream(
        &model,
        &server_a.base_url,
        simple_request("turn-redirect", "hello"),
        Some("sk-redirect-secret-777"),
    )
    .await?;
    let error_event = events
        .first()
        .ok_or_else(|| fail("missing redirect error event"))?;
    match &error_event.payload {
        EventPayload::Error {
            error: CoreError::InvalidInput { reason },
            ..
        } => {
            assert!(reason.contains("302"));
            assert!(reason.len() <= MAX_ERROR_DETAIL_BYTES);
        }
        _ => return Err(fail("expected structured error event for redirect")),
    }
    let terminal = events
        .last()
        .ok_or_else(|| fail("missing terminal event"))?;
    match &terminal.payload {
        EventPayload::TurnCompleted {
            status,
            stop_reason,
            ..
        } => {
            assert_eq!(*status, TurnTerminalStatus::Failed);
            assert_eq!(stop_reason.kind, StopReasonKind::Error);
            assert_eq!(stop_reason.source, StopReasonSource::Provider);
            assert_eq!(stop_reason.raw.as_deref(), Some("http_302"));
        }
        _ => return Err(fail("expected failed TurnCompleted for redirect")),
    }
    assert!(!format!("{events:?}").contains("sk-redirect-secret-777"));
    let recorded_a = server_a.recorded().await;
    assert_eq!(recorded_a.len(), 1);
    let request_a = recorded_a
        .first()
        .ok_or_else(|| fail("missing redirect request"))?;
    assert_eq!(request_a.path, "/chat/completions");
    assert_eq!(
        request_a.header("authorization"),
        Some("Bearer sk-redirect-secret-777")
    );
    assert!(server_b.recorded().await.is_empty());
    Ok(())
});

async_test!(http_error_bodies_emit_bounded_failed_turns, {
    let echoed_key = "sk-error-secret-9999";
    let body_401 = json!({
        "error": {
            "message": format!("Incorrect API key provided: {echoed_key}"),
            "type": "authentication_error",
            "code": "invalid_api_key"
        }
    })
    .to_string();
    let turn_id_401 = TurnId::new("turn-401");
    let (recorded, events) = run_stream_with_response(
        "401 Unauthorized",
        body_401,
        Some(echoed_key),
        simple_request("turn-401", "hello"),
    )
    .await?;
    assert_eq!(recorded.len(), 1);
    let first_request = recorded.first().ok_or_else(|| fail("missing request"))?;
    assert_eq!(
        first_request.header("authorization"),
        Some("Bearer sk-error-secret-9999")
    );
    assert_eq!(events.len(), 2);
    let error_event = events.first().ok_or_else(|| fail("missing error event"))?;
    match &error_event.payload {
        EventPayload::Error {
            turn_id,
            error: CoreError::InvalidInput { reason },
        } => {
            assert_eq!(turn_id.as_ref(), Some(&turn_id_401));
            assert!(reason.contains("401"));
            assert!(reason.contains("[redacted]"));
            assert!(!reason.contains(echoed_key));
            assert!(!reason.contains("Bearer"));
            assert!(!reason.to_ascii_lowercase().contains("authorization"));
            assert!(reason.len() <= MAX_ERROR_DETAIL_BYTES);
        }
        _ => return Err(fail("expected structured error event")),
    }
    let terminal = events
        .last()
        .ok_or_else(|| fail("missing terminal event"))?;
    match &terminal.payload {
        EventPayload::TurnCompleted {
            turn_id,
            status,
            stop_reason,
            usage,
            usage_mode,
        } => {
            assert_eq!(turn_id, &turn_id_401);
            assert_eq!(*status, TurnTerminalStatus::Failed);
            assert_eq!(stop_reason.kind, StopReasonKind::Error);
            assert_eq!(stop_reason.source, StopReasonSource::Provider);
            assert_eq!(stop_reason.raw.as_deref(), Some("http_401"));
            assert_eq!(*usage, Usage::default());
            assert_eq!(*usage_mode, UsageUpdateMode::Cumulative);
        }
        _ => return Err(fail("expected failed TurnCompleted")),
    }
    let session = replay_events(&turn_id_401, &events)?;
    let turn = find_turn(&session, &turn_id_401)?;
    assert_eq!(turn.status, TurnStatus::Failed);

    let body_500 = json!({
        "error": {
            "message": "upstream exploded",
            "type": "server_error"
        }
    })
    .to_string();
    let turn_id_500 = TurnId::new("turn-500");
    let (recorded, events) = run_stream_with_response(
        "500 Internal Server Error",
        body_500,
        None,
        simple_request("turn-500", "hello"),
    )
    .await?;
    assert_eq!(recorded.len(), 1);
    assert!(recorded[0].header("authorization").is_none());
    let error_event = events
        .first()
        .ok_or_else(|| fail("missing 500 error event"))?;
    match &error_event.payload {
        EventPayload::Error {
            error: CoreError::InvalidInput { reason },
            ..
        } => {
            assert!(reason.contains("500"));
            assert!(reason.contains("upstream exploded"));
            assert!(reason.len() <= MAX_ERROR_DETAIL_BYTES);
        }
        _ => return Err(fail("expected structured 500 error event")),
    }
    let terminal = events.last().ok_or_else(|| fail("missing 500 terminal"))?;
    match &terminal.payload {
        EventPayload::TurnCompleted {
            status,
            stop_reason,
            ..
        } => {
            assert_eq!(*status, TurnTerminalStatus::Failed);
            assert_eq!(stop_reason.kind, StopReasonKind::Error);
            assert_eq!(stop_reason.raw.as_deref(), Some("http_500"));
        }
        _ => return Err(fail("expected failed 500 TurnCompleted")),
    }
    let session = replay_events(&turn_id_500, &events)?;
    assert_eq!(
        find_turn(&session, &turn_id_500)?.status,
        TurnStatus::Failed
    );

    let huge_body = "x".repeat(MAX_ERROR_BODY_BYTES + 4096);
    let turn_id_huge = TurnId::new("turn-huge-error");
    let (_, events) = run_stream_with_response(
        "502 Bad Gateway",
        huge_body,
        None,
        simple_request("turn-huge-error", "hello"),
    )
    .await?;
    let error_event = events
        .first()
        .ok_or_else(|| fail("missing huge error event"))?;
    match &error_event.payload {
        EventPayload::Error {
            error: CoreError::InvalidInput { reason },
            ..
        } => {
            assert!(reason.contains("502"));
            assert!(reason.len() <= MAX_ERROR_DETAIL_BYTES);
        }
        _ => return Err(fail("expected bounded huge error event")),
    }
    assert!(events.last().is_some_and(|event| matches!(
        event.payload,
        EventPayload::TurnCompleted {
            status: TurnTerminalStatus::Failed,
            ..
        }
    )));
    let session = replay_events(&turn_id_huge, &events)?;
    assert_eq!(
        find_turn(&session, &turn_id_huge)?.status,
        TurnStatus::Failed
    );
    Ok(())
});

async_test!(
    http_200_sse_error_event_and_eof_without_finish_reason_fail_cleanly,
    {
        let error_chunks = vec![sse_data(&json!({
            "error": {"message": "rate limited", "type": "rate_limit_error", "code": "rate_limit"}
        }))];
        let turn_id_error = TurnId::new("turn-sse-error");
        let (_, events) = run_stream_with_sse_chunks(
            error_chunks,
            Duration::ZERO,
            None,
            simple_request("turn-sse-error", "hello"),
        )
        .await?;
        let error_event = events
            .first()
            .ok_or_else(|| fail("missing SSE error event"))?;
        match &error_event.payload {
            EventPayload::Error {
                error: CoreError::InvalidInput { reason },
                ..
            } => {
                assert!(reason.contains("provider error"));
                assert!(reason.contains("rate limited"));
            }
            _ => return Err(fail("expected structured provider error event")),
        }
        let terminal = events
            .last()
            .ok_or_else(|| fail("missing SSE error terminal"))?;
        match &terminal.payload {
            EventPayload::TurnCompleted {
                status,
                stop_reason,
                ..
            } => {
                assert_eq!(*status, TurnTerminalStatus::Failed);
                assert_eq!(stop_reason.kind, StopReasonKind::Error);
                assert_eq!(stop_reason.source, StopReasonSource::Provider);
                assert_eq!(stop_reason.raw.as_deref(), Some("rate_limit"));
            }
            _ => return Err(fail("expected failed SSE error TurnCompleted")),
        }
        let session = replay_events(&turn_id_error, &events)?;
        assert_eq!(
            find_turn(&session, &turn_id_error)?.status,
            TurnStatus::Failed
        );

        let eof_chunks = vec![sse_data(&json!({
            "choices": [{"index": 0, "delta": {"content": "partial"}}]
        }))];
        let turn_id_eof = TurnId::new("turn-sse-eof");
        let (_, events) = run_stream_with_sse_chunks(
            eof_chunks,
            Duration::ZERO,
            None,
            simple_request("turn-sse-eof", "hello"),
        )
        .await?;
        let error_event = events
            .iter()
            .find(|event| {
                matches!(
                    &event.payload,
                    EventPayload::Error {
                        error: CoreError::InvalidInput { .. },
                        ..
                    }
                )
            })
            .ok_or_else(|| fail("missing EOF error event"))?;
        match &error_event.payload {
            EventPayload::Error {
                error: CoreError::InvalidInput { reason },
                ..
            } => assert!(reason.contains("finish_reason")),
            _ => return Err(fail("expected EOF error event")),
        }
        let terminal = events.last().ok_or_else(|| fail("missing EOF terminal"))?;
        match &terminal.payload {
            EventPayload::TurnCompleted {
                status,
                stop_reason,
                ..
            } => {
                assert_eq!(*status, TurnTerminalStatus::Failed);
                assert_eq!(stop_reason.kind, StopReasonKind::Error);
                assert_eq!(stop_reason.source, StopReasonSource::Local);
                assert_eq!(
                    stop_reason.raw.as_deref(),
                    Some("eof_without_finish_reason")
                );
            }
            _ => return Err(fail("expected failed EOF TurnCompleted")),
        }
        let session = replay_events(&turn_id_eof, &events)?;
        assert_eq!(
            find_turn(&session, &turn_id_eof)?.status,
            TurnStatus::Failed
        );

        let abrupt_server = MockServer::start(|_request, stream| async move {
        let mut stream = stream;
        let partial = sse_data(&json!({
            "choices": [{"index": 0, "delta": {"content": "truncated"}}]
        }));
        let declared = partial.len() + 100;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {declared}\r\nConnection: close\r\n\r\n"
        );
        let _ = stream.write_all(response.as_bytes()).await;
        let _ = stream.write_all(partial.as_bytes()).await;
        let _ = stream.flush().await;
    })
    .await?;
        let model = default_model()?;
        let turn_id_abrupt = TurnId::new("turn-sse-abrupt");
        let events = run_stream(
            &model,
            &abrupt_server.base_url,
            simple_request("turn-sse-abrupt", "hello"),
            None,
        )
        .await?;
        let error_event = events
            .iter()
            .find(|event| {
                matches!(
                    &event.payload,
                    EventPayload::Error {
                        error: CoreError::InvalidInput { .. },
                        ..
                    }
                )
            })
            .ok_or_else(|| fail("missing abrupt EOF error event"))?;
        match &error_event.payload {
            EventPayload::Error {
                error: CoreError::InvalidInput { reason },
                ..
            } => {
                assert!(
                    reason.contains("stream read failed") || reason.contains("finish_reason"),
                    "unexpected abrupt EOF reason: {reason}"
                );
            }
            _ => return Err(fail("expected abrupt EOF error event")),
        }
        let terminal = events
            .last()
            .ok_or_else(|| fail("missing abrupt EOF terminal"))?;
        match &terminal.payload {
            EventPayload::TurnCompleted {
                status,
                stop_reason,
                ..
            } => {
                assert_eq!(*status, TurnTerminalStatus::Failed);
                assert_eq!(stop_reason.kind, StopReasonKind::Error);
                assert_eq!(stop_reason.source, StopReasonSource::Local);
            }
            _ => return Err(fail("expected failed abrupt EOF TurnCompleted")),
        }
        let session = replay_events(&turn_id_abrupt, &events)?;
        assert_eq!(
            find_turn(&session, &turn_id_abrupt)?.status,
            TurnStatus::Failed
        );
        Ok(())
    }
);

async_test!(mid_stream_cancel_drops_stream_and_emits_interrupted_turn, {
    let server = MockServer::start(|_request, stream| async move {
        let mut stream = stream;
        if write_chunked_headers(&mut stream, "200 OK", "text/event-stream")
            .await
            .is_err()
        {
            return;
        }
        let first = sse_data(&json!({
            "choices": [{"index": 0, "delta": {"content": "partial"}}]
        }));
        if write_chunk(&mut stream, first.as_bytes()).await.is_err() {
            return;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        let _ = finish_chunks(&mut stream).await;
    })
    .await?;

    let model = default_model()?;
    let turn_id = TurnId::new("turn-cancel");
    let (sender, mut receiver) = mpsc::channel(32);
    let (cancel_sender, cancel_receiver) = watch::channel(false);
    let stream_future = model.stream_turn(
        &server.base_url,
        simple_request("turn-cancel", "hello"),
        None,
        cancel_receiver,
        sender,
    );
    let consume_future = async {
        let mut events = Vec::new();
        let mut cancelled = false;
        while let Some(event) = receiver.recv().await {
            let is_delta = matches!(event.payload, EventPayload::BlockDelta { .. });
            let is_terminal = matches!(event.payload, EventPayload::TurnCompleted { .. });
            events.push(event);
            if is_delta && !cancelled {
                cancelled = true;
                cancel_sender
                    .send(true)
                    .map_err(|_| fail("failed to signal cancellation"))?;
            }
            if is_terminal {
                break;
            }
        }
        Ok::<Vec<ReducedEvent>, Box<dyn Error>>(events)
    };
    let outcomes = tokio::time::timeout(Duration::from_secs(2), async {
        let (stream_result, events_result) = join(stream_future, consume_future).await;
        (stream_result, events_result)
    })
    .await
    .map_err(|_| fail("mid-stream cancel did not complete promptly"))?;
    let (stream_result, events_result) = outcomes;
    stream_result?;
    let events = events_result?;

    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::BlockDelta {
            delta: BlockDelta::TextDelta { text },
            ..
        } if text == "partial"
    )));
    assert!(events.iter().all(|event| !matches!(
        &event.payload,
        EventPayload::TurnCompleted {
            status: TurnTerminalStatus::Completed,
            ..
        }
    )));
    let terminal = events
        .last()
        .ok_or_else(|| fail("missing cancel terminal"))?;
    match &terminal.payload {
        EventPayload::TurnCompleted {
            turn_id: completed_turn,
            status,
            stop_reason,
            ..
        } => {
            assert_eq!(completed_turn, &turn_id);
            assert_eq!(*status, TurnTerminalStatus::Interrupted);
            assert_eq!(stop_reason.kind, StopReasonKind::Interrupted);
            assert_eq!(stop_reason.source, StopReasonSource::Local);
            assert_eq!(stop_reason.raw.as_deref(), Some("local_interrupt"));
        }
        _ => return Err(fail("expected Interrupted TurnCompleted")),
    }
    let session = replay_events(&turn_id, &events)?;
    assert_eq!(session.status, SessionStatus::Idle);
    let turn = find_turn(&session, &turn_id)?;
    assert_eq!(turn.status, TurnStatus::Interrupted);
    assert!(turn.items.iter().all(|item| item.status.is_terminal()));
    let recorded = server.recorded().await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].path, "/chat/completions");
    Ok(())
});

async_test!(list_models_parses_provider_quirks_and_bounds_body, {
    let openai_body = json!({
        "object": "list",
        "data": [
            {"id": "gpt-4o", "object": "model", "created": 1_715_367_049_u64, "owned_by": "openai"},
            {"id": "gpt-4o-mini", "name": "GPT-4o mini", "object": "model", "created": 1_721_172_741_u64, "owned_by": "openai"},
            {"id": "openrouter/auto", "name": "Auto Router", "owned_by": "openrouter"}
        ]
    })
    .to_string();
    let server = MockServer::start(move |_request, stream| {
        let body = openai_body.clone();
        async move {
            let mut stream = stream;
            let _ = write_json_response(&mut stream, "200 OK", &body).await;
        }
    })
    .await?;
    let model = default_model()?;
    let endpoint = format!("{}/v1/", server.base_url);
    let models = model
        .list_models(&endpoint, Some("sk-models-secret"))
        .await?;
    assert_eq!(
        models,
        vec![
            ModelInfo {
                id: "gpt-4o".to_owned(),
                display_name: None,
                owned_by: Some("openai".to_owned()),
                created: Some(1_715_367_049),
            },
            ModelInfo {
                id: "gpt-4o-mini".to_owned(),
                display_name: Some("GPT-4o mini".to_owned()),
                owned_by: Some("openai".to_owned()),
                created: Some(1_721_172_741),
            },
            ModelInfo {
                id: "openrouter/auto".to_owned(),
                display_name: Some("Auto Router".to_owned()),
                owned_by: Some("openrouter".to_owned()),
                created: None,
            },
        ]
    );
    let recorded = server.recorded().await;
    assert_eq!(recorded.len(), 1);
    let request = recorded
        .first()
        .ok_or_else(|| fail("missing models request"))?;
    assert_eq!(request.method, "GET");
    assert_eq!(request.path, "/v1/models");
    assert_eq!(
        request.header("authorization"),
        Some("Bearer sk-models-secret")
    );
    assert_eq!(request.header("accept"), Some("application/json"));

    let ollama_body = json!({
        "models": [
            {"name": "llama3.2:latest", "model": "llama3.2:latest", "modified_at": "2026-01-01T00:00:00Z", "size": 12_345},
            {"name": "qwen2.5:7b", "model": "qwen2.5:7b"},
            {"name": "mistral:7b"}
        ]
    })
    .to_string();
    let ollama_server = MockServer::start(move |_request, stream| {
        let body = ollama_body.clone();
        async move {
            let mut stream = stream;
            let _ = write_json_response(&mut stream, "200 OK", &body).await;
        }
    })
    .await?;
    let ollama_models = model.list_models(&ollama_server.base_url, None).await?;
    assert_eq!(
        ollama_models,
        vec![
            ModelInfo {
                id: "llama3.2:latest".to_owned(),
                display_name: None,
                owned_by: None,
                created: None,
            },
            ModelInfo {
                id: "qwen2.5:7b".to_owned(),
                display_name: None,
                owned_by: None,
                created: None,
            },
            ModelInfo {
                id: "mistral:7b".to_owned(),
                display_name: None,
                owned_by: None,
                created: None,
            },
        ]
    );
    let recorded = ollama_server.recorded().await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].method, "GET");
    assert_eq!(recorded[0].path, "/models");
    assert!(recorded[0].header("authorization").is_none());

    let huge_server = MockServer::start(|_request, stream| async move {
        let mut stream = stream;
        if write_chunked_headers(&mut stream, "200 OK", "application/json")
            .await
            .is_err()
        {
            return;
        }
        let chunk = vec![b' '; 16 * 1024];
        let mut written = 0usize;
        while written <= MAX_MODELS_BODY_BYTES + 16 * 1024 {
            if write_chunk(&mut stream, &chunk).await.is_err() {
                return;
            }
            written += chunk.len();
        }
        let _ = finish_chunks(&mut stream).await;
    })
    .await?;
    let result = model.list_models(&huge_server.base_url, None).await;
    assert!(matches!(
        result,
        Err(ChatModelError::ResponseTooLarge { limit }) if limit == MAX_MODELS_BODY_BYTES
    ));
    let recorded = huge_server.recorded().await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].method, "GET");
    Ok(())
});

fn history_item(id: &str, kind: ItemKind, status: ItemStatus, blocks: Vec<Block>) -> Item {
    Item {
        id: ItemId::new(id),
        provider_item_id: None,
        kind,
        status,
        blocks,
    }
}

async_test!(
    converts_multi_turn_history_with_tools_skipping_ui_only_blocks,
    {
        let thread_id = ThreadId::new("thread-history");
        let model_ref = ModelRef::new(ProviderInstanceId::new("provider-history"), "test-model");
        let turns = vec![
            Turn {
                id: TurnId::new("turn-history-1"),
                thread_id: thread_id.clone(),
                model: model_ref.clone(),
                status: TurnStatus::Completed,
                items: vec![
                    history_item(
                        "item-1",
                        ItemKind::UserMessage,
                        ItemStatus::Completed,
                        vec![Block::Text {
                            text: "Read src/lib.rs".to_owned(),
                        }],
                    ),
                    history_item(
                        "item-2",
                        ItemKind::Thinking,
                        ItemStatus::Completed,
                        vec![Block::Thinking {
                            text: "hidden reasoning".to_owned(),
                            redacted: false,
                        }],
                    ),
                    history_item(
                        "item-3",
                        ItemKind::AssistantMessage,
                        ItemStatus::Completed,
                        vec![
                            Block::Text {
                                text: "Checking.".to_owned(),
                            },
                            Block::RedactedOutput {
                                summary: "secret redacted summary".to_owned(),
                                original_bytes: 99,
                            },
                            Block::Error {
                                code: "ui".to_owned(),
                                message: "boom error block".to_owned(),
                                recoverable: true,
                            },
                            Block::DiffSummary {
                                path: "src/lib.rs".to_owned(),
                                added_lines: 1,
                                removed_lines: 0,
                                summary: "secret diff summary".to_owned(),
                            },
                        ],
                    ),
                    history_item(
                        "item-4",
                        ItemKind::ToolCall,
                        ItemStatus::Completed,
                        vec![Block::ToolUse {
                            tool_call_id: ToolCallId::new("call_1"),
                            name: "read".to_owned(),
                            arguments_json: "{\"path\":\"src/lib.rs\"}".to_owned(),
                            arguments_complete: true,
                            sandbox_owner: SandboxOwner::Echobot,
                        }],
                    ),
                    history_item(
                        "item-5",
                        ItemKind::ToolResult,
                        ItemStatus::Completed,
                        vec![Block::ToolResult {
                            tool_call_id: ToolCallId::new("call_1"),
                            output: "fn main() {}".to_owned(),
                            is_error: false,
                            redacted: false,
                            sandbox_owner: SandboxOwner::Echobot,
                        }],
                    ),
                    history_item(
                        "item-6",
                        ItemKind::Error,
                        ItemStatus::Failed,
                        vec![Block::Error {
                            code: "upstream".to_owned(),
                            message: "secret error detail".to_owned(),
                            recoverable: true,
                        }],
                    ),
                    history_item(
                        "item-7",
                        ItemKind::ApprovalPrompt,
                        ItemStatus::Completed,
                        vec![Block::ApprovalPrompt {
                            tool_call_id: ToolCallId::new("call_1"),
                            tool_name: "read".to_owned(),
                            arguments_json: "{}".to_owned(),
                            sandbox_owner: SandboxOwner::Echobot,
                            state: ApprovalPromptState::AcceptedOnce,
                        }],
                    ),
                    history_item(
                        "item-8",
                        ItemKind::AssistantMessage,
                        ItemStatus::Completed,
                        vec![Block::RedactedOutput {
                            summary: "only redacted".to_owned(),
                            original_bytes: 42,
                        }],
                    ),
                ],
                usage: Usage::default(),
                stop_reason: Some(StopReason::end_turn(Some("stop".to_owned()))),
                started_seq: Seq::new(1),
                completed_seq: Some(Seq::new(2)),
            },
            Turn {
                id: TurnId::new("turn-history-2"),
                thread_id: thread_id.clone(),
                model: model_ref,
                status: TurnStatus::Completed,
                items: vec![history_item(
                    "item-9",
                    ItemKind::UserMessage,
                    ItemStatus::Completed,
                    vec![Block::Text {
                        text: "Thanks".to_owned(),
                    }],
                )],
                usage: Usage::default(),
                stop_reason: Some(StopReason::end_turn(Some("stop".to_owned()))),
                started_seq: Seq::new(3),
                completed_seq: Some(Seq::new(4)),
            },
        ];

        let converted = serde_json::to_value(convert_turns_to_messages(&turns))?;
        assert_eq!(
            converted,
            json!([
                {"role": "user", "content": "Read src/lib.rs"},
                {
                    "role": "assistant",
                    "content": "Checking.",
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {
                            "name": "read",
                            "arguments": "{\"path\":\"src/lib.rs\"}"
                        }
                    }]
                },
                {"role": "tool", "tool_call_id": "call_1", "content": "fn main() {}"},
                {"role": "user", "content": "Thanks"}
            ])
        );
        let serialized = converted.to_string();
        for forbidden in [
            "hidden reasoning",
            "secret redacted summary",
            "boom error block",
            "secret diff summary",
            "secret error detail",
            "only redacted",
        ] {
            assert!(!serialized.contains(forbidden));
        }

        let mut request = ChatModelRequest::new(
            TurnId::new("turn-wire"),
            "test-model",
            convert_turns_to_messages(&turns),
        );
        request.system_instructions = Some("You are precise.".to_owned());
        let wire = serde_json::to_value(build_wire_messages(&request))?;
        assert_eq!(wire.as_array().map(Vec::len), Some(5));
        let system_message = json!({"role": "system", "content": "You are precise."});
        assert_eq!(wire.get(0), Some(&system_message));
        let from_turns = ChatModelRequest::from_turns(
            TurnId::new("turn-from-turns"),
            "test-model",
            &turns,
            Some("System".to_owned()),
        );
        assert_eq!(from_turns.messages.len(), 4);
        assert_eq!(from_turns.system_instructions.as_deref(), Some("System"));

        let model_arc: Arc<dyn ChatModel> = Arc::new(default_model()?);
        assert_eq!(model_arc.capabilities(), Capabilities::chat_model_default());
        Ok(())
    }
);
