use std::collections::VecDeque;
use std::error::Error;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use app::chat_model::{ChatModel, ChatModelError, ChatModelFuture, ChatModelRequest, ModelInfo};
use app::runtime::{EventBatch, RuntimeConfig, RuntimeError, RuntimeHandle, ThreadSubscription};
use app::secrets::{MemorySecretStore, SecretValue};
use app::store::{AgentSpec, Store};
use core::protocol::{
    AgentId, Block, BlockDelta, Capabilities, CoreError, Cursor, Event, EventId, EventPayload,
    ItemId, ItemKind, ItemTerminalStatus, ModelRef, ProviderInstance, ProviderInstanceId,
    ProviderKind, Seq, StopReason, StopReasonKind, StopReasonSource, ThreadId, TurnId,
    TurnTerminalStatus, Usage, UsageUpdateMode,
};
use core::reducers::ReducedEvent;
use tokio::sync::{mpsc, watch};

type TestResult = Result<(), Box<dyn Error>>;

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);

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

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Result<Self, Box<dyn Error>> {
        let unique = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "echobot-runtime-test-{}-{label}-{unique}",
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
}

impl Drop for TempDir {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.path));
    }
}

#[derive(Clone)]
enum Step {
    Emit(EventPayload),
    Delay(Duration),
    WaitForCancel,
    FailModel(String),
}

struct StreamCall {
    api_key: Option<String>,
}

struct ListCall {
    endpoint: String,
    api_key: Option<String>,
}

struct FakeChatModel {
    scripts: Mutex<VecDeque<Vec<Step>>>,
    list_results: Mutex<VecDeque<Result<Vec<ModelInfo>, ChatModelError>>>,
    stream_calls: Mutex<Vec<StreamCall>>,
    list_calls: Mutex<Vec<ListCall>>,
}

impl FakeChatModel {
    fn new() -> Self {
        Self {
            scripts: Mutex::new(VecDeque::new()),
            list_results: Mutex::new(VecDeque::new()),
            stream_calls: Mutex::new(Vec::new()),
            list_calls: Mutex::new(Vec::new()),
        }
    }

    fn push_script(&self, steps: Vec<Step>) {
        lock(&self.scripts).push_back(steps);
    }

    fn push_list_result(&self, result: Result<Vec<ModelInfo>, ChatModelError>) {
        lock(&self.list_results).push_back(result);
    }

    fn last_stream_api_key(&self) -> Option<String> {
        lock(&self.stream_calls)
            .last()
            .and_then(|call| call.api_key.clone())
    }

    fn last_list_call(&self) -> Option<(String, Option<String>)> {
        lock(&self.list_calls)
            .last()
            .map(|call| (call.endpoint.clone(), call.api_key.clone()))
    }
}

impl ChatModel for FakeChatModel {
    fn capabilities(&self) -> Capabilities {
        Capabilities::chat_model_default()
    }

    fn stream_turn<'a>(
        &'a self,
        endpoint: &'a str,
        request: ChatModelRequest,
        api_key: Option<&'a str>,
        mut cancel: watch::Receiver<bool>,
        sink: mpsc::Sender<ReducedEvent>,
    ) -> ChatModelFuture<'a, Result<(), ChatModelError>> {
        Box::pin(async move {
            {
                let mut calls = lock(&self.stream_calls);
                calls.push(StreamCall {
                    api_key: api_key.map(str::to_owned),
                });
            }
            let _ = (endpoint, &request);
            let script = lock(&self.scripts).pop_front();
            let Some(steps) = script else {
                return Ok(());
            };
            let mut index = 0usize;
            for step in steps {
                match step {
                    Step::Emit(payload) => {
                        index += 1;
                        let event = ReducedEvent {
                            id: EventId::new(format!("fake-{}-{index}", request.turn_id.as_str())),
                            payload,
                        };
                        sink.send(event)
                            .await
                            .map_err(|_| ChatModelError::SinkClosed)?;
                    }
                    Step::Delay(duration) => {
                        tokio::time::sleep(duration).await;
                        if *cancel.borrow() {
                            return Ok(());
                        }
                    }
                    Step::WaitForCancel => loop {
                        if *cancel.borrow() {
                            return Ok(());
                        }
                        if cancel.changed().await.is_err() {
                            return Ok(());
                        }
                    },
                    Step::FailModel(message) => {
                        return Err(ChatModelError::Transport { message });
                    }
                }
            }
            Ok(())
        })
    }

    fn list_models<'a>(
        &'a self,
        endpoint: &'a str,
        api_key: Option<&'a str>,
    ) -> ChatModelFuture<'a, Result<Vec<ModelInfo>, ChatModelError>> {
        Box::pin(async move {
            {
                let mut calls = lock(&self.list_calls);
                calls.push(ListCall {
                    endpoint: endpoint.to_owned(),
                    api_key: api_key.map(str::to_owned),
                });
            }
            let outcome = lock(&self.list_results).pop_front();
            match outcome {
                Some(result) => result,
                None => Ok(Vec::new()),
            }
        })
    }
}

fn item_started(turn_id: &TurnId, item_id: &ItemId) -> Step {
    Step::Emit(EventPayload::ItemStarted {
        turn_id: turn_id.clone(),
        item_id: item_id.clone(),
        provider_item_id: None,
        kind: ItemKind::AssistantMessage,
    })
}

fn text_delta(turn_id: &TurnId, item_id: &ItemId, text: &str) -> Step {
    Step::Emit(EventPayload::BlockDelta {
        turn_id: turn_id.clone(),
        item_id: item_id.clone(),
        block_index: 0,
        delta: BlockDelta::TextDelta {
            text: text.to_owned(),
        },
    })
}

fn item_completed(turn_id: &TurnId, item_id: &ItemId, text: String) -> Step {
    Step::Emit(EventPayload::ItemCompleted {
        turn_id: turn_id.clone(),
        item_id: item_id.clone(),
        provider_item_id: None,
        kind: ItemKind::AssistantMessage,
        status: ItemTerminalStatus::Completed,
        blocks: vec![Block::Text { text }],
    })
}

fn turn_completed(
    turn_id: &TurnId,
    status: TurnTerminalStatus,
    stop_reason: StopReason,
    output_tokens: u64,
) -> Step {
    Step::Emit(EventPayload::TurnCompleted {
        turn_id: turn_id.clone(),
        status,
        stop_reason,
        usage: Usage {
            input_tokens: 10,
            output_tokens,
            cached_input_tokens: 0,
            reasoning_tokens: 0,
            total_tokens: 10 + output_tokens,
        },
        usage_mode: UsageUpdateMode::Cumulative,
    })
}

fn assistant_script(turn: &str, tokens: &[String]) -> Vec<Step> {
    let turn_id = TurnId::new(turn);
    let item_id = ItemId::new(format!("{turn}:message"));
    let mut steps = Vec::new();
    steps.push(item_started(&turn_id, &item_id));
    for token in tokens {
        steps.push(text_delta(&turn_id, &item_id, token));
    }
    let full = tokens.concat();
    steps.push(item_completed(&turn_id, &item_id, full));
    steps.push(turn_completed(
        &turn_id,
        TurnTerminalStatus::Completed,
        StopReason::from_raw("stop"),
        tokens.len() as u64,
    ));
    steps
}

fn provider_instance(
    id: &str,
    kind: ProviderKind,
    display_name: &str,
    endpoint: Option<&str>,
) -> ProviderInstance {
    ProviderInstance {
        id: ProviderInstanceId::new(id),
        kind,
        display_name: display_name.to_owned(),
        endpoint: endpoint.map(str::to_owned),
    }
}

fn agent_spec(provider: &ProviderInstanceId) -> AgentSpec {
    AgentSpec {
        name: "Test Agent".to_owned(),
        workspace_root: "/workspace/test".to_owned(),
        instructions: "Reply precisely.".to_owned(),
        default_provider_id: Some(provider.clone()),
        default_model_id: Some("test-model".to_owned()),
    }
}

async fn collect_turn_until_completed(
    subscription: &mut ThreadSubscription,
    turn_id: &TurnId,
    timeout: Duration,
) -> Result<Vec<Event>, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut events = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(fail("timed out collecting turn events"));
        }
        let batch: EventBatch = match tokio::time::timeout(remaining, subscription.recv()).await {
            Ok(Some(batch)) => batch,
            Ok(None) => return Err(fail("subscription closed while collecting turn")),
            Err(_) => return Err(fail("timed out waiting for batch")),
        };
        let mut done = false;
        for event in batch.events {
            if let EventPayload::TurnCompleted {
                turn_id: completed, ..
            } = &event.payload
                && completed == turn_id
            {
                done = true;
            }
            events.push(event);
        }
        if done {
            return Ok(events);
        }
    }
}

fn assert_no_secret_in_events(events: &[Event], secrets: &[&str]) -> Result<(), Box<dyn Error>> {
    for event in events {
        let json = serde_json::to_string(event)?;
        let debug = format!("{event:?}");
        for secret in secrets {
            if json.contains(secret) || debug.contains(secret) {
                return Err(fail("secret leaked in emitted event"));
            }
        }
    }
    Ok(())
}

fn assert_bytes_absent(path: &Path, needle: &str) -> Result<(), Box<dyn Error>> {
    let needle_bytes = needle.as_bytes();
    if needle_bytes.is_empty() {
        return Ok(());
    }
    let mut candidates = vec![path.to_path_buf()];
    for suffix in ["-wal", "-shm"] {
        let mut os = path.as_os_str().to_os_string();
        os.push(suffix);
        candidates.push(PathBuf::from(os));
    }
    for candidate in candidates {
        match std::fs::read(&candidate) {
            Ok(bytes) => {
                if bytes
                    .windows(needle_bytes.len())
                    .any(|window| window == needle_bytes)
                {
                    return Err(fail("secret bytes found in sqlite file"));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn assert_zero_thread_rows(db_path: &Path, thread_id: &ThreadId) -> TestResult {
    let connection = rusqlite::Connection::open(db_path)?;
    let thread_count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM threads WHERE id = ?1",
        rusqlite::params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    let event_count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM thread_events WHERE thread_id = ?1",
        rusqlite::params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    let snapshot_count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM thread_snapshots WHERE thread_id = ?1",
        rusqlite::params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    let turn_count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM turns WHERE thread_id = ?1",
        rusqlite::params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    let item_count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM items WHERE thread_id = ?1",
        rusqlite::params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    assert_eq!(thread_count, 0);
    assert_eq!(event_count, 0);
    assert_eq!(snapshot_count, 0);
    assert_eq!(turn_count, 0);
    assert_eq!(item_count, 0);
    Ok(())
}

fn assert_contiguous_sequence(events: &[Event]) -> Result<(), Box<dyn Error>> {
    let Some(first) = events.first() else {
        return Ok(());
    };
    let base = first.seq.as_u64();
    for (offset, event) in events.iter().enumerate() {
        let expected = base.saturating_add(offset as u64);
        if event.seq.as_u64() != expected {
            return Err(fail(&format!(
                "event sequence gap or duplicate: expected {expected}, got {}",
                event.seq.as_u64()
            )));
        }
    }
    Ok(())
}

fn assert_one_contiguous_sequence(events: &[Event]) -> Result<(), Box<dyn Error>> {
    for (offset, event) in events.iter().enumerate() {
        let expected = 1u64.saturating_add(offset as u64);
        if event.seq.as_u64() != expected {
            return Err(fail(&format!(
                "event sequence gap or duplicate: expected {expected}, got {}",
                event.seq.as_u64()
            )));
        }
    }
    Ok(())
}

fn assert_runtime_send_sync_clone<T: Send + Sync + Clone>() {}

#[test]
fn runtime_config_clamps_window_and_batch_thresholds() -> TestResult {
    assert_runtime_send_sync_clone::<RuntimeHandle>();
    let default = RuntimeConfig::default().validated();
    assert_eq!(default.delta_coalesce_window, Duration::from_millis(25));
    let low = RuntimeConfig::new()
        .with_delta_coalesce_window(Duration::from_millis(1))
        .with_max_batch_events(0)
        .with_snapshot_compaction_threshold(0)
        .validated();
    assert_eq!(low.delta_coalesce_window, Duration::from_millis(16));
    assert_eq!(low.max_batch_events, 1);
    assert_eq!(low.snapshot_compaction_threshold, 1);
    let high = RuntimeConfig::new()
        .with_delta_coalesce_window(Duration::from_millis(500))
        .validated();
    assert_eq!(high.delta_coalesce_window, Duration::from_millis(50));
    Ok(())
}

async_test!(
    runtime_end_to_end_redaction_coalescing_and_restart_resume,
    {
        let temp = TempDir::new("end-to-end")?;
        let db_path = temp.db_path();
        let secrets = Arc::new(MemorySecretStore::new());
        let fake = Arc::new(FakeChatModel::new());
        let config = RuntimeConfig::new()
            .with_delta_coalesce_window(Duration::from_millis(50))
            .with_max_batch_events(64)
            .with_snapshot_compaction_threshold(512);
        let runtime = RuntimeHandle::new(
            Store::open(&db_path)?,
            secrets.clone(),
            fake.clone(),
            config,
        );
        assert_eq!(
            runtime.config().delta_coalesce_window,
            Duration::from_millis(50)
        );
        assert_eq!(
            runtime.secret_store_backend_kind(),
            app::secrets::SecretBackendKind::Memory
        );
        assert_eq!(
            runtime.secret_store_status(),
            app::secrets::SecretStoreStatus::MemoryReady
        );

        let provider_id = ProviderInstanceId::new("openai-main");
        let provider = provider_instance(
            "openai-main",
            ProviderKind::OpenAiCompatible,
            "OpenAI Test",
            Some("https://api.example.com/v1"),
        );
        let stored = runtime.upsert_provider(&provider)?;
        assert!(!stored.has_credential);
        assert_eq!(stored.masked_last4, None);
        assert_eq!(runtime.list_providers()?.len(), 1);
        assert_eq!(
            runtime.get_provider(&provider_id)?.map(|row| row.instance),
            Some(provider.clone())
        );

        let raw_key = "SecretKeyValue_9876543210";
        let bearer_token = "opaqueBearerToken_ABC123456789";
        let split = 12usize;
        let (key_prefix, key_suffix) = raw_key.split_at(split);
        let masked = runtime.set_provider_secret(&provider_id, raw_key)?;
        assert_eq!(masked.to_string(), "••••3210");
        assert_eq!(
            runtime
                .describe_provider_secret(&provider_id)?
                .map(|m| m.to_string()),
            Some("••••3210".to_owned())
        );
        let stored = runtime
            .get_provider(&provider_id)?
            .ok_or_else(|| fail("provider row missing"))?;
        assert!(stored.has_credential);
        assert_eq!(stored.masked_last4.as_deref(), Some("3210"));
        assert_bytes_absent(&db_path, raw_key)?;
        assert_bytes_absent(&db_path, bearer_token)?;

        let agent_id = AgentId::new("agent-1");
        let spec = agent_spec(&provider_id);
        let agent = runtime.create_agent(&agent_id, &spec)?;
        assert_eq!(agent.name, "Test Agent");
        assert_eq!(runtime.list_agents()?.len(), 1);
        assert_eq!(
            runtime.get_agent(&agent_id)?.map(|row| row.id),
            Some(agent_id.clone())
        );

        let thread_id = ThreadId::new("thread-1");
        let model = ModelRef::new(provider_id.clone(), "test-model");
        let thread = runtime.create_thread(&thread_id, &agent_id, "Initial", &model)?;
        assert_eq!(thread.title, "Initial");
        assert_eq!(runtime.list_threads(&agent_id)?.len(), 1);
        let renamed = runtime.rename_thread(&thread_id, "Renamed")?;
        assert_eq!(renamed.title, "Renamed");

        let (resume, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
        assert_eq!(resume.snapshot.snapshot_seq, Seq::ZERO);
        assert_eq!(resume.last_seq, Seq::ZERO);
        assert!(resume.events.is_empty());

        let turn_one = TurnId::new("turn-1");
        let item_one = ItemId::new("turn-1:message");
        let full_text = format!("Hello {raw_key} and Bearer {bearer_token} done.");
        let secret_script = vec![
            item_started(&turn_one, &item_one),
            text_delta(&turn_one, &item_one, "Hello "),
            text_delta(&turn_one, &item_one, key_prefix),
            Step::Delay(Duration::from_millis(70)),
            text_delta(&turn_one, &item_one, key_suffix),
            text_delta(&turn_one, &item_one, " and Bearer "),
            Step::Delay(Duration::from_millis(70)),
            text_delta(&turn_one, &item_one, bearer_token),
            text_delta(&turn_one, &item_one, " done."),
            item_completed(&turn_one, &item_one, full_text),
            turn_completed(
                &turn_one,
                TurnTerminalStatus::Completed,
                StopReason::from_raw("stop"),
                7,
            ),
        ];
        fake.push_script(secret_script);

        runtime
            .start_turn(
                &thread_id,
                turn_one.clone(),
                vec![Block::Text {
                    text: "Please answer.".to_owned(),
                }],
            )
            .await?;
        let events_one =
            collect_turn_until_completed(&mut subscription, &turn_one, Duration::from_secs(5))
                .await?;
        assert_eq!(fake.last_stream_api_key().as_deref(), Some(raw_key));
        assert_no_secret_in_events(&events_one, &[raw_key, bearer_token])?;
        assert_one_contiguous_sequence(&events_one)?;
        let completed_item = events_one
            .iter()
            .find_map(|event| match &event.payload {
                EventPayload::ItemCompleted {
                    turn_id: id,
                    kind,
                    blocks,
                    ..
                } if id == &turn_one && *kind == ItemKind::AssistantMessage => Some(blocks.clone()),
                _ => None,
            })
            .ok_or_else(|| fail("missing item completion event"))?;
        let completed_text = completed_item
            .iter()
            .find_map(|block| match block {
                Block::Text { text } => Some(text.clone()),
                _ => None,
            })
            .ok_or_else(|| fail("missing text block"))?;
        assert!(completed_text.contains("[REDACTED]"));
        assert!(!completed_text.contains(raw_key));
        assert!(!completed_text.contains(bearer_token));

        let resume = runtime.resume_thread(&thread_id, Cursor::ZERO)?;
        let session = resume
            .snapshot
            .clone()
            .replay_into_session(&resume.events)?;
        assert_eq!(session.turns.len(), 1);
        assert_eq!(session.updated_seq, resume.last_seq);
        let serialized = serde_json::to_string(&(&resume.snapshot, &resume.events))?;
        assert!(!serialized.contains(raw_key));
        assert!(!serialized.contains(bearer_token));

        let turn_two = TurnId::new("turn-2");
        let rapid_tokens: Vec<String> = (0..240).map(|index| format!("tok{index} ")).collect();
        let expected_turn_two: String = rapid_tokens.concat();
        fake.push_script(assistant_script("turn-2", &rapid_tokens));
        let seq_before_turn_two = runtime.resume_thread(&thread_id, Cursor::ZERO)?.last_seq;
        runtime
            .start_turn(
                &thread_id,
                turn_two.clone(),
                vec![Block::Text {
                    text: "Stream many tokens.".to_owned(),
                }],
            )
            .await?;
        let events_two =
            collect_turn_until_completed(&mut subscription, &turn_two, Duration::from_secs(5))
                .await?;
        assert_contiguous_sequence(&events_two)?;
        let persisted_after_two = runtime.resume_thread(&thread_id, Cursor::ZERO)?.last_seq;
        assert!(persisted_after_two > seq_before_turn_two);
        let delta_events_two = events_two
            .iter()
            .filter(|event| {
                matches!(
                    &event.payload,
                    EventPayload::BlockDelta {
                        turn_id,
                        delta: BlockDelta::TextDelta { .. },
                        ..
                    } if turn_id == &turn_two
                )
            })
            .count();
        assert!(delta_events_two >= 1);
        assert!(
            delta_events_two * 10 < rapid_tokens.len(),
            "expected coalescing to reduce delta events drastically"
        );
        let completed_two = events_two
            .iter()
            .find_map(|event| match &event.payload {
                EventPayload::ItemCompleted {
                    turn_id: id,
                    kind,
                    blocks,
                    ..
                } if id == &turn_two && *kind == ItemKind::AssistantMessage => Some(blocks.clone()),
                _ => None,
            })
            .ok_or_else(|| fail("missing turn two completion"))?;
        let text_two = completed_two
            .iter()
            .find_map(|block| match block {
                Block::Text { text } => Some(text.clone()),
                _ => None,
            })
            .ok_or_else(|| fail("missing turn two text"))?;
        assert_eq!(text_two, expected_turn_two);
        let export = runtime.export_thread(&thread_id)?;
        assert_eq!(export.thread.id, thread_id);
        assert!(export.events.len() <= 40);

        let turn_three = TurnId::new("turn-3");
        fake.push_script(vec![
            Step::Emit(EventPayload::Error {
                turn_id: Some(turn_three.clone()),
                error: CoreError::InvalidInput {
                    reason: format!("provider echoed {raw_key} and Bearer {bearer_token}"),
                },
            }),
            turn_completed(
                &turn_three,
                TurnTerminalStatus::Failed,
                StopReason::error(
                    StopReasonSource::Provider,
                    Some(format!("provider failure {raw_key}")),
                ),
                0,
            ),
        ]);
        runtime
            .start_turn(
                &thread_id,
                turn_three.clone(),
                vec![Block::Text {
                    text: "Trigger an error.".to_owned(),
                }],
            )
            .await?;
        let events_three =
            collect_turn_until_completed(&mut subscription, &turn_three, Duration::from_secs(5))
                .await?;
        assert_no_secret_in_events(&events_three, &[raw_key, bearer_token])?;
        assert_contiguous_sequence(&events_three)?;

        let turn_four = TurnId::new("turn-4");
        fake.push_script(vec![Step::FailModel(format!("transport echoed {raw_key}"))]);
        runtime
            .start_turn(
                &thread_id,
                turn_four.clone(),
                vec![Block::Text {
                    text: "Fail transport.".to_owned(),
                }],
            )
            .await?;
        let events_four =
            collect_turn_until_completed(&mut subscription, &turn_four, Duration::from_secs(5))
                .await?;
        assert_no_secret_in_events(&events_four, &[raw_key, bearer_token])?;
        assert_contiguous_sequence(&events_four)?;

        assert_bytes_absent(&db_path, raw_key)?;
        assert_bytes_absent(&db_path, bearer_token)?;
        let serialized_export = serde_json::to_string(&runtime.export_thread(&thread_id)?)?;
        assert!(!serialized_export.contains(raw_key));
        assert!(!serialized_export.contains(bearer_token));

        let expected_snapshot = runtime.resume_thread(&thread_id, Cursor::ZERO)?.snapshot;
        runtime.shutdown().await?;
        assert!(runtime.is_shutdown());
        assert!(matches!(
            runtime
                .start_turn(
                    &thread_id,
                    TurnId::new("after-shutdown"),
                    vec![Block::Text {
                        text: "no".to_owned(),
                    }],
                )
                .await,
            Err(RuntimeError::Shutdown)
        ));
        drop(runtime);

        let fresh_fake = Arc::new(FakeChatModel::new());
        let reopened = RuntimeHandle::new(
            Store::open(&db_path)?,
            secrets.clone(),
            fresh_fake.clone(),
            RuntimeConfig::default(),
        );
        let (resume, mut reopened_sub) = reopened.open_thread(&thread_id, Cursor::ZERO)?;
        assert_eq!(resume.snapshot, expected_snapshot);
        assert_eq!(resume.snapshot.snapshot_seq, resume.last_seq);
        assert!(resume.events.is_empty());
        let restored = resume.snapshot.replay_into_session(&resume.events)?;
        assert_eq!(restored, expected_snapshot.session);
        assert_one_contiguous_sequence(&resume.events)?;
        assert_bytes_absent(&db_path, raw_key)?;
        assert_bytes_absent(&db_path, bearer_token)?;
        reopened_sub.close();
        reopened.shutdown().await?;
        Ok(())
    }
);

async_test!(runtime_interrupt_turn_and_tail_replay, {
    let secrets = Arc::new(MemorySecretStore::new());
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open_in_memory()?,
        secrets,
        fake.clone(),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(20)),
    );
    let provider_id = ProviderInstanceId::new("ollama-local");
    let provider = provider_instance(
        "ollama-local",
        ProviderKind::OpenAiCompatible,
        "Ollama",
        Some("http://127.0.0.1:11434/v1"),
    );
    runtime.upsert_provider(&provider)?;
    let agent_id = AgentId::new("agent-ollama");
    runtime.create_agent(&agent_id, &agent_spec(&provider_id))?;
    let thread_id = ThreadId::new("thread-ollama");
    let model = ModelRef::new(provider_id, "llama3");
    runtime.create_thread(&thread_id, &agent_id, "Local", &model)?;
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;

    let turn_id = TurnId::new("turn-interrupt");
    let item_id = ItemId::new("turn-interrupt:message");
    fake.push_script(vec![
        item_started(&turn_id, &item_id),
        text_delta(&turn_id, &item_id, "partial answer "),
        Step::WaitForCancel,
    ]);
    runtime
        .start_turn(
            &thread_id,
            turn_id.clone(),
            vec![Block::Text {
                text: "Start a long answer".to_owned(),
            }],
        )
        .await?;
    let mut seen_events = Vec::new();
    let mut saw_delta = false;
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !saw_delta {
        let remaining = wait_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(fail("timed out waiting for streaming delta"));
        }
        let batch = tokio::time::timeout(remaining, subscription.recv())
            .await
            .map_err(|_| fail("timed out waiting for streaming delta"))?
            .ok_or_else(|| fail("subscription closed"))?;
        for event in batch.events {
            if matches!(
                &event.payload,
                EventPayload::BlockDelta { turn_id: delta_turn, .. } if delta_turn == &turn_id
            ) {
                saw_delta = true;
            }
            seen_events.push(event);
        }
    }
    assert!(
        seen_events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::TurnStarted { .. }))
    );
    let resume_mid = runtime.resume_thread(&thread_id, Cursor::ZERO)?;
    assert_eq!(resume_mid.snapshot.snapshot_seq, Seq::ZERO);
    assert!(!resume_mid.events.is_empty());
    assert_one_contiguous_sequence(&resume_mid.events)?;
    let mid_session = resume_mid
        .snapshot
        .clone()
        .replay_into_session(&resume_mid.events)?;
    assert_eq!(mid_session.active_turn, Some(turn_id.clone()));
    let cut_seq = resume_mid
        .events
        .get(1)
        .ok_or_else(|| fail("missing second replay event"))?
        .seq;
    let tail = runtime.resume_thread(&thread_id, Cursor::new(cut_seq))?;
    assert_eq!(tail.snapshot, resume_mid.snapshot.clone());
    assert!(tail.events.iter().all(|event| event.seq > cut_seq));
    let suffix = resume_mid
        .events
        .iter()
        .filter(|event| event.seq > cut_seq)
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(tail.events, suffix);
    let first_tail_seq = tail
        .events
        .first()
        .ok_or_else(|| fail("missing tail events"))?
        .seq;
    assert_eq!(first_tail_seq, cut_seq.next()?);

    runtime.interrupt_turn(&thread_id).await?;
    let collection =
        collect_turn_until_completed(&mut subscription, &turn_id, Duration::from_secs(5)).await?;
    let mut interrupted_events = seen_events;
    interrupted_events.extend(collection);
    assert_one_contiguous_sequence(&interrupted_events)?;
    let terminal = interrupted_events
        .iter()
        .find_map(|event| match &event.payload {
            EventPayload::TurnCompleted {
                turn_id: id,
                status,
                stop_reason,
                ..
            } if id == &turn_id => Some((*status, stop_reason.clone())),
            _ => None,
        })
        .ok_or_else(|| fail("missing interrupt terminal event"))?;
    assert_eq!(terminal.0, TurnTerminalStatus::Interrupted);
    assert_eq!(terminal.1.kind, StopReasonKind::Interrupted);
    assert_eq!(terminal.1.source, StopReasonSource::Local);
    let export = runtime.export_thread(&thread_id)?;
    let snapshot = export
        .snapshot
        .ok_or_else(|| fail("missing terminal snapshot after interrupt"))?;
    assert_eq!(snapshot.snapshot_seq, export.thread.last_seq);
    assert_eq!(snapshot.session.status, core::protocol::SessionStatus::Idle);
    assert_eq!(
        snapshot.session.turns[0].status,
        core::protocol::TurnStatus::Interrupted
    );
    let assistant_item = snapshot.session.turns[0]
        .items
        .iter()
        .find(|item| item.kind == ItemKind::AssistantMessage)
        .ok_or_else(|| fail("missing assistant item after interrupt"))?;
    assert_eq!(
        assistant_item.status,
        core::protocol::ItemStatus::Interrupted
    );
    assert!(matches!(
        runtime.interrupt_turn(&thread_id).await,
        Err(RuntimeError::NoActiveTurn(_))
    ));

    let turn_two = TurnId::new("turn-after-interrupt");
    let tokens = vec!["second ".to_owned(), "turn".to_owned()];
    fake.push_script(assistant_script("turn-after-interrupt", &tokens));
    runtime
        .start_turn(
            &thread_id,
            turn_two.clone(),
            vec![Block::Text {
                text: "Continue".to_owned(),
            }],
        )
        .await?;
    let events_two =
        collect_turn_until_completed(&mut subscription, &turn_two, Duration::from_secs(5)).await?;
    assert_contiguous_sequence(&events_two)?;
    let snapshot_two = runtime
        .export_thread(&thread_id)?
        .snapshot
        .ok_or_else(|| fail("missing snapshot after second turn"))?;
    assert_eq!(snapshot_two.session.turns.len(), 2);
    assert_eq!(
        snapshot_two.session.status,
        core::protocol::SessionStatus::Idle
    );
    runtime.shutdown().await?;
    Ok(())
});

async_test!(runtime_delete_thread_during_turn_cascades_zero_rows, {
    let temp = TempDir::new("delete-thread")?;
    let db_path = temp.db_path();
    let secrets = Arc::new(MemorySecretStore::new());
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open(&db_path)?,
        secrets,
        fake.clone(),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
    );
    let provider_id = ProviderInstanceId::new("lmstudio-local");
    let provider = provider_instance(
        "lmstudio-local",
        ProviderKind::OpenAiCompatible,
        "LM Studio",
        Some("http://127.0.0.1:1234/v1"),
    );
    runtime.upsert_provider(&provider)?;
    let agent_id = AgentId::new("agent-delete");
    runtime.create_agent(&agent_id, &agent_spec(&provider_id))?;
    let thread_id = ThreadId::new("thread-delete");
    let model = ModelRef::new(provider_id, "local-model");
    runtime.create_thread(&thread_id, &agent_id, "Delete me", &model)?;
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_id = TurnId::new("turn-delete");
    let item_id = ItemId::new("turn-delete:message");
    fake.push_script(vec![
        item_started(&turn_id, &item_id),
        text_delta(&turn_id, &item_id, "streaming "),
        Step::WaitForCancel,
    ]);
    runtime
        .start_turn(
            &thread_id,
            turn_id.clone(),
            vec![Block::Text {
                text: "hello".to_owned(),
            }],
        )
        .await?;
    let first = tokio::time::timeout(Duration::from_secs(2), subscription.recv())
        .await
        .map_err(|_| fail("timed out waiting for turn start"))?
        .ok_or_else(|| fail("subscription closed"))?;
    assert!(!first.events.is_empty());
    assert!(runtime.delete_thread(&thread_id)?);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let closed = tokio::time::timeout(Duration::from_secs(2), subscription.recv())
        .await
        .map_err(|_| fail("subscription did not close after delete"))?;
    assert!(closed.is_none());
    assert_zero_thread_rows(&db_path, &thread_id)?;
    assert!(!runtime.delete_thread(&thread_id)?);

    let thread_two = ThreadId::new("thread-delete-after-complete");
    runtime.create_thread(&thread_two, &agent_id, "Delete after turn", &model)?;
    let (_, mut subscription_two) = runtime.open_thread(&thread_two, Cursor::ZERO)?;
    let turn_two = TurnId::new("turn-delete-complete");
    let tokens = vec!["complete ".to_owned(), "answer".to_owned()];
    fake.push_script(assistant_script("turn-delete-complete", &tokens));
    runtime
        .start_turn(
            &thread_two,
            turn_two.clone(),
            vec![Block::Text {
                text: "finish normally".to_owned(),
            }],
        )
        .await?;
    let events_two =
        collect_turn_until_completed(&mut subscription_two, &turn_two, Duration::from_secs(5))
            .await?;
    assert_contiguous_sequence(&events_two)?;
    assert!(runtime.export_thread(&thread_two)?.snapshot.is_some());
    assert!(runtime.delete_thread(&thread_two)?);
    assert_zero_thread_rows(&db_path, &thread_two)?;
    assert!(matches!(
        runtime.export_thread(&thread_two),
        Err(RuntimeError::ThreadNotFound(_))
    ));
    runtime.shutdown().await?;
    Ok(())
});

async_test!(runtime_list_models_keyed_and_local_ollama, {
    let secrets = Arc::new(MemorySecretStore::new());
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open_in_memory()?,
        secrets,
        fake.clone(),
        RuntimeConfig::default(),
    );
    let keyed_id = ProviderInstanceId::new("openai-keyed");
    let keyed = provider_instance(
        "openai-keyed",
        ProviderKind::OpenAiCompatible,
        "OpenAI",
        Some("https://api.openai.com/v1"),
    );
    runtime.upsert_provider(&keyed)?;
    let raw_key = "ModelListSecret_123456789";
    runtime.set_provider_secret(&keyed_id, raw_key)?;
    let keyed_models = vec![ModelInfo {
        id: "gpt-test".to_owned(),
        display_name: Some("GPT Test".to_owned()),
        owned_by: Some("openai".to_owned()),
        created: Some(1),
    }];
    fake.push_list_result(Ok(keyed_models.clone()));
    let models = runtime.list_models(&keyed_id).await?;
    assert_eq!(models, keyed_models);
    let call = fake
        .last_list_call()
        .ok_or_else(|| fail("missing list models call"))?;
    assert_eq!(call.0, "https://api.openai.com/v1");
    assert_eq!(call.1.as_deref(), Some(raw_key));

    fake.push_list_result(Err(ChatModelError::HttpStatus {
        status: 401,
        detail: format!("rejected key {raw_key}"),
    }));
    let error = runtime
        .list_models(&keyed_id)
        .await
        .err()
        .ok_or_else(|| fail("expected redacted list_models error"))?;
    let rendered = error.to_string();
    assert!(!rendered.contains(raw_key));

    let ollama_id = ProviderInstanceId::new("ollama-local");
    let ollama = provider_instance(
        "ollama-local",
        ProviderKind::OpenAiCompatible,
        "Ollama",
        Some("http://127.0.0.1:11434/v1"),
    );
    runtime.upsert_provider(&ollama)?;
    let ollama_models = vec![ModelInfo {
        id: "qwen-local".to_owned(),
        display_name: None,
        owned_by: Some("ollama".to_owned()),
        created: None,
    }];
    fake.push_list_result(Ok(ollama_models.clone()));
    let models = runtime.list_models(&ollama_id).await?;
    assert_eq!(models, ollama_models);
    let call = fake
        .last_list_call()
        .ok_or_else(|| fail("missing ollama list call"))?;
    assert_eq!(call.0, "http://127.0.0.1:11434/v1");
    assert_eq!(call.1, None);

    let unkeyed_id = ProviderInstanceId::new("openai-unkeyed");
    let unkeyed = provider_instance(
        "openai-unkeyed",
        ProviderKind::OpenAiCompatible,
        "Unkeyed",
        Some("https://api.example.com/v1"),
    );
    runtime.upsert_provider(&unkeyed)?;
    assert!(matches!(
        runtime.list_models(&unkeyed_id).await,
        Err(RuntimeError::MissingCredential(_))
    ));
    assert!(matches!(
        runtime
            .list_models(&ProviderInstanceId::new("missing"))
            .await,
        Err(RuntimeError::ProviderNotFound(_))
    ));
    let codex_id = ProviderInstanceId::new("codex");
    let codex = provider_instance("codex", ProviderKind::CodexAppServer, "Codex", None);
    runtime.upsert_provider(&codex)?;
    assert!(matches!(
        runtime.list_models(&codex_id).await,
        Err(RuntimeError::UnsupportedProvider(_))
    ));
    runtime.shutdown().await?;
    Ok(())
});

const STREAM_SECRET: &str = "SecretKeyValue_9876543210";

fn run_multi_threaded<F>(future: F) -> TestResult
where
    F: Future<Output = TestResult>,
{
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(future)
}

fn seed_local_agent(
    runtime: &RuntimeHandle,
) -> Result<(ProviderInstanceId, AgentId), Box<dyn Error>> {
    let provider_id = ProviderInstanceId::new("local");
    runtime.upsert_provider(&provider_instance(
        "local",
        ProviderKind::OpenAiCompatible,
        "Local",
        Some("http://127.0.0.1:11434/v1"),
    ))?;
    let agent_id = AgentId::new("agent");
    runtime.create_agent(&agent_id, &agent_spec(&provider_id))?;
    Ok((provider_id, agent_id))
}

fn user_input() -> Vec<Block> {
    vec![Block::Text {
        text: "go".to_owned(),
    }]
}

fn block_delta(turn_id: &TurnId, item_id: &ItemId, block_index: u32, delta: BlockDelta) -> Step {
    Step::Emit(EventPayload::BlockDelta {
        turn_id: turn_id.clone(),
        item_id: item_id.clone(),
        block_index,
        delta,
    })
}

fn usage_marker(turn_id: &TurnId) -> Step {
    Step::Emit(EventPayload::UsageUpdated {
        turn_id: turn_id.clone(),
        usage: Usage::default(),
        mode: UsageUpdateMode::Cumulative,
    })
}

fn delta_text(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match &event.payload {
            EventPayload::BlockDelta {
                delta: BlockDelta::TextDelta { text },
                ..
            } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

fn item_blocks(
    runtime: &RuntimeHandle,
    thread_id: &ThreadId,
    item_id: &ItemId,
) -> Result<Vec<Block>, Box<dyn Error>> {
    let resume = runtime.resume_thread(thread_id, Cursor::ZERO)?;
    let session = resume.snapshot.replay_into_session(&resume.events)?;
    session
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .find(|item| &item.id == item_id)
        .map(|item| item.blocks.clone())
        .ok_or_else(|| fail("missing item"))
}

fn block_text(blocks: &[Block]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            Block::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

async_test!(runtime_streaming_never_releases_split_credentials, {
    let temp = TempDir::new("split-credentials")?;
    let db_path = temp.db_path();
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open(&db_path)?,
        Arc::new(MemorySecretStore::new()),
        fake.clone(),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
    );
    let (provider_id, agent_id) = seed_local_agent(&runtime)?;
    runtime.set_provider_secret(&provider_id, "pässwörd-🔑-Kx93")?;
    let thread_id = ThreadId::new("thread-split");
    let model = ModelRef::new(provider_id, "local-model");
    runtime.create_thread(&thread_id, &agent_id, "Split", &model)?;
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;

    let cases: [(&[&str], &[&str], &str); 9] = [
        (
            &["_Bearer ", "abc", "defg", "h"],
            &["abcdefg"],
            "_Bearer [REDACTED]",
        ),
        (
            &["_sk-", "proj", "Qm4t", "Zr8wLp"],
            &["projQm4t", "Zr8wLp"],
            "_[REDACTED]",
        ),
        (
            &["_Authorization: Bas", "ic dXNl", "cjpw", "YXNz\n"],
            &["dXNlcjpw", "cjpwYXNz"],
            "_Authorization: Basic [REDACTED]\n",
        ),
        (
            &["{\"auth", "Token\":\"", "Hv62", "nTc9Qa\"}"],
            &["Hv62nTc9", "nTc9Qa"],
            "{\"authToken\":\"[REDACTED]\"}",
        ),
        (
            &["MY_API_K", "EY: Bea", "rer Wd7u", "Jm2x"],
            &["Wd7uJm2x"],
            "MY_API_KEY: Bearer [REDACTED]",
        ),
        (
            &["jwt=e", "yJhbGciOiJ9", ".eyJzdWIiOiIxIn0", ".c2lnbmF0dXJl"],
            &["eyJhbGciOiJ9", "c2lnbmF0"],
            "jwt=[REDACTED]",
        ),
        (
            &["ключ_Bearer ", "Yb5n", "Rk8sé 🔑"],
            &["Yb5nRk8s"],
            "ключ_Bearer [REDACTED]é 🔑",
        ),
        (
            &["🔑 päss", "wörd-🔑", "-Kx93 ünd"],
            &["wörd-🔑", "🔑-Kx93"],
            "🔑 [REDACTED] ünd",
        ),
        (
            &["a ri", "sk-assessment-report"],
            &[],
            "a risk-assessment-report",
        ),
    ];
    for (index, (fragments, forbidden, expected)) in cases.into_iter().enumerate() {
        let turn_id = TurnId::new(format!("turn-{index}"));
        let item_id = ItemId::new(format!("turn-{index}:message"));
        let mut script = vec![item_started(&turn_id, &item_id)];
        for fragment in fragments {
            script.push(text_delta(&turn_id, &item_id, fragment));
            script.push(Step::Delay(Duration::from_millis(35)));
        }
        script.push(item_completed(&turn_id, &item_id, fragments.concat()));
        script.push(turn_completed(
            &turn_id,
            TurnTerminalStatus::Completed,
            StopReason::from_raw("stop"),
            1,
        ));
        fake.push_script(script);
        runtime
            .start_turn(&thread_id, turn_id.clone(), user_input())
            .await?;
        let events =
            collect_turn_until_completed(&mut subscription, &turn_id, Duration::from_secs(5))
                .await?;
        assert_no_secret_in_events(&events, forbidden)?;
        let deltas = delta_text(&events);
        assert_eq!(deltas.concat(), expected, "{fragments:?} {deltas:?}");
        for delta in &deltas {
            let leftover = delta.replace("[REDACTED]", "");
            assert!(!leftover.contains("ED]"), "cut placeholder: {deltas:?}");
        }
        assert_eq!(
            block_text(&item_blocks(&runtime, &thread_id, &item_id)?),
            expected
        );
        let export = serde_json::to_string(&runtime.export_thread(&thread_id)?)?;
        for secret in forbidden {
            assert!(!export.contains(secret), "export leaked {secret}");
            assert_bytes_absent(&db_path, secret)?;
        }
    }
    runtime.shutdown().await?;
    Ok(())
});

#[derive(Debug, Clone, Copy)]
enum Ending {
    Interrupt,
    ModelError,
    EndOfStream,
    ProviderCompleted,
    ProviderFailed,
    ProviderInterrupted,
}

async_test!(runtime_every_terminal_path_flushes_held_text, {
    let temp = TempDir::new("terminal-flush")?;
    let db_path = temp.db_path();
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open(&db_path)?,
        Arc::new(MemorySecretStore::new()),
        fake.clone(),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
    );
    let (provider_id, agent_id) = seed_local_agent(&runtime)?;
    runtime.set_provider_secret(&provider_id, STREAM_SECRET)?;
    let model = ModelRef::new(provider_id, "local-model");

    let endings = [
        Ending::Interrupt,
        Ending::ModelError,
        Ending::EndOfStream,
        Ending::ProviderCompleted,
        Ending::ProviderFailed,
        Ending::ProviderInterrupted,
    ];
    let streams: [(&[&str], &str); 2] = [
        (&["visible SecretKey"], "visible SecretKey"),
        (
            &["visible SecretKeyValue_98", "76543210"],
            "visible [REDACTED]",
        ),
    ];
    for (ending_index, ending) in endings.into_iter().enumerate() {
        for (stream_index, (fragments, expected)) in streams.into_iter().enumerate() {
            let label = format!("{ending_index}-{stream_index}");
            let thread_id = ThreadId::new(format!("thread-{label}"));
            runtime.create_thread(&thread_id, &agent_id, "Terminal", &model)?;
            let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
            let turn_id = TurnId::new(format!("turn-{label}"));
            let item_id = ItemId::new(format!("turn-{label}:message"));
            let mut script = vec![item_started(&turn_id, &item_id)];
            for fragment in fragments {
                script.push(text_delta(&turn_id, &item_id, fragment));
                script.push(Step::Delay(Duration::from_millis(35)));
            }
            script.push(usage_marker(&turn_id));
            let provider_end =
                |status| turn_completed(&turn_id, status, StopReason::from_raw("stop"), 1);
            script.push(match ending {
                Ending::Interrupt => Step::WaitForCancel,
                Ending::ModelError => Step::FailModel("boom".to_owned()),
                Ending::EndOfStream => Step::Delay(Duration::ZERO),
                Ending::ProviderCompleted => provider_end(TurnTerminalStatus::Completed),
                Ending::ProviderFailed => provider_end(TurnTerminalStatus::Failed),
                Ending::ProviderInterrupted => provider_end(TurnTerminalStatus::Interrupted),
            });
            fake.push_script(script);
            runtime
                .start_turn(&thread_id, turn_id.clone(), user_input())
                .await?;
            let mut events = Vec::new();
            while !events
                .iter()
                .any(|event: &Event| matches!(event.payload, EventPayload::UsageUpdated { .. }))
            {
                let batch = tokio::time::timeout(Duration::from_secs(5), subscription.recv())
                    .await
                    .map_err(|_| fail("timed out waiting for usage marker"))?
                    .ok_or_else(|| fail("subscription closed"))?;
                events.extend(batch.events);
            }
            if matches!(ending, Ending::Interrupt) {
                runtime.interrupt_turn(&thread_id).await?;
            }
            if !events
                .iter()
                .any(|event| matches!(event.payload, EventPayload::TurnCompleted { .. }))
            {
                events.extend(
                    collect_turn_until_completed(
                        &mut subscription,
                        &turn_id,
                        Duration::from_secs(5),
                    )
                    .await?,
                );
            }
            assert_one_contiguous_sequence(&events)?;
            let deltas = delta_text(&events);
            assert_eq!(deltas.concat(), expected, "{ending:?} {deltas:?}");
            assert_eq!(
                block_text(&item_blocks(&runtime, &thread_id, &item_id)?),
                expected,
                "{ending:?}"
            );
            assert_no_secret_in_events(&events, &[STREAM_SECRET, "SecretKeyValue_98"])?;
            assert_bytes_absent(&db_path, STREAM_SECRET)?;
            assert_bytes_absent(&db_path, "SecretKeyValue_98")?;
        }
    }
    runtime.shutdown().await?;
    Ok(())
});

async_test!(runtime_held_blocks_keep_order_and_replacement_wins, {
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open_in_memory()?,
        Arc::new(MemorySecretStore::new()),
        fake.clone(),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
    );
    let (provider_id, agent_id) = seed_local_agent(&runtime)?;
    runtime.set_provider_secret(&provider_id, STREAM_SECRET)?;
    let thread_id = ThreadId::new("thread-blocks");
    let model = ModelRef::new(provider_id, "local-model");
    runtime.create_thread(&thread_id, &agent_id, "Blocks", &model)?;
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;

    let run = |turn: &str, deltas: Vec<(u32, BlockDelta)>| {
        let turn_id = TurnId::new(turn);
        let item_id = ItemId::new(format!("{turn}:message"));
        let mut script = vec![item_started(&turn_id, &item_id)];
        for (block_index, delta) in deltas {
            script.push(block_delta(&turn_id, &item_id, block_index, delta));
            script.push(Step::Delay(Duration::from_millis(35)));
        }
        script.push(turn_completed(
            &turn_id,
            TurnTerminalStatus::Failed,
            StopReason::from_raw("stop"),
            1,
        ));
        fake.push_script(script);
        (turn_id, item_id)
    };
    let text = |text: &str| BlockDelta::TextDelta {
        text: text.to_owned(),
    };
    let replace = |text: &str| BlockDelta::ReplaceBlock {
        block: Block::Text {
            text: text.to_owned(),
        },
    };
    let thinking = BlockDelta::ThinkingDelta {
        text: "Bear".to_owned(),
    };

    let cases = [
        (
            vec![(0, thinking), (1, text("answer. "))],
            vec![
                Block::Thinking {
                    text: "Bear".to_owned(),
                    redacted: false,
                },
                Block::Text {
                    text: "answer. ".to_owned(),
                },
            ],
        ),
        (
            vec![(0, text("SecretKey")), (0, replace("replaced"))],
            vec![Block::Text {
                text: "replaced".to_owned(),
            }],
        ),
        (
            vec![
                (0, replace("key SecretKeyValue_98")),
                (0, text("76543210 end")),
            ],
            vec![Block::Text {
                text: "key SecretKeyValue_98[REDACTED] end".to_owned(),
            }],
        ),
    ];
    for (index, (deltas, expected)) in cases.into_iter().enumerate() {
        let (turn_id, item_id) = run(&format!("turn-{index}"), deltas);
        runtime
            .start_turn(&thread_id, turn_id.clone(), user_input())
            .await?;
        let events =
            collect_turn_until_completed(&mut subscription, &turn_id, Duration::from_secs(5))
                .await?;
        assert!(
            !events
                .iter()
                .any(|event| matches!(event.payload, EventPayload::Error { .. })),
            "{events:?}"
        );
        assert_eq!(item_blocks(&runtime, &thread_id, &item_id)?, expected);
    }
    runtime.shutdown().await?;
    Ok(())
});

#[derive(Default)]
struct StallingChatModel {
    live: Arc<AtomicUsize>,
}

struct LiveStream(Arc<AtomicUsize>);

impl Drop for LiveStream {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl ChatModel for StallingChatModel {
    fn capabilities(&self) -> Capabilities {
        Capabilities::chat_model_default()
    }

    fn stream_turn<'a>(
        &'a self,
        _endpoint: &'a str,
        request: ChatModelRequest,
        _api_key: Option<&'a str>,
        mut cancel: watch::Receiver<bool>,
        sink: mpsc::Sender<ReducedEvent>,
    ) -> ChatModelFuture<'a, Result<(), ChatModelError>> {
        Box::pin(async move {
            self.live.fetch_add(1, Ordering::SeqCst);
            let _live = LiveStream(Arc::clone(&self.live));
            let item_id = ItemId::new(format!("{}:message", request.turn_id.as_str()));
            for (index, step) in [
                item_started(&request.turn_id, &item_id),
                text_delta(&request.turn_id, &item_id, "partial "),
            ]
            .into_iter()
            .enumerate()
            {
                if let Step::Emit(payload) = step {
                    let event = ReducedEvent {
                        id: EventId::new(format!("stall-{index}")),
                        payload,
                    };
                    sink.send(event)
                        .await
                        .map_err(|_| ChatModelError::SinkClosed)?;
                }
            }
            while !*cancel.borrow() && cancel.changed().await.is_ok() {}
            Ok(())
        })
    }

    fn list_models<'a>(
        &'a self,
        _endpoint: &'a str,
        _api_key: Option<&'a str>,
    ) -> ChatModelFuture<'a, Result<Vec<ModelInfo>, ChatModelError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

async fn wait_for_no_live_streams(model: &StallingChatModel) -> TestResult {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while model.live.load(Ordering::SeqCst) != 0 {
        if tokio::time::Instant::now() > deadline {
            return Err(fail("provider stream left running"));
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}

#[test]
fn runtime_shutdown_never_orphans_a_concurrent_start_turn() -> TestResult {
    run_multi_threaded(async {
        const THREADS: usize = 4;
        for iteration in 0..200_u64 {
            let model = Arc::new(StallingChatModel::default());
            let runtime = RuntimeHandle::new(
                Store::open_in_memory()?,
                Arc::new(MemorySecretStore::new()),
                model.clone(),
                RuntimeConfig::default(),
            );
            let (provider_id, agent_id) = seed_local_agent(&runtime)?;
            let model_ref = ModelRef::new(provider_id, "local-model");
            let thread_ids: Vec<ThreadId> = (0..THREADS)
                .map(|index| ThreadId::new(format!("thread-{index}")))
                .collect();
            for thread_id in &thread_ids {
                runtime.create_thread(thread_id, &agent_id, "Race", &model_ref)?;
            }
            let barrier = Arc::new(tokio::sync::Barrier::new(THREADS + 1));
            let starts: Vec<_> = thread_ids
                .iter()
                .map(|thread_id| {
                    let runtime = runtime.clone();
                    let thread_id = thread_id.clone();
                    let barrier = Arc::clone(&barrier);
                    tokio::spawn(async move {
                        barrier.wait().await;
                        runtime
                            .start_turn(&thread_id, TurnId::new("turn"), user_input())
                            .await
                    })
                })
                .collect();
            barrier.wait().await;
            std::thread::sleep(Duration::from_micros(iteration % 40 * 25));
            runtime.shutdown().await?;
            let live_at_return = model.live.load(Ordering::SeqCst);
            let mut seqs_at_return = Vec::new();
            for thread_id in &thread_ids {
                seqs_at_return.push(runtime.resume_thread(thread_id, Cursor::ZERO)?.last_seq);
            }
            assert_eq!(live_at_return, 0, "iteration {iteration}");

            let mut outcomes = Vec::new();
            for start in starts {
                outcomes.push(start.await?);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert_eq!(
                model.live.load(Ordering::SeqCst),
                0,
                "iteration {iteration}"
            );
            for ((thread_id, outcome), seq_at_return) in
                thread_ids.iter().zip(outcomes).zip(seqs_at_return)
            {
                let resume = runtime.resume_thread(thread_id, Cursor::ZERO)?;
                assert_eq!(resume.last_seq, seq_at_return, "write after shutdown");
                let session = resume.snapshot.replay_into_session(&resume.events)?;
                match outcome {
                    Ok(()) => assert_eq!(
                        session.status,
                        core::protocol::SessionStatus::Idle,
                        "iteration {iteration}: turn left running"
                    ),
                    Err(RuntimeError::Shutdown) => assert_eq!(resume.last_seq, Seq::ZERO),
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(())
    })
}

#[test]
fn runtime_delete_racing_start_and_open_leaves_nothing_behind() -> TestResult {
    run_multi_threaded(async {
        let temp = TempDir::new("delete-race")?;
        let db_path = temp.db_path();
        let model = Arc::new(StallingChatModel::default());
        let runtime = RuntimeHandle::new(
            Store::open(&db_path)?,
            Arc::new(MemorySecretStore::new()),
            model.clone(),
            RuntimeConfig::default(),
        );
        let (provider_id, _) = seed_local_agent(&runtime)?;
        let model_ref = ModelRef::new(provider_id.clone(), "local-model");
        for iteration in 0..100_u64 {
            let agent_id = AgentId::new(format!("agent-{iteration}"));
            let thread_id = ThreadId::new(format!("thread-{iteration}"));
            runtime.create_agent(&agent_id, &agent_spec(&provider_id))?;
            runtime.create_thread(&thread_id, &agent_id, "Race", &model_ref)?;
            let delete_agent = iteration % 2 == 0;
            let barrier = Arc::new(tokio::sync::Barrier::new(4));
            let start = tokio::spawn({
                let (runtime, thread_id, barrier) =
                    (runtime.clone(), thread_id.clone(), Arc::clone(&barrier));
                async move {
                    barrier.wait().await;
                    runtime
                        .start_turn(&thread_id, TurnId::new("turn"), user_input())
                        .await
                }
            });
            let opens: Vec<_> = (0..2)
                .map(|_| {
                    let (runtime, thread_id, barrier) =
                        (runtime.clone(), thread_id.clone(), Arc::clone(&barrier));
                    tokio::spawn(async move {
                        barrier.wait().await;
                        (0..20).try_for_each(|_| {
                            runtime.open_thread(&thread_id, Cursor::ZERO).map(drop)
                        })
                    })
                })
                .collect();
            barrier.wait().await;
            std::thread::sleep(Duration::from_micros(iteration % 25 * 40));
            assert!(if delete_agent {
                runtime.delete_agent(&agent_id)?
            } else {
                runtime.delete_thread(&thread_id)?
            });
            let started = start.await?;
            assert!(
                matches!(
                    started,
                    Ok(()) | Err(RuntimeError::ThreadNotFound(_) | RuntimeError::AgentNotFound(_))
                ),
                "{started:?}"
            );
            for open in opens {
                let opened = open.await?;
                assert!(
                    matches!(opened, Ok(()) | Err(RuntimeError::ThreadNotFound(_))),
                    "{opened:?}"
                );
            }
            assert_zero_thread_rows(&db_path, &thread_id)?;
            assert!(
                matches!(
                    runtime.subscribe_thread(&thread_id),
                    Err(RuntimeError::ThreadNotFound(_))
                ),
                "iteration {iteration}: zombie thread state"
            );
            wait_for_no_live_streams(&model).await?;
        }
        runtime.shutdown().await?;
        Ok(())
    })
}

async_test!(runtime_holdback_limit_fails_closed_without_leaking, {
    let temp = TempDir::new("holdback-limit")?;
    let db_path = temp.db_path();
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open(&db_path)?,
        Arc::new(MemorySecretStore::new()),
        fake.clone(),
        RuntimeConfig::new().with_delta_coalesce_window(Duration::from_millis(16)),
    );
    let (provider_id, agent_id) = seed_local_agent(&runtime)?;
    let thread_id = ThreadId::new("thread-holdback");
    let model = ModelRef::new(provider_id, "local-model");
    runtime.create_thread(&thread_id, &agent_id, "Limit", &model)?;
    let (_, mut subscription) = runtime.open_thread(&thread_id, Cursor::ZERO)?;
    let turn_id = TurnId::new("turn-holdback");
    let item_id = ItemId::new("turn-holdback:message");
    let token = "Zq".repeat(20 * 1024);
    fake.push_script(vec![
        item_started(&turn_id, &item_id),
        text_delta(&turn_id, &item_id, "Bearer "),
        text_delta(&turn_id, &item_id, &token),
        Step::WaitForCancel,
    ]);
    runtime
        .start_turn(&thread_id, turn_id.clone(), user_input())
        .await?;
    let events =
        collect_turn_until_completed(&mut subscription, &turn_id, Duration::from_secs(5)).await?;
    assert_contiguous_sequence(&events)?;
    let terminal = events
        .iter()
        .find_map(|event| match &event.payload {
            EventPayload::TurnCompleted { status, .. } => Some(*status),
            _ => None,
        })
        .ok_or_else(|| fail("missing terminal event"))?;
    assert_eq!(terminal, TurnTerminalStatus::Failed);
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::Error { .. }))
    );
    assert_no_secret_in_events(&events, &[&token[..64], "ZqZqZqZq"])?;
    let export = serde_json::to_string(&runtime.export_thread(&thread_id)?)?;
    assert!(!export.contains("ZqZqZqZq"));
    assert_bytes_absent(&db_path, &token[..64])?;
    assert_eq!(
        block_text(&item_blocks(&runtime, &thread_id, &item_id)?),
        "Bearer [REDACTED]"
    );
    let resume = runtime.resume_thread(&thread_id, Cursor::ZERO)?;
    let session = resume.snapshot.replay_into_session(&resume.events)?;
    assert_eq!(session.active_turn, None);
    runtime.shutdown().await?;
    Ok(())
});

async_test!(runtime_secret_rotation_and_delete_updates_metadata, {
    let secrets = Arc::new(MemorySecretStore::new());
    let fake = Arc::new(FakeChatModel::new());
    let runtime = RuntimeHandle::new(
        Store::open_in_memory()?,
        secrets,
        fake,
        RuntimeConfig::default(),
    );
    let provider_id = ProviderInstanceId::new("rotate-provider");
    let provider = provider_instance(
        "rotate-provider",
        ProviderKind::OpenAiCompatible,
        "Rotate",
        Some("http://127.0.0.1:11434/v1"),
    );
    runtime.upsert_provider(&provider)?;
    let first = "FirstSecretValue_4321";
    let second = "SecondSecretValue_8765";
    runtime.set_provider_secret(&provider_id, first)?;
    assert_eq!(
        runtime
            .get_provider(&provider_id)?
            .and_then(|row| row.masked_last4),
        Some("4321".to_owned())
    );
    runtime.set_provider_secret(&provider_id, SecretValue::new(second))?;
    let stored = runtime
        .get_provider(&provider_id)?
        .ok_or_else(|| fail("provider missing"))?;
    assert!(stored.has_credential);
    assert_eq!(stored.masked_last4.as_deref(), Some("8765"));
    assert!(runtime.delete_provider_secret(&provider_id)?);
    let stored = runtime
        .get_provider(&provider_id)?
        .ok_or_else(|| fail("provider missing"))?;
    assert!(!stored.has_credential);
    assert_eq!(stored.masked_last4, None);
    assert_eq!(runtime.describe_provider_secret(&provider_id)?, None);
    assert!(!runtime.delete_provider_secret(&provider_id)?);
    runtime.set_provider_secret(&provider_id, second)?;
    assert!(runtime.delete_provider(&provider_id)?);
    assert_eq!(runtime.get_provider(&provider_id)?, None);
    runtime.shutdown().await?;
    Ok(())
});
