//! End-to-end Slice 2 done-criteria integration test:
//! create agent -> store API key (masked `••••9876`) + local Ollama endpoint ->
//! stream multi-turn thread over a real loopback SSE server -> restart app ->
//! resume exact thread via `Snapshot + Cursor` -> verify zero plaintext secrets
//! in SQLite, sanitized export, or UI projections.

use std::error::Error;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use app::chat_model::{OpenAiCompatChatModel, OpenAiCompatConfig};
use app::runtime::{RuntimeConfig, RuntimeHandle};
use app::secrets::MemorySecretStore;
use app::store::{AgentSpec, Store};
use core::protocol::{
    AgentId, Block, Command, Cursor, ModelRef, ProviderInstance, ProviderInstanceId, ProviderKind,
    SessionStatus, ThreadId, TurnId,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use ui::{TranscriptRowKind, TranscriptViewModel};

type TestResult = Result<(), Box<dyn Error>>;

static NEXT_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempWorkspace {
    dir: PathBuf,
}

impl TempWorkspace {
    fn new(tag: &str) -> Result<Self, io::Error> {
        let seq = NEXT_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "echobot-slice2-e2e-{}-{tag}-{seq}",
            std::process::id()
        ));
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    fn db_path(&self) -> PathBuf {
        self.dir.join("echobot.sqlite")
    }
}

impl Drop for TempWorkspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn spawn_mock_sse_server(
    expected_secret: String,
) -> Result<(String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>), io::Error> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let turns_served = Arc::new(AtomicUsize::new(0));
    let turns_counter = Arc::clone(&turns_served);

    let handle = tokio::spawn(async move {
        for turn_ix in 1..=2usize {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = vec![0u8; 8192];
            let read_len = stream.read(&mut buffer).await.unwrap_or(0);
            let request_text = String::from_utf8_lossy(&buffer[..read_len]);
            let auth_ok = request_text.contains(&format!("Bearer {expected_secret}"));

            let body = if !auth_ok {
                "data: {\"error\":{\"message\":\"missing auth\"}}\n\ndata: [DONE]\n\n".to_owned()
            } else if turn_ix == 1 {
                format!(
                    concat!(
                        "data: {{\"id\":\"c1\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"content\":\"Turn one \"}}}}]}}\n\n",
                        "data: {{\"id\":\"c1\",\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"complete (echoed key {secret}).\"}}}}]}}\n\n",
                        "data: {{\"id\":\"c1\",\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":14,\"completion_tokens\":8,\"total_tokens\":22}}}}\n\n",
                        "data: [DONE]\n\n"
                    ),
                    secret = expected_secret
                )
            } else {
                concat!(
                    "data: {\"id\":\"c2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Turn two \"}}]}\n\n",
                    "data: {\"id\":\"c2\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"resumed cleanly.\"}}]}\n\n",
                    "data: {\"id\":\"c2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":30,\"completion_tokens\":6,\"total_tokens\":36}}\n\n",
                    "data: [DONE]\n\n"
                )
                .to_owned()
            };

            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
            turns_counter.fetch_add(1, Ordering::SeqCst);
        }
    });

    Ok((format!("http://{addr}/v1"), turns_served, handle))
}

#[test]
fn slice_2_done_criteria_multi_turn_stream_restart_resume_and_zero_secrets() -> TestResult {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;

    runtime.block_on(async {
        let workspace = TempWorkspace::new("resume")?;
        let db_path = workspace.db_path();
        let secret_plaintext = "sk-test-echobot-secret-9876";

        let (endpoint, turns_served, server_task) =
            spawn_mock_sse_server(secret_plaintext.to_owned()).await?;

        let secrets = Arc::new(MemorySecretStore::new());
        let chat_model = Arc::new(OpenAiCompatChatModel::new(OpenAiCompatConfig::new())?);
        let store = Store::open(&db_path)?;
        let handle_before_restart = RuntimeHandle::new(
            store,
            Arc::clone(&secrets) as Arc<dyn app::secrets::SecretStore>,
            Arc::clone(&chat_model) as Arc<dyn app::chat_model::ChatModel>,
            RuntimeConfig::default(),
        );

        let provider_id = ProviderInstanceId::new("openai-mock");
        let ollama_id = ProviderInstanceId::new("ollama-local");
        handle_before_restart.upsert_provider(&ProviderInstance {
            id: provider_id.clone(),
            kind: ProviderKind::OpenAiCompatible,
            display_name: "Mock OpenAI".to_owned(),
            endpoint: Some(endpoint),
        })?;
        handle_before_restart.upsert_provider(&ProviderInstance {
            id: ollama_id,
            kind: ProviderKind::OpenAiCompatible,
            display_name: "Ollama".to_owned(),
            endpoint: Some("http://127.0.0.1:11434/v1".to_owned()),
        })?;

        let masked = handle_before_restart.set_provider_secret(&provider_id, secret_plaintext)?;
        assert_eq!(masked.as_str(), "••••9876");

        let stored_provider = handle_before_restart.get_provider(&provider_id)?;
        assert!(stored_provider.is_some());
        if let Some(provider) = stored_provider {
            assert!(provider.has_credential);
            assert_eq!(provider.masked_last4.as_deref(), Some("9876"));
        }

        let agent_id = AgentId::new("agent-slice2");
        handle_before_restart.create_agent(
            &agent_id,
            &AgentSpec {
                name: "Slice 2 Agent".to_owned(),
                workspace_root: workspace.dir.display().to_string(),
                instructions: "Be concise.".to_owned(),
                default_provider_id: Some(provider_id.clone()),
                default_model_id: Some("gpt-4o-mini".to_owned()),
            },
        )?;

        let thread_id = ThreadId::new("thread-slice2");
        let model = ModelRef::new(provider_id, "gpt-4o-mini");
        handle_before_restart.create_thread(&thread_id, &agent_id, "Multi-turn check", &model)?;

        let (resume_initial, mut subscription) =
            handle_before_restart.open_thread(&thread_id, Cursor::ZERO)?;
        let mut live_vm = TranscriptViewModel::from_snapshot(resume_initial.snapshot);
        live_vm.apply_events(&resume_initial.events)?;

        handle_before_restart
            .send_command(Command::StartTurn {
                thread_id: thread_id.clone(),
                turn_id: TurnId::new("turn-1"),
                input: vec![Block::Text {
                    text: "First prompt".to_owned(),
                }],
            })
            .await?;

        while live_vm.session().turns.is_empty() || live_vm.session().status != SessionStatus::Idle
        {
            let next = tokio::time::timeout(Duration::from_secs(5), subscription.recv()).await?;
            let Some(batch) = next else {
                return Err(io::Error::other("subscription closed before turn 1 ended").into());
            };
            live_vm.apply_events(&batch.events)?;
        }

        handle_before_restart
            .send_command(Command::StartTurn {
                thread_id: thread_id.clone(),
                turn_id: TurnId::new("turn-2"),
                input: vec![Block::Text {
                    text: "Second prompt".to_owned(),
                }],
            })
            .await?;

        while live_vm.session().turns.len() < 2 || live_vm.session().status != SessionStatus::Idle {
            let next = tokio::time::timeout(Duration::from_secs(5), subscription.recv()).await?;
            let Some(batch) = next else {
                return Err(io::Error::other("subscription closed before turn 2 ended").into());
            };
            live_vm.apply_events(&batch.events)?;
        }

        assert_eq!(turns_served.load(Ordering::SeqCst), 2);
        let pre_restart_cursor = live_vm.cursor();
        let pre_restart_rows = live_vm.rows().to_vec();
        handle_before_restart.shutdown().await?;
        drop(handle_before_restart);
        let _ = server_task.await;

        let reopened_store = Store::open(&db_path)?;
        let handle_after_restart = RuntimeHandle::new(
            reopened_store,
            secrets,
            chat_model,
            RuntimeConfig::default(),
        );
        let (reloaded, _sub2) = handle_after_restart.open_thread(&thread_id, Cursor::ZERO)?;
        let mut resumed_vm = TranscriptViewModel::from_snapshot(reloaded.snapshot);
        resumed_vm.apply_events(&reloaded.events)?;

        assert_eq!(resumed_vm.cursor(), pre_restart_cursor);
        assert_eq!(resumed_vm.rows(), pre_restart_rows.as_slice());
        assert_eq!(resumed_vm.session().turns.len(), 2);

        let assistant_texts: Vec<&str> = resumed_vm
            .rows()
            .iter()
            .filter_map(|row| match row.kind() {
                TranscriptRowKind::AssistantMessage { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(assistant_texts.len(), 2);
        assert!(assistant_texts[0].contains("[REDACTED]"));
        assert!(!assistant_texts[0].contains(secret_plaintext));
        assert_eq!(assistant_texts[1], "Turn two resumed cleanly.");

        let exported = handle_after_restart.export_thread(&thread_id)?;
        let export_json = serde_json::to_string(&exported)?;
        assert!(!export_json.contains(secret_plaintext));

        handle_after_restart.shutdown().await?;
        drop(handle_after_restart);

        let db_bytes = std::fs::read(&db_path)?;
        assert!(
            !db_bytes
                .windows(secret_plaintext.len())
                .any(|window| window == secret_plaintext.as_bytes()),
            "plaintext API key must never appear in SQLite file bytes"
        );
        Ok::<(), Box<dyn Error>>(())
    })
}
