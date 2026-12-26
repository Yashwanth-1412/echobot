//! Fixture-backed Design Playground mode for visual inspection and headless
//! testing without live credentials or network access.
//!
//! All playground scenarios persist genuine canonical `Session` snapshots and
//! events into an in-memory SQLite `Store`, then open them through the exact
//! production `RuntimeHandle` + `WorkspaceView` seam.

use std::sync::Arc;
use std::time::Duration;

use app::chat_model::{
    ChatModel, ChatModelError, ChatModelFuture, ChatModelRequest, EndpointPreset, ModelInfo,
};
use app::runtime::{RuntimeConfig, RuntimeHandle};
use app::secrets::{MemorySecretStore, SecretKey, SecretStore as _, SecretValue};
use app::store::{AgentSpec, Store};
use core::protocol::{
    AgentId, ApprovalPromptState, Block, BlockDelta, Capabilities, Event, EventId, EventPayload,
    ItemId, ItemKind, ItemStatus, ItemTerminalStatus, ModelRef, ProviderInstance,
    ProviderInstanceId, ProviderKind, SandboxOwner, Seq, Session, StopReason, ThreadId, ToolCallId,
    TurnId, TurnTerminalStatus, Usage, UsageUpdateMode,
};
use core::reducers::ReducedEvent;
use tokio::sync::{mpsc, watch};

use crate::bridge::{BootstrapError, UiBridge};

/// Named visual inspection scenarios supported by `--playground [scenario]`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PlaygroundScenario {
    /// Multi-turn thread with markdown, code block, table, collapsed tool card,
    /// diff summary, and a pending `echobot-sandboxed` `exec` approval card.
    #[default]
    Approval,
    /// Pending file-tool (`edit`) approval card demonstrating narrow
    /// `Always allow edit for <path>` eligibility.
    FileApproval,
    /// Codex-style external harness thread showing `Harness-managed` badges
    /// and enabled mid-turn steer capability.
    Harness,
    /// Mid-turn streaming thread showing `Thinking…` shimmer and active `Stop`.
    Streaming,
    /// Clean empty thread showcasing onboarding and empty state hierarchy.
    Empty,
}

impl PlaygroundScenario {
    /// Parses a CLI or environment scenario name, defaulting to
    /// [`Self::Approval`].
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "file" | "file-approval" | "file_approval" => Self::FileApproval,
            "harness" | "codex" => Self::Harness,
            "streaming" | "stream" => Self::Streaming,
            "empty" | "onboarding" => Self::Empty,
            _ => Self::Approval,
        }
    }

    /// Returns the seeded thread identifier for this scenario.
    #[must_use]
    pub fn thread_id(self) -> ThreadId {
        match self {
            Self::Approval => ThreadId::new("pg-thread-approval-exec"),
            Self::FileApproval => ThreadId::new("pg-thread-approval-file"),
            Self::Harness => ThreadId::new("pg-thread-harness"),
            Self::Streaming => ThreadId::new("pg-thread-streaming"),
            Self::Empty => ThreadId::new("pg-thread-empty"),
        }
    }

    /// Returns the owning agent identifier for this scenario.
    #[must_use]
    pub fn agent_id(self) -> AgentId {
        match self {
            Self::Harness => AgentId::new("pg-agent-codex"),
            Self::Empty => AgentId::new("pg-agent-ollama"),
            Self::Approval | Self::FileApproval | Self::Streaming => {
                AgentId::new("pg-agent-harbor")
            }
        }
    }
}

/// Seeded bridge and initial selection returned when launching the playground.
pub struct PlaygroundSeed {
    bridge: UiBridge,
    initial_agent_id: AgentId,
    initial_thread_id: ThreadId,
    scenario: PlaygroundScenario,
}

impl PlaygroundSeed {
    /// Returns the seeded [`UiBridge`].
    #[must_use]
    pub fn bridge(&self) -> &UiBridge {
        &self.bridge
    }

    /// Consumes the seed into `(UiBridge, AgentId, ThreadId, PlaygroundScenario)`.
    #[must_use]
    pub fn into_parts(self) -> (UiBridge, AgentId, ThreadId, PlaygroundScenario) {
        (
            self.bridge,
            self.initial_agent_id,
            self.initial_thread_id,
            self.scenario,
        )
    }
}

/// Deterministic offline [`ChatModel`] backing Design Playground turns.
struct PlaygroundChatModel;

impl ChatModel for PlaygroundChatModel {
    fn capabilities(&self) -> Capabilities {
        Capabilities::chat_model_default()
    }

    fn stream_turn<'a>(
        &'a self,
        _endpoint: &'a str,
        request: ChatModelRequest,
        _api_key: Option<&'a str>,
        cancel: watch::Receiver<bool>,
        sink: mpsc::Sender<ReducedEvent>,
    ) -> ChatModelFuture<'a, Result<(), ChatModelError>> {
        Box::pin(async move {
            let turn_id = request.turn_id;
            let item_id = ItemId::new(format!("{turn_id}:assistant"));
            let _ = sink
                .send(ReducedEvent {
                    id: EventId::new(format!("{turn_id}:start")),
                    payload: EventPayload::ItemStarted {
                        turn_id: turn_id.clone(),
                        item_id: item_id.clone(),
                        provider_item_id: None,
                        kind: ItemKind::AssistantMessage,
                    },
                })
                .await;

            let chunks = [
                "Playground reply streamed over the canonical `RuntimeHandle` seam.\n\n",
                "```rust\nlet verdict = policy.evaluate(&grants, &action);\n```\n\n",
                "- Delta coalescing batches token updates at **16–50 ms**.\n",
                "- Secrets never touch SQLite or transcripts.",
            ];
            for (ix, chunk) in chunks.iter().enumerate() {
                if *cancel.borrow() {
                    let _ = sink
                        .send(ReducedEvent {
                            id: EventId::new(format!("{turn_id}:interrupt")),
                            payload: EventPayload::TurnCompleted {
                                turn_id,
                                status: TurnTerminalStatus::Interrupted,
                                stop_reason: StopReason::local_interrupted(None),
                                usage: Usage::default(),
                                usage_mode: UsageUpdateMode::Cumulative,
                            },
                        })
                        .await;
                    return Ok(());
                }
                let _ = sink
                    .send(ReducedEvent {
                        id: EventId::new(format!("{turn_id}:delta:{ix}")),
                        payload: EventPayload::BlockDelta {
                            turn_id: turn_id.clone(),
                            item_id: item_id.clone(),
                            block_index: 0,
                            delta: BlockDelta::TextDelta {
                                text: (*chunk).to_owned(),
                            },
                        },
                    })
                    .await;
                tokio::time::sleep(Duration::from_millis(24)).await;
            }

            let full_text: String = chunks.concat();
            let _ = sink
                .send(ReducedEvent {
                    id: EventId::new(format!("{turn_id}:done-item")),
                    payload: EventPayload::ItemCompleted {
                        turn_id: turn_id.clone(),
                        item_id,
                        provider_item_id: None,
                        kind: ItemKind::AssistantMessage,
                        status: ItemTerminalStatus::Completed,
                        blocks: vec![Block::Text { text: full_text }],
                    },
                })
                .await;
            let _ = sink
                .send(ReducedEvent {
                    id: EventId::new(format!("{turn_id}:done-turn")),
                    payload: EventPayload::TurnCompleted {
                        turn_id,
                        status: TurnTerminalStatus::Completed,
                        stop_reason: StopReason::end_turn(Some("stop".to_owned())),
                        usage: Usage {
                            input_tokens: 412,
                            output_tokens: 96,
                            cached_input_tokens: 128,
                            reasoning_tokens: 0,
                            total_tokens: 508,
                        },
                        usage_mode: UsageUpdateMode::Cumulative,
                    },
                })
                .await;
            Ok(())
        })
    }

    fn list_models<'a>(
        &'a self,
        endpoint: &'a str,
        _api_key: Option<&'a str>,
    ) -> ChatModelFuture<'a, Result<Vec<ModelInfo>, ChatModelError>> {
        let is_ollama = endpoint.contains("11434");
        Box::pin(async move {
            if is_ollama {
                Ok(vec![
                    ModelInfo {
                        id: "qwen2.5-coder:14b".to_owned(),
                        display_name: Some("Qwen 2.5 Coder 14B".to_owned()),
                        owned_by: Some("ollama".to_owned()),
                        created: None,
                    },
                    ModelInfo {
                        id: "llama3.2:latest".to_owned(),
                        display_name: Some("Llama 3.2".to_owned()),
                        owned_by: Some("ollama".to_owned()),
                        created: None,
                    },
                ])
            } else {
                Ok(vec![
                    ModelInfo {
                        id: "gpt-4o-mini".to_owned(),
                        display_name: Some("GPT-4o mini".to_owned()),
                        owned_by: Some("openai".to_owned()),
                        created: None,
                    },
                    ModelInfo {
                        id: "gpt-4.1".to_owned(),
                        display_name: Some("GPT-4.1".to_owned()),
                        owned_by: Some("openai".to_owned()),
                        created: None,
                    },
                ])
            }
        })
    }
}

/// Builds a fixture-backed Design Playground [`UiBridge`] with realistic
/// multi-turn threads, tool cards, approval cards, and trust badges.
///
/// # Errors
///
/// Returns [`BootstrapError`] if the Tokio runtime or in-memory SQLite store
/// fails to initialize.
pub fn build_playground_seed(
    scenario: PlaygroundScenario,
) -> Result<PlaygroundSeed, BootstrapError> {
    let tokio_rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(BootstrapError::Tokio)?,
    );
    let mut store =
        Store::open_in_memory().map_err(|error| BootstrapError::Store(error.to_string()))?;
    let secrets = Arc::new(MemorySecretStore::new());

    let openai_id = ProviderInstanceId::new("openai");
    let ollama_id = ProviderInstanceId::new("ollama-local");
    let codex_id = ProviderInstanceId::new("codex-cli");

    let openai_provider = ProviderInstance {
        id: openai_id.clone(),
        kind: ProviderKind::OpenAiCompatible,
        display_name: "OpenAI".to_owned(),
        endpoint: Some(EndpointPreset::OpenAi.base_url().to_owned()),
    };
    let ollama_provider = ProviderInstance {
        id: ollama_id.clone(),
        kind: ProviderKind::OpenAiCompatible,
        display_name: "Ollama (local)".to_owned(),
        endpoint: Some(EndpointPreset::OllamaLocal.base_url().to_owned()),
    };
    let codex_provider = ProviderInstance {
        id: codex_id.clone(),
        kind: ProviderKind::CodexAppServer,
        display_name: "Codex CLI".to_owned(),
        endpoint: None,
    };

    if let Ok(key) = SecretKey::for_provider(&openai_id) {
        let _ = secrets.set(&key, SecretValue::new("sk-playground-demo-1234"));
    }

    store
        .upsert_provider(&openai_provider, true, Some("1234"))
        .map_err(|error| BootstrapError::Store(error.to_string()))?;
    store
        .upsert_provider(&ollama_provider, false, None)
        .map_err(|error| BootstrapError::Store(error.to_string()))?;
    store
        .upsert_provider(&codex_provider, false, None)
        .map_err(|error| BootstrapError::Store(error.to_string()))?;

    let harbor_agent_id = AgentId::new("pg-agent-harbor");
    let ollama_agent_id = AgentId::new("pg-agent-ollama");
    let codex_agent_id = AgentId::new("pg-agent-codex");

    store
        .create_agent(
            &harbor_agent_id,
            &AgentSpec {
                name: "Harbor Reviewer".to_owned(),
                workspace_root: "/workspace/echobot".to_owned(),
                instructions: "Verify protocol invariants and explain every tool step concisely."
                    .to_owned(),
                default_provider_id: Some(openai_id.clone()),
                default_model_id: Some("gpt-4o-mini".to_owned()),
            },
        )
        .map_err(|error| BootstrapError::Store(error.to_string()))?;
    store
        .create_agent(
            &ollama_agent_id,
            &AgentSpec {
                name: "Local Ollama".to_owned(),
                workspace_root: "/workspace/sandbox".to_owned(),
                instructions: "Local model workspace running over loopback Ollama.".to_owned(),
                default_provider_id: Some(ollama_id.clone()),
                default_model_id: Some("qwen2.5-coder:14b".to_owned()),
            },
        )
        .map_err(|error| BootstrapError::Store(error.to_string()))?;
    store
        .create_agent(
            &codex_agent_id,
            &AgentSpec {
                name: "Codex Harness".to_owned(),
                workspace_root: "/workspace/echobot".to_owned(),
                instructions: "External Codex app-server harness with Honest Split badges."
                    .to_owned(),
                default_provider_id: Some(codex_id.clone()),
                default_model_id: Some("o4-mini".to_owned()),
            },
        )
        .map_err(|error| BootstrapError::Store(error.to_string()))?;

    let openai_model = ModelRef::new(openai_id, "gpt-4o-mini");
    let ollama_model = ModelRef::new(ollama_id, "qwen2.5-coder:14b");
    let codex_model = ModelRef::new(codex_id, "o4-mini");

    seed_approval_exec_thread(&mut store, &harbor_agent_id, &openai_model)?;
    seed_approval_file_thread(&mut store, &harbor_agent_id, &openai_model)?;
    seed_streaming_thread(&mut store, &harbor_agent_id, &openai_model)?;
    seed_harness_thread(&mut store, &codex_agent_id, &codex_model)?;
    seed_empty_thread(&mut store, &ollama_agent_id, &ollama_model)?;

    let runtime = RuntimeHandle::new(
        store,
        secrets,
        Arc::new(PlaygroundChatModel),
        RuntimeConfig::default(),
    );
    let bridge = UiBridge::from_runtime(runtime, tokio_rt, true);

    Ok(PlaygroundSeed {
        bridge,
        initial_agent_id: scenario.agent_id(),
        initial_thread_id: scenario.thread_id(),
        scenario,
    })
}

fn persist_seeded_events(
    store: &mut Store,
    thread_id: &ThreadId,
    agent_id: &AgentId,
    title: &str,
    model: &ModelRef,
    capabilities: Capabilities,
    payloads: Vec<EventPayload>,
) -> Result<(), BootstrapError> {
    store
        .create_thread(thread_id, agent_id, title, model)
        .map_err(|error| BootstrapError::Store(error.to_string()))?;
    if payloads.is_empty() {
        return Ok(());
    }
    let mut session = Session::new(
        thread_id.clone(),
        agent_id.clone(),
        model.clone(),
        capabilities,
    );
    let mut events = Vec::with_capacity(payloads.len());
    for (ix, payload) in payloads.into_iter().enumerate() {
        let seq = Seq::new((ix as u64) + 1);
        let event = Event {
            id: EventId::new(format!("{thread_id}:seed:{seq}")),
            thread_id: thread_id.clone(),
            seq,
            payload,
        };
        session
            .apply_event(&event)
            .map_err(|error| BootstrapError::Store(error.to_string()))?;
        events.push(event);
    }
    let snapshot = session.snapshot();
    store
        .append_events_batch(thread_id, &events, Some(&snapshot))
        .map_err(|error| BootstrapError::Store(error.to_string()))?;
    Ok(())
}

fn seed_approval_exec_thread(
    store: &mut Store,
    agent_id: &AgentId,
    model: &ModelRef,
) -> Result<(), BootstrapError> {
    let thread_id = PlaygroundScenario::Approval.thread_id();
    let caps = Capabilities::chat_model_default();
    let turn1 = TurnId::new("pg-turn-1");
    let turn2 = TurnId::new("pg-turn-2");
    let read_call = ToolCallId::new("call-read-protocol");
    let exec_call = ToolCallId::new("call-exec-cargo");

    let payloads = vec![
        EventPayload::SessionOpened {
            agent_id: agent_id.clone(),
            model: model.clone(),
            capabilities: caps,
        },
        EventPayload::TurnStarted {
            turn_id: turn1.clone(),
            model: model.clone(),
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-t1-user"),
            provider_item_id: None,
            kind: ItemKind::UserMessage,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Text {
                text: "Inspect crates/core/src/protocol.rs and summarize our approval invariants before running tests."
                    .to_owned(),
            }],
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-t1-think"),
            provider_item_id: None,
            kind: ItemKind::Thinking,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Thinking {
                text: "Checked Session::validate_command and ApprovalPromptState transitions to confirm single-use consumption."
                    .to_owned(),
                redacted: false,
            }],
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-t1-read-call"),
            provider_item_id: None,
            kind: ItemKind::ToolCall,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::ToolUse {
                tool_call_id: read_call.clone(),
                name: "read".to_owned(),
                arguments_json: r#"{"path":"crates/core/src/protocol.rs","start_line":1,"end_line":64}"#.to_owned(),
                arguments_complete: true,
                sandbox_owner: SandboxOwner::Echobot,
            }],
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-t1-read-res"),
            provider_item_id: None,
            kind: ItemKind::ToolResult,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::ToolResult {
                tool_call_id: read_call,
                output: "Read 64 lines from crates/core/src/protocol.rs (canonical IDs, Capabilities, Session)."
                    .to_owned(),
                is_error: false,
                redacted: false,
                sandbox_owner: SandboxOwner::Echobot,
            }],
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-t1-diff"),
            provider_item_id: None,
            kind: ItemKind::AssistantMessage,
            status: ItemTerminalStatus::Completed,
            blocks: vec![
                Block::Text {
                    text: "Here is the verified protocol summary for Slice 2:\n\n| Boundary | Guarantee | Enforcement |\n| --- | --- | --- |\n| `Seq` & `Cursor` | Strictly monotonic replay | Kani Invariant 3 |\n| `SecretStore` | Masked `••••1234`, zero SQLite secrets | Keyring + Vault |\n| `exec` tool | Direct `argv`, one-shot approval only | ADR-04 |\n\n```rust\nlet floor = cursor.effective_floor(snapshot.snapshot_seq);\nassert!(event.seq > floor);\n```"
                        .to_owned(),
                },
                Block::DiffSummary {
                    path: "crates/core/src/protocol.rs".to_owned(),
                    added_lines: 83,
                    removed_lines: 42,
                    summary: "Canonical snapshot + cursor resume and approval state transitions."
                        .to_owned(),
                },
            ],
        },
        EventPayload::TurnCompleted {
            turn_id: turn1,
            status: TurnTerminalStatus::Completed,
            stop_reason: StopReason::end_turn(Some("stop".to_owned())),
            usage: Usage {
                input_tokens: 1240,
                output_tokens: 418,
                cached_input_tokens: 512,
                reasoning_tokens: 64,
                total_tokens: 1658,
            },
            usage_mode: UsageUpdateMode::Cumulative,
        },
        EventPayload::TurnStarted {
            turn_id: turn2.clone(),
            model: model.clone(),
        },
        EventPayload::ItemCompleted {
            turn_id: turn2.clone(),
            item_id: ItemId::new("pg-t2-user"),
            provider_item_id: None,
            kind: ItemKind::UserMessage,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Text {
                text: "Run cargo test -p core inside the sandbox to confirm all fixtures pass."
                    .to_owned(),
            }],
        },
        EventPayload::ApprovalRequested {
            turn_id: turn2,
            item_id: ItemId::new("pg-t2-approval"),
            tool_call_id: exec_call,
            tool_name: "exec".to_owned(),
            arguments_json: r#"{"program":"cargo","argv":["test","-p","core"]}"#.to_owned(),
            sandbox_owner: SandboxOwner::Echobot,
        },
    ];

    persist_seeded_events(
        store,
        &thread_id,
        agent_id,
        "Verify core protocol & tests",
        model,
        caps,
        payloads,
    )
}

fn seed_approval_file_thread(
    store: &mut Store,
    agent_id: &AgentId,
    model: &ModelRef,
) -> Result<(), BootstrapError> {
    let thread_id = PlaygroundScenario::FileApproval.thread_id();
    let caps = Capabilities::chat_model_default();
    let turn1 = TurnId::new("pg-file-turn-1");
    let edit_call = ToolCallId::new("call-edit-features");

    let payloads = vec![
        EventPayload::SessionOpened {
            agent_id: agent_id.clone(),
            model: model.clone(),
            capabilities: caps,
        },
        EventPayload::TurnStarted {
            turn_id: turn1.clone(),
            model: model.clone(),
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-f1-user"),
            provider_item_id: None,
            kind: ItemKind::UserMessage,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Text {
                text: "Update FEATURES.md to add the Slice 2 desktop shell entry.".to_owned(),
            }],
        },
        EventPayload::ApprovalRequested {
            turn_id: turn1,
            item_id: ItemId::new("pg-f1-approval"),
            tool_call_id: edit_call,
            tool_name: "edit".to_owned(),
            arguments_json: r#"{"path":"FEATURES.md","replace":"| Slice 2 UI | Shipped | crates/ui | check-fast + driver |"}"#.to_owned(),
            sandbox_owner: SandboxOwner::Echobot,
        },
    ];

    persist_seeded_events(
        store,
        &thread_id,
        agent_id,
        "File-scope edit approval",
        model,
        caps,
        payloads,
    )
}

fn seed_streaming_thread(
    store: &mut Store,
    agent_id: &AgentId,
    model: &ModelRef,
) -> Result<(), BootstrapError> {
    let thread_id = PlaygroundScenario::Streaming.thread_id();
    let caps = Capabilities::chat_model_default();
    let turn1 = TurnId::new("pg-stream-turn-1");
    let assistant_item = ItemId::new("pg-s1-assistant");

    let payloads = vec![
        EventPayload::SessionOpened {
            agent_id: agent_id.clone(),
            model: model.clone(),
            capabilities: caps,
        },
        EventPayload::TurnStarted {
            turn_id: turn1.clone(),
            model: model.clone(),
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-s1-user"),
            provider_item_id: None,
            kind: ItemKind::UserMessage,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Text {
                text: "Explain how delta coalescing keeps memory bounded on an 8 GB laptop."
                    .to_owned(),
            }],
        },
        EventPayload::ItemStarted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-s1-thinking"),
            provider_item_id: None,
            kind: ItemKind::Thinking,
        },
        EventPayload::BlockDelta {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-s1-thinking"),
            block_index: 0,
            delta: BlockDelta::ThinkingDelta {
                text: "Tracing TurnProcessor 16-50ms flush deadlines and RedactionStream suffix holdback…"
                    .to_owned(),
            },
        },
        EventPayload::ItemStarted {
            turn_id: turn1.clone(),
            item_id: assistant_item.clone(),
            provider_item_id: None,
            kind: ItemKind::AssistantMessage,
        },
        EventPayload::BlockDelta {
            turn_id: turn1,
            item_id: assistant_item,
            block_index: 0,
            delta: BlockDelta::TextDelta {
                text: "Streaming deltas are buffered inside `TurnProcessor` for **25 ms** (clamped to 16–50 ms), redacted as one continuous stream so secrets split across token boundaries are still caught, and committed to SQLite in batched transactions rather than per token."
                    .to_owned(),
            },
        },
    ];

    let _ = ItemStatus::InProgress;
    persist_seeded_events(
        store,
        &thread_id,
        agent_id,
        "Streaming coalescing trace",
        model,
        caps,
        payloads,
    )
}

fn seed_harness_thread(
    store: &mut Store,
    agent_id: &AgentId,
    model: &ModelRef,
) -> Result<(), BootstrapError> {
    let thread_id = PlaygroundScenario::Harness.thread_id();
    let caps = Capabilities::harness_default();
    let turn1 = TurnId::new("pg-harness-turn-1");
    let call_id = ToolCallId::new("codex-cmd-1");
    let pending_call = ToolCallId::new("codex-cmd-2");

    let payloads = vec![
        EventPayload::SessionOpened {
            agent_id: agent_id.clone(),
            model: model.clone(),
            capabilities: caps,
        },
        EventPayload::TurnStarted {
            turn_id: turn1.clone(),
            model: model.clone(),
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-h1-user"),
            provider_item_id: None,
            kind: ItemKind::UserMessage,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Text {
                text: "Check repository git status through the Codex CLI harness.".to_owned(),
            }],
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-h1-tool"),
            provider_item_id: Some("codex_item_1".to_owned()),
            kind: ItemKind::ToolCall,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::ToolUse {
                tool_call_id: call_id.clone(),
                name: "exec".to_owned(),
                arguments_json: r#"{"program":"git","argv":["status","--short"]}"#.to_owned(),
                arguments_complete: true,
                sandbox_owner: SandboxOwner::Harness,
            }],
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-h1-res"),
            provider_item_id: Some("codex_item_2".to_owned()),
            kind: ItemKind::ToolResult,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::ToolResult {
                tool_call_id: call_id,
                output: "M crates/ui/src/main.rs".to_owned(),
                is_error: false,
                redacted: false,
                sandbox_owner: SandboxOwner::Harness,
            }],
        },
        EventPayload::ItemCompleted {
            turn_id: turn1.clone(),
            item_id: ItemId::new("pg-h1-assistant"),
            provider_item_id: None,
            kind: ItemKind::AssistantMessage,
            status: ItemTerminalStatus::Completed,
            blocks: vec![Block::Text {
                text: "Codex native commands run outside `echobot`'s OS sandbox and are always labeled **Harness-managed** per ADR-03."
                    .to_owned(),
            }],
        },
        EventPayload::ApprovalRequested {
            turn_id: turn1,
            item_id: ItemId::new("pg-h1-approval"),
            tool_call_id: pending_call,
            tool_name: "exec".to_owned(),
            arguments_json: r#"{"program":"git","argv":["diff","--stat"]}"#.to_owned(),
            sandbox_owner: SandboxOwner::Harness,
        },
    ];

    let _ = ApprovalPromptState::Pending;
    persist_seeded_events(
        store,
        &thread_id,
        agent_id,
        "Codex Honest Split preview",
        model,
        caps,
        payloads,
    )
}

fn seed_empty_thread(
    store: &mut Store,
    agent_id: &AgentId,
    model: &ModelRef,
) -> Result<(), BootstrapError> {
    let thread_id = PlaygroundScenario::Empty.thread_id();
    persist_seeded_events(
        store,
        &thread_id,
        agent_id,
        "New local session",
        model,
        Capabilities::chat_model_default(),
        Vec::new(),
    )
}
