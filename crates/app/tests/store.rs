use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use app::store::{AgentSpec, BatchAppendResult, NativeSession, Store, StoreError, StoredProvider};
use core::protocol::{
    AgentId, Block, BlockDelta, Capabilities, Cursor, Event, EventId, EventPayload, ItemId,
    ItemKind, ItemTerminalStatus, ModelRef, ProviderInstance, ProviderInstanceId, ProviderKind,
    Seq, SeqError, Session, SessionStatus, Snapshot, StopReason, ThreadId, TurnId,
    TurnTerminalStatus, Usage, UsageUpdateMode,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let unique = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "echobot-store-test-{}-{label}-{unique}",
            std::process::id()
        ));
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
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

fn fail(message: &str) -> Box<dyn std::error::Error> {
    std::io::Error::other(message.to_owned()).into()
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

fn seed_thread(
    store: &mut Store,
    suffix: &str,
) -> Result<(AgentId, ThreadId, ModelRef), Box<dyn std::error::Error>> {
    let provider_id = ProviderInstanceId::new(format!("provider-{suffix}"));
    let instance = provider_instance(
        provider_id.as_str(),
        ProviderKind::OpenAiCompatible,
        "Local provider",
        Some("http://127.0.0.1:11434/v1"),
    );
    store.upsert_provider(&instance, true, Some("1234"))?;
    let agent_id = AgentId::new(format!("agent-{suffix}"));
    let spec = AgentSpec {
        name: format!("Agent {suffix}"),
        workspace_root: format!("/workspace/{suffix}"),
        instructions: "Be precise.".to_owned(),
        default_provider_id: Some(provider_id.clone()),
        default_model_id: Some("test-model".to_owned()),
    };
    store.create_agent(&agent_id, &spec)?;
    let thread_id = ThreadId::new(format!("thread-{suffix}"));
    let model = ModelRef::new(provider_id, "test-model");
    store.create_thread(&thread_id, &agent_id, "Initial thread", &model)?;
    Ok((agent_id, thread_id, model))
}

fn make_event(thread_id: &ThreadId, seq: u64, id: &str, payload: EventPayload) -> Event {
    Event {
        seq: Seq::new(seq),
        id: EventId::new(id),
        thread_id: thread_id.clone(),
        payload,
    }
}

fn simple_event(thread_id: &ThreadId, seq: u64, id: &str) -> Event {
    make_event(thread_id, seq, id, EventPayload::SessionClosed)
}

fn apply_prefix(
    events: &[Event],
    count: usize,
    thread_id: &ThreadId,
    agent_id: &AgentId,
    model: &ModelRef,
) -> Result<Session, Box<dyn std::error::Error>> {
    let prefix = events
        .get(..count)
        .ok_or_else(|| fail("event prefix out of range"))?;
    let mut session = Session::new(
        thread_id.clone(),
        agent_id.clone(),
        model.clone(),
        Capabilities::chat_model_default(),
    );
    for event in prefix {
        session.apply_event(event)?;
    }
    Ok(session)
}

fn build_turn_events(
    thread_id: &ThreadId,
    agent_id: &AgentId,
    model: &ModelRef,
    turn_id: &TurnId,
    item_id: &ItemId,
) -> Result<(Vec<Event>, Snapshot, Snapshot), Box<dyn std::error::Error>> {
    let events = vec![
        make_event(
            thread_id,
            1,
            "ev-1",
            EventPayload::SessionOpened {
                agent_id: agent_id.clone(),
                model: model.clone(),
                capabilities: Capabilities::chat_model_default(),
            },
        ),
        make_event(
            thread_id,
            2,
            "ev-2",
            EventPayload::TurnStarted {
                turn_id: turn_id.clone(),
                model: model.clone(),
            },
        ),
        make_event(
            thread_id,
            3,
            "ev-3",
            EventPayload::ItemStarted {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                provider_item_id: Some("prov-item-1".to_owned()),
                kind: ItemKind::AssistantMessage,
            },
        ),
        make_event(
            thread_id,
            4,
            "ev-4",
            EventPayload::BlockDelta {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                block_index: 0,
                delta: BlockDelta::TextDelta {
                    text: "Hello".to_owned(),
                },
            },
        ),
        make_event(
            thread_id,
            5,
            "ev-5",
            EventPayload::BlockDelta {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                block_index: 0,
                delta: BlockDelta::TextDelta {
                    text: " world".to_owned(),
                },
            },
        ),
        make_event(
            thread_id,
            6,
            "ev-6",
            EventPayload::BlockDelta {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                block_index: 0,
                delta: BlockDelta::TextDelta {
                    text: "!".to_owned(),
                },
            },
        ),
        make_event(
            thread_id,
            7,
            "ev-7",
            EventPayload::ItemCompleted {
                turn_id: turn_id.clone(),
                item_id: item_id.clone(),
                provider_item_id: Some("prov-item-1".to_owned()),
                kind: ItemKind::AssistantMessage,
                status: ItemTerminalStatus::Completed,
                blocks: vec![Block::Text {
                    text: "Hello world!".to_owned(),
                }],
            },
        ),
        make_event(
            thread_id,
            8,
            "ev-8",
            EventPayload::UsageUpdated {
                turn_id: turn_id.clone(),
                usage: Usage {
                    input_tokens: 12,
                    output_tokens: 8,
                    cached_input_tokens: 2,
                    reasoning_tokens: 1,
                    total_tokens: 20,
                },
                mode: UsageUpdateMode::Cumulative,
            },
        ),
        make_event(
            thread_id,
            9,
            "ev-9",
            EventPayload::TurnCompleted {
                turn_id: turn_id.clone(),
                status: TurnTerminalStatus::Completed,
                stop_reason: StopReason::end_turn(Some("stop".to_owned())),
                usage: Usage {
                    input_tokens: 12,
                    output_tokens: 8,
                    cached_input_tokens: 2,
                    reasoning_tokens: 1,
                    total_tokens: 20,
                },
                usage_mode: UsageUpdateMode::Cumulative,
            },
        ),
    ];
    let snapshot_at_5 = Snapshot::new(apply_prefix(&events, 5, thread_id, agent_id, model)?);
    let snapshot_at_9 = Snapshot::new(apply_prefix(&events, 9, thread_id, agent_id, model)?);
    Ok((events, snapshot_at_5, snapshot_at_9))
}

fn populate_completed_thread(
    store: &mut Store,
    agent_id: &AgentId,
    model: &ModelRef,
    thread_id: &ThreadId,
) -> Result<Snapshot, Box<dyn std::error::Error>> {
    let turn_id = TurnId::new(format!("turn-{thread_id}"));
    let item_id = ItemId::new(format!("item-{thread_id}"));
    let (events, _snapshot_at_5, snapshot_at_9) =
        build_turn_events(thread_id, agent_id, model, &turn_id, &item_id)?;
    let result = store.append_events_batch(thread_id, &events, Some(&snapshot_at_9))?;
    assert_eq!(result.appended_count, events.len());
    assert_eq!(result.deduplicated_count, 0);
    assert_eq!(result.last_seq, Seq::new(9));
    Ok(snapshot_at_9)
}

fn count_rows(conn: &rusqlite::Connection, table: &str) -> Result<i64, Box<dyn std::error::Error>> {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    let count = conn.query_row(&sql, [], |row| row.get(0))?;
    Ok(count)
}

#[test]
fn store_and_data_survive_full_close_and_reopen() -> TestResult {
    let temp = TempDir::new("reopen")?;
    let path = temp.db_path();
    let agent_id;
    let thread_id;
    let model;
    let events;
    let snapshot_at_5;
    let snapshot_at_9;
    {
        let mut store = Store::open(&path)?;
        let (seeded_agent, seeded_thread, seeded_model) = seed_thread(&mut store, "reopen")?;
        agent_id = seeded_agent;
        thread_id = seeded_thread;
        model = seeded_model;
        let turn_id = TurnId::new("turn-reopen");
        let item_id = ItemId::new("item-reopen");
        let built = build_turn_events(&thread_id, &agent_id, &model, &turn_id, &item_id)?;
        events = built.0;
        snapshot_at_5 = built.1;
        snapshot_at_9 = built.2;
        let result = store.append_events_batch(&thread_id, &events, Some(&snapshot_at_5))?;
        assert_eq!(result.appended_count, 9);
        assert_eq!(result.deduplicated_count, 0);
        assert_eq!(result.last_seq, Seq::new(9));
    }
    let store = Store::open(&path)?;
    let thread = store
        .get_thread(&thread_id)?
        .ok_or_else(|| fail("thread missing after reopen"))?;
    assert_eq!(thread.agent_id, agent_id);
    assert_eq!(thread.model, model);
    assert_eq!(thread.last_seq, Seq::new(9));
    assert_eq!(thread.snapshot_seq, Seq::new(5));
    assert_eq!(thread.status, SessionStatus::Running);
    let resumed = store.load_resume_state(&thread_id, Cursor::ZERO)?;
    assert_eq!(resumed.snapshot, snapshot_at_5);
    assert_eq!(resumed.last_seq, Seq::new(9));
    assert_eq!(resumed.replay_events, events[5..].to_vec());
    let final_session = resumed
        .snapshot
        .clone()
        .replay_into_session(&resumed.replay_events)?;
    assert_eq!(final_session, snapshot_at_9.session);
    let exported = store.export_thread(&thread_id)?;
    assert_eq!(exported.thread, thread);
    assert_eq!(exported.events, events);
    assert_eq!(exported.snapshot, Some(snapshot_at_5));
    assert_eq!(exported.agent.id, agent_id);
    assert_eq!(
        exported.agent.default_provider_id,
        Some(model.provider.clone())
    );
    Ok(())
}

#[test]
fn provider_metadata_crud_and_secret_suffix_guard() -> TestResult {
    let mut store = Store::open_in_memory()?;
    let id = ProviderInstanceId::new("openai-main");
    let instance = provider_instance(
        id.as_str(),
        ProviderKind::OpenAiCompatible,
        "OpenAI Main",
        Some("https://api.openai.com/v1"),
    );
    store.upsert_provider(&instance, true, Some("1234"))?;
    let stored = store
        .get_provider(&id)?
        .ok_or_else(|| fail("provider missing after upsert"))?;
    assert_eq!(
        stored,
        StoredProvider {
            instance: instance.clone(),
            has_credential: true,
            masked_last4: Some("1234".to_owned()),
        }
    );
    let second_id = ProviderInstanceId::new("codex-local");
    let second = provider_instance(
        second_id.as_str(),
        ProviderKind::CodexAppServer,
        "Codex Local",
        None,
    );
    store.upsert_provider(&second, true, None)?;
    let listed = store.list_providers()?;
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].instance.id, second_id);
    assert_eq!(listed[1].instance.id, id);
    assert_eq!(listed[0].instance.kind, ProviderKind::CodexAppServer);
    assert!(listed[0].has_credential);
    assert_eq!(listed[0].masked_last4, None);

    let updated = provider_instance(
        id.as_str(),
        ProviderKind::OpenAiCompatible,
        "OpenAI Production",
        Some("https://example.invalid/v1"),
    );
    store.upsert_provider(&updated, true, Some("5678"))?;
    let stored = store
        .get_provider(&id)?
        .ok_or_else(|| fail("provider missing after update"))?;
    assert_eq!(stored.instance, updated);
    assert_eq!(stored.masked_last4.as_deref(), Some("5678"));

    let too_long = store.upsert_provider(&updated, true, Some("sk-proj-123456"));
    assert!(matches!(too_long, Err(StoreError::InvalidMaskedLast4)));
    let bad_chars = store.upsert_provider(&updated, true, Some("12-4"));
    assert!(matches!(bad_chars, Err(StoreError::InvalidMaskedLast4)));
    let empty = store.upsert_provider(&updated, true, Some(""));
    assert!(matches!(empty, Err(StoreError::InvalidMaskedLast4)));
    let unchanged = store
        .get_provider(&id)?
        .ok_or_else(|| fail("provider corrupted after rejected upsert"))?;
    assert_eq!(unchanged.masked_last4.as_deref(), Some("5678"));

    assert!(store.delete_provider(&id)?);
    assert!(store.get_provider(&id)?.is_none());
    assert!(!store.delete_provider(&id)?);
    assert_eq!(store.list_providers()?.len(), 1);
    Ok(())
}

#[test]
fn agent_crud_and_provider_reference_cleanup() -> TestResult {
    let mut store = Store::open_in_memory()?;
    let provider_id = ProviderInstanceId::new("local-ollama");
    let instance = provider_instance(
        provider_id.as_str(),
        ProviderKind::OpenAiCompatible,
        "Local Ollama",
        Some("http://127.0.0.1:11434/v1"),
    );
    store.upsert_provider(&instance, false, None)?;

    let agent_id = AgentId::new("agent-alpha");
    let spec = AgentSpec {
        name: "Alpha".to_owned(),
        workspace_root: "/tmp/alpha".to_owned(),
        instructions: "Do the thing.".to_owned(),
        default_provider_id: Some(provider_id.clone()),
        default_model_id: Some("qwen".to_owned()),
    };
    let created = store.create_agent(&agent_id, &spec)?;
    assert_eq!(created.id, agent_id);
    assert_eq!(created.name, "Alpha");
    assert_eq!(created.default_provider_id, Some(provider_id.clone()));
    assert_eq!(created.default_model_id.as_deref(), Some("qwen"));
    assert_eq!(store.get_agent(&agent_id)?, Some(created.clone()));
    assert_eq!(store.list_agents()?, vec![created.clone()]);

    let duplicate = store.create_agent(&agent_id, &spec);
    assert!(matches!(duplicate, Err(StoreError::AgentAlreadyExists(_))));
    let missing_provider_spec = AgentSpec {
        name: "Missing".to_owned(),
        workspace_root: "/tmp/missing".to_owned(),
        instructions: String::new(),
        default_provider_id: Some(ProviderInstanceId::new("no-such-provider")),
        default_model_id: None,
    };
    let missing_provider =
        store.create_agent(&AgentId::new("agent-missing"), &missing_provider_spec);
    assert!(matches!(
        missing_provider,
        Err(StoreError::ProviderNotFound(_))
    ));

    let updated_spec = AgentSpec {
        name: "Alpha Renamed".to_owned(),
        workspace_root: "/tmp/alpha-v2".to_owned(),
        instructions: "Ship carefully.".to_owned(),
        default_provider_id: Some(provider_id.clone()),
        default_model_id: Some("llama3".to_owned()),
    };
    let updated = store.update_agent(&agent_id, &updated_spec)?;
    assert_eq!(updated.created_at_ms, created.created_at_ms);
    assert_eq!(updated.name, "Alpha Renamed");
    assert_eq!(updated.workspace_root, "/tmp/alpha-v2");
    assert_eq!(updated.default_model_id.as_deref(), Some("llama3"));
    assert_eq!(store.get_agent(&agent_id)?, Some(updated));

    assert!(store.delete_provider(&provider_id)?);
    let cleaned = store
        .get_agent(&agent_id)?
        .ok_or_else(|| fail("agent missing after provider delete"))?;
    assert_eq!(cleaned.default_provider_id, None);
    assert_eq!(cleaned.default_model_id.as_deref(), Some("llama3"));

    assert!(store.delete_agent(&agent_id)?);
    assert!(store.get_agent(&agent_id)?.is_none());
    assert!(!store.delete_agent(&agent_id)?);
    assert!(store.list_agents()?.is_empty());
    Ok(())
}

#[test]
fn thread_crud_rejects_invalid_operations() -> TestResult {
    let mut store = Store::open_in_memory()?;
    let (agent_id, thread_id, model) = seed_thread(&mut store, "crud")?;
    let thread = store
        .get_thread(&thread_id)?
        .ok_or_else(|| fail("thread missing after create"))?;
    assert_eq!(thread.agent_id, agent_id);
    assert_eq!(thread.title, "Initial thread");
    assert_eq!(thread.model, model);
    assert_eq!(thread.status, SessionStatus::Idle);
    assert_eq!(thread.last_seq, Seq::ZERO);
    assert_eq!(thread.snapshot_seq, Seq::ZERO);
    assert_eq!(
        store.list_threads_for_agent(&agent_id)?,
        vec![thread.clone()]
    );

    let updated = store.update_thread_title(&thread_id, "Renamed thread")?;
    assert_eq!(updated.title, "Renamed thread");
    assert_eq!(updated.created_at_ms, thread.created_at_ms);
    assert_eq!(store.get_thread(&thread_id)?, Some(updated));

    let duplicate = store.create_thread(&thread_id, &agent_id, "Duplicate", &model);
    assert!(matches!(duplicate, Err(StoreError::ThreadAlreadyExists(_))));
    let orphan = store.create_thread(
        &ThreadId::new("orphan-thread"),
        &AgentId::new("missing-agent"),
        "Orphan",
        &model,
    );
    assert!(matches!(orphan, Err(StoreError::AgentNotFound(_))));
    let missing_update = store.update_thread_title(&ThreadId::new("missing"), "Nope");
    assert!(matches!(missing_update, Err(StoreError::ThreadNotFound(_))));

    assert!(store.delete_thread(&thread_id)?);
    assert!(store.get_thread(&thread_id)?.is_none());
    assert!(!store.delete_thread(&thread_id)?);
    assert!(store.list_threads_for_agent(&agent_id)?.is_empty());
    Ok(())
}

#[test]
fn batched_append_enforces_monotonic_seq_and_idempotent_events() -> TestResult {
    let mut store = Store::open_in_memory()?;
    let (_agent_id, thread_id, _model) = seed_thread(&mut store, "batch")?;
    let e1 = simple_event(&thread_id, 1, "e1");
    let e2 = simple_event(&thread_id, 2, "e2");
    let e3 = simple_event(&thread_id, 3, "e3");

    let first = store.append_events_batch(&thread_id, &[e1.clone(), e2.clone()], None)?;
    assert_eq!(
        first,
        BatchAppendResult {
            appended_count: 2,
            deduplicated_count: 0,
            last_seq: Seq::new(2),
        }
    );
    let replay_duplicate =
        store.append_events_batch(&thread_id, &[e1.clone(), e2.clone()], None)?;
    assert_eq!(
        replay_duplicate,
        BatchAppendResult {
            appended_count: 0,
            deduplicated_count: 2,
            last_seq: Seq::new(2),
        }
    );
    let mixed = store.append_events_batch(&thread_id, &[e1.clone(), e3.clone()], None)?;
    assert_eq!(
        mixed,
        BatchAppendResult {
            appended_count: 1,
            deduplicated_count: 1,
            last_seq: Seq::new(3),
        }
    );

    let gap_event = simple_event(&thread_id, 5, "e5");
    let gap = store.append_events_batch(&thread_id, &[gap_event], None);
    assert!(matches!(
        gap,
        Err(StoreError::Seq(SeqError::SeqGap {
            expected,
            actual
        })) if expected == Seq::new(4) && actual == Seq::new(5)
    ));
    let regression_event = simple_event(&thread_id, 3, "e3-regression");
    let regression = store.append_events_batch(&thread_id, &[regression_event], None);
    assert!(matches!(
        regression,
        Err(StoreError::Seq(SeqError::NonMonotonicSeq {
            expected_after,
            actual
        })) if expected_after == Seq::new(3) && actual == Seq::new(3)
    ));
    let wrong_thread_event = make_event(
        &ThreadId::new("other-thread"),
        4,
        "e4-wrong-thread",
        EventPayload::SessionClosed,
    );
    let wrong_thread = store.append_events_batch(&thread_id, &[wrong_thread_event], None);
    assert!(matches!(
        wrong_thread,
        Err(StoreError::EventThreadMismatch { .. })
    ));

    let e4 = simple_event(&thread_id, 4, "e4");
    let e6 = simple_event(&thread_id, 6, "e6");
    let rolled_back = store.append_events_batch(&thread_id, &[e4.clone(), e6], None);
    assert!(matches!(
        rolled_back,
        Err(StoreError::Seq(SeqError::SeqGap {
            expected,
            actual
        })) if expected == Seq::new(5) && actual == Seq::new(6)
    ));
    let exported = store.export_thread(&thread_id)?;
    assert_eq!(exported.events, vec![e1.clone(), e2.clone(), e3.clone()]);
    assert_eq!(
        store
            .get_thread(&thread_id)?
            .ok_or_else(|| fail("thread missing"))?
            .last_seq,
        Seq::new(3)
    );

    let dup_a = simple_event(&thread_id, 4, "dup-event");
    let dup_b = simple_event(&thread_id, 5, "dup-event");
    let dedup_in_batch = store.append_events_batch(&thread_id, &[dup_a, dup_b], None)?;
    assert_eq!(
        dedup_in_batch,
        BatchAppendResult {
            appended_count: 1,
            deduplicated_count: 1,
            last_seq: Seq::new(4),
        }
    );
    let e5 = simple_event(&thread_id, 5, "e5");
    let advance = store.append_events_batch(&thread_id, &[e5], None)?;
    assert_eq!(
        advance,
        BatchAppendResult {
            appended_count: 1,
            deduplicated_count: 0,
            last_seq: Seq::new(5),
        }
    );
    Ok(())
}

#[test]
fn append_batch_checks_snapshot_invariants() -> TestResult {
    let mut store = Store::open_in_memory()?;
    let (agent_a, thread_a, model_a) = seed_thread(&mut store, "snap-a")?;
    let (agent_b, thread_b, model_b) = seed_thread(&mut store, "snap-b")?;
    let turn_a = TurnId::new("turn-a");
    let item_a = ItemId::new("item-a");
    let (events_a, snapshot_a_5, snapshot_a_9) =
        build_turn_events(&thread_a, &agent_a, &model_a, &turn_a, &item_a)?;

    let ahead = store.append_events_batch(&thread_a, &[], Some(&snapshot_a_5));
    assert!(matches!(
        ahead,
        Err(StoreError::SnapshotAhead {
            snapshot_seq: 5,
            last_seq: 0
        })
    ));

    store.append_events_batch(&thread_a, &events_a, Some(&snapshot_a_5))?;

    let mut mismatched = snapshot_a_9.clone();
    mismatched.snapshot_seq = Seq::new(8);
    let mismatch = store.append_events_batch(&thread_a, &[], Some(&mismatched));
    assert!(matches!(
        mismatch,
        Err(StoreError::SnapshotSeqMismatch {
            snapshot_seq: 8,
            session_seq: 9
        })
    ));

    let turn_b = TurnId::new("turn-b");
    let item_b = ItemId::new("item-b");
    let (_events_b, snapshot_b_5, _snapshot_b_9) =
        build_turn_events(&thread_b, &agent_b, &model_b, &turn_b, &item_b)?;
    let thread_mismatch = store.append_events_batch(&thread_b, &[], Some(&snapshot_a_5));
    assert!(matches!(
        thread_mismatch,
        Err(StoreError::SnapshotThreadMismatch { .. })
    ));

    let regression_snapshot =
        Snapshot::new(apply_prefix(&events_a, 4, &thread_a, &agent_a, &model_a)?);
    let regression = store.append_events_batch(&thread_a, &[], Some(&regression_snapshot));
    assert!(matches!(
        regression,
        Err(StoreError::SnapshotRegression {
            previous: 5,
            requested: 4
        })
    ));

    let same_snapshot = store.append_events_batch(&thread_a, &[], Some(&snapshot_a_5))?;
    assert_eq!(
        same_snapshot,
        BatchAppendResult {
            appended_count: 0,
            deduplicated_count: 0,
            last_seq: Seq::new(9),
        }
    );
    assert!(matches!(
        store.append_events_batch(&thread_b, &[], Some(&snapshot_b_5)),
        Err(StoreError::SnapshotAhead {
            snapshot_seq: 5,
            last_seq: 0
        })
    ));
    Ok(())
}

#[test]
fn resume_snapshot_cursor_replay_and_prune_windows() -> TestResult {
    let temp = TempDir::new("resume")?;
    let path = temp.db_path();
    let mut store = Store::open(&path)?;
    let (agent_id, thread_id, model) = seed_thread(&mut store, "resume")?;
    let turn_id = TurnId::new("turn-resume");
    let item_id = ItemId::new("item-resume");
    let (events, snapshot_at_5, snapshot_at_9) =
        build_turn_events(&thread_id, &agent_id, &model, &turn_id, &item_id)?;
    store.append_events_batch(&thread_id, &events, Some(&snapshot_at_5))?;

    let zero = store.load_resume_state(&thread_id, Cursor::ZERO)?;
    assert_eq!(zero.snapshot, snapshot_at_5);
    assert_eq!(zero.replay_events, events[5..].to_vec());
    assert_eq!(zero.last_seq, Seq::new(9));

    let behind_snapshot = store.load_resume_state(&thread_id, Cursor::new(Seq::new(3)))?;
    assert_eq!(behind_snapshot.replay_events, events[5..].to_vec());
    let at_snapshot = store.load_resume_state(&thread_id, Cursor::new(Seq::new(5)))?;
    assert_eq!(at_snapshot.replay_events, events[5..].to_vec());
    let after_snapshot = store.load_resume_state(&thread_id, Cursor::new(Seq::new(6)))?;
    assert_eq!(after_snapshot.replay_events, events[6..].to_vec());
    let at_seven = store.load_resume_state(&thread_id, Cursor::new(Seq::new(7)))?;
    assert_eq!(at_seven.replay_events, events[7..].to_vec());
    let caught_up = store.load_resume_state(&thread_id, Cursor::new(Seq::new(9)))?;
    assert!(caught_up.replay_events.is_empty());
    let future = store.load_resume_state(&thread_id, Cursor::new(Seq::new(99)))?;
    assert!(future.replay_events.is_empty());
    assert_eq!(future.last_seq, Seq::new(9));

    let pruned_too_far = store.prune_events_through(&thread_id, Seq::new(6));
    assert!(matches!(
        pruned_too_far,
        Err(StoreError::PruneBeyondSnapshot {
            requested: 6,
            persisted: 5
        })
    ));
    assert_eq!(store.prune_events_through(&thread_id, Seq::new(5))?, 5);
    assert_eq!(store.prune_events_through(&thread_id, Seq::new(5))?, 0);
    let after_prune = store.load_resume_state(&thread_id, Cursor::ZERO)?;
    assert_eq!(after_prune.snapshot, snapshot_at_5);
    assert_eq!(after_prune.replay_events, events[5..].to_vec());

    let checkpoint = store.append_events_batch(&thread_id, &[], Some(&snapshot_at_9))?;
    assert_eq!(checkpoint.last_seq, Seq::new(9));
    let at_nine = store.load_resume_state(&thread_id, Cursor::ZERO)?;
    assert_eq!(at_nine.snapshot, snapshot_at_9);
    assert!(at_nine.replay_events.is_empty());
    assert_eq!(store.prune_events_through(&thread_id, Seq::new(9))?, 4);
    let too_far_again = store.prune_events_through(&thread_id, Seq::new(10));
    assert!(matches!(
        too_far_again,
        Err(StoreError::PruneBeyondSnapshot {
            requested: 10,
            persisted: 9
        })
    ));

    let fresh_thread = ThreadId::new("thread-no-snapshot");
    store.create_thread(&fresh_thread, &agent_id, "Fresh", &model)?;
    let no_snapshot = store.prune_events_through(&fresh_thread, Seq::new(1));
    assert!(matches!(
        no_snapshot,
        Err(StoreError::SnapshotMissing { requested: 1, .. })
    ));
    let initial_resume = store.load_resume_state(&fresh_thread, Cursor::ZERO)?;
    assert_eq!(initial_resume.snapshot.snapshot_seq, Seq::ZERO);
    assert_eq!(initial_resume.snapshot.session.thread_id, fresh_thread);
    assert!(initial_resume.replay_events.is_empty());
    assert_eq!(initial_resume.last_seq, Seq::ZERO);
    Ok(())
}

#[test]
fn snapshot_turns_items_and_cascade_deletes_leave_zero_rows() -> TestResult {
    let temp = TempDir::new("cascade")?;
    let path = temp.db_path();
    let agent_id;
    let thread_id;
    let model;
    {
        let mut store = Store::open(&path)?;
        let (seeded_agent, seeded_thread, seeded_model) = seed_thread(&mut store, "cascade")?;
        agent_id = seeded_agent;
        thread_id = seeded_thread;
        model = seeded_model;
        let snapshot = populate_completed_thread(&mut store, &agent_id, &model, &thread_id)?;
        assert_eq!(snapshot.snapshot_seq, Seq::new(9));
    }
    {
        let conn = rusqlite::Connection::open(&path)?;
        assert_eq!(count_rows(&conn, "threads")?, 1);
        assert_eq!(count_rows(&conn, "thread_events")?, 9);
        assert_eq!(count_rows(&conn, "thread_snapshots")?, 1);
        assert_eq!(count_rows(&conn, "turns")?, 1);
        assert_eq!(count_rows(&conn, "items")?, 1);
        let turn_row: (String, i64, Option<i64>) = conn.query_row(
            "SELECT status, usage_total_count, completed_seq FROM turns WHERE thread_id = ?1",
            rusqlite::params![thread_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!(turn_row, ("completed".to_owned(), 20, Some(9)));
        let item_row: (String, String) = conn.query_row(
            "SELECT kind, status FROM items WHERE thread_id = ?1",
            rusqlite::params![thread_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(
            item_row,
            ("assistant_message".to_owned(), "completed".to_owned())
        );
    }
    {
        let mut store = Store::open(&path)?;
        assert!(store.delete_thread(&thread_id)?);
    }
    {
        let conn = rusqlite::Connection::open(&path)?;
        for table in [
            "threads",
            "thread_events",
            "thread_snapshots",
            "turns",
            "items",
        ] {
            assert_eq!(
                count_rows(&conn, table)?,
                0,
                "residual rows left in {table} after delete_thread"
            );
        }
        assert_eq!(count_rows(&conn, "agents")?, 1);
        assert_eq!(count_rows(&conn, "provider_instances")?, 1);
    }
    {
        let mut store = Store::open(&path)?;
        let thread_two = ThreadId::new("thread-cascade-two");
        let thread_three = ThreadId::new("thread-cascade-three");
        store.create_thread(&thread_two, &agent_id, "Two", &model)?;
        store.create_thread(&thread_three, &agent_id, "Three", &model)?;
        populate_completed_thread(&mut store, &agent_id, &model, &thread_two)?;
        populate_completed_thread(&mut store, &agent_id, &model, &thread_three)?;
        assert!(store.delete_agent(&agent_id)?);
    }
    {
        let conn = rusqlite::Connection::open(&path)?;
        for table in [
            "threads",
            "thread_events",
            "thread_snapshots",
            "turns",
            "items",
            "agents",
        ] {
            assert_eq!(
                count_rows(&conn, table)?,
                0,
                "residual rows left in {table} after delete_agent"
            );
        }
        assert_eq!(count_rows(&conn, "provider_instances")?, 1);
    }
    Ok(())
}

#[test]
fn integer_boundaries_fail_closed_on_write_and_read() -> TestResult {
    let mut store = Store::open_in_memory()?;
    let (_agent_id, thread_id, _model) = seed_thread(&mut store, "bounds")?;
    let overflow = simple_event(&thread_id, u64::MAX, "ev-max");
    let overflow_err = store.append_events_batch(&thread_id, &[overflow], None);
    assert!(matches!(
        overflow_err,
        Err(StoreError::IntegerOutOfRange {
            field: "thread_events.seq"
        })
    ));
    let above_i64 = simple_event(&thread_id, i64::MAX as u64 + 1, "ev-above-i64");
    let above_err = store.append_events_batch(&thread_id, &[above_i64], None);
    assert!(matches!(
        above_err,
        Err(StoreError::IntegerOutOfRange {
            field: "thread_events.seq"
        })
    ));
    assert!(store.export_thread(&thread_id)?.events.is_empty());

    let temp = TempDir::new("bounds")?;
    let path = temp.db_path();
    let file_thread = {
        let mut file_store = Store::open(&path)?;
        let (_agent, thread, _model) = seed_thread(&mut file_store, "bounds-file")?;
        thread
    };
    {
        let conn = rusqlite::Connection::open(&path)?;
        conn.execute_batch("PRAGMA ignore_check_constraints = ON;")?;
        conn.execute(
            "UPDATE threads SET last_seq = -1 WHERE id = ?1",
            rusqlite::params![file_thread.as_str()],
        )?;
    }
    let file_store = Store::open(&path)?;
    let read_err = file_store.get_thread(&file_thread);
    assert!(matches!(
        read_err,
        Err(StoreError::IntegerOutOfRange {
            field: "threads.last_seq"
        })
    ));
    Ok(())
}

#[cfg(unix)]
#[test]
fn unix_permissions_and_symlink_database_paths_are_enforced() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let temp = TempDir::new("perms")?;
    let parent = temp.path().join("nested").join("data");
    let db_path = parent.join("echobot.sqlite");
    let store = Store::open(&db_path)?;
    let parent_mode = std::fs::metadata(&parent)?.permissions().mode() & 0o777;
    assert_eq!(parent_mode, 0o700);
    let db_mode = std::fs::metadata(&db_path)?.permissions().mode() & 0o777;
    assert_eq!(db_mode, 0o600);
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = db_path.as_os_str().to_os_string();
        sidecar.push(suffix);
        let sidecar_path = PathBuf::from(sidecar);
        if sidecar_path.exists() {
            let mode = std::fs::metadata(&sidecar_path)?.permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }
    drop(store);

    std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o644))?;
    let reopened = Store::open(&db_path)?;
    let repaired_mode = std::fs::metadata(&db_path)?.permissions().mode() & 0o777;
    assert_eq!(repaired_mode, 0o600);
    drop(reopened);

    let link_temp = TempDir::new("symlink")?;
    let target = link_temp.path().join("target.sqlite");
    let link = link_temp.path().join("link.sqlite");
    std::fs::write(&target, b"not a database")?;
    std::os::unix::fs::symlink(&target, &link)?;
    let rejected = Store::open(&link);
    assert!(matches!(rejected, Err(StoreError::InvalidPath(_))));
    let target_contents = std::fs::read(&target)?;
    assert_eq!(target_contents, b"not a database");
    Ok(())
}

#[test]
fn native_sessions_migrate_from_v1_and_cascade_with_threads_and_providers() -> TestResult {
    let temp = TempDir::new("native-sessions")?;
    let path = temp.db_path();
    let (thread_id, provider_id) = {
        let mut store = Store::open(&path)?;
        let (_agent, thread_id, model) = seed_thread(&mut store, "native")?;
        (thread_id, model.provider)
    };
    {
        let conn = rusqlite::Connection::open(&path)?;
        conn.execute_batch("DROP TABLE native_sessions; PRAGMA user_version = 1;")?;
    }

    let mut store = Store::open(&path)?;
    assert!(store.get_thread(&thread_id)?.is_some());
    assert_eq!(store.native_session(&thread_id, &provider_id)?, None);
    let session = |id: &str| NativeSession::new(id, "/workspace/native");
    store.set_native_session(&thread_id, &provider_id, &session("ses_first"))?;
    let enriched = NativeSession {
        session_id: "ses_second".to_owned(),
        workspace_root: "/workspace/native".to_owned(),
        parent_session_id: Some("ses_first".to_owned()),
        last_message_id: Some("msg_42".to_owned()),
        mcp_servers: vec!["orch".to_owned()],
        server_version: Some("2.6.7".to_owned()),
    };
    store.set_native_session(&thread_id, &provider_id, &enriched)?;
    assert_eq!(
        store.native_session(&thread_id, &provider_id)?,
        Some(enriched)
    );
    assert!(store.delete_provider(&provider_id)?);
    assert_eq!(store.native_session(&thread_id, &provider_id)?, None);

    let (_agent, second_thread, model) = seed_thread(&mut store, "native-second")?;
    store.set_native_session(&second_thread, &model.provider, &session("ses_third"))?;
    assert!(store.delete_thread(&second_thread)?);
    assert_eq!(store.native_session(&second_thread, &model.provider)?, None);
    Ok(())
}

#[test]
fn schema_uses_migrations_and_contains_no_secret_columns() -> TestResult {
    let temp = TempDir::new("schema")?;
    let path = temp.db_path();
    {
        let store = Store::open(&path)?;
        drop(store);
    }
    let conn = rusqlite::Connection::open(&path)?;
    let user_version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    assert_eq!(user_version, 3);
    let names: Vec<String> = {
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
             ORDER BY name ASC",
        )?;
        let rows = stmt.query_map([], |row| row.get(0))?;
        rows.collect::<Result<Vec<String>, _>>()?
    };
    let expected = [
        "agents",
        "items",
        "native_sessions",
        "provider_instances",
        "thread_events",
        "thread_snapshots",
        "threads",
        "turns",
    ];
    assert_eq!(
        names,
        expected
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<String>>()
    );
    let forbidden = ["secret", "api_key", "password", "token", "credential_value"];
    let mut provider_columns = Vec::new();
    for table in &names {
        let sql = format!("PRAGMA table_info(\"{}\")", table.replace('"', "\"\""));
        let mut stmt = conn.prepare(&sql)?;
        let columns = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<String>, _>>()?;
        for column in &columns {
            let lower = column.to_ascii_lowercase();
            for bad in forbidden {
                assert!(
                    !lower.contains(bad),
                    "table {table} column {column} contains forbidden substring {bad}"
                );
            }
        }
        if table == "provider_instances" {
            provider_columns = columns;
        }
    }
    assert!(
        provider_columns
            .iter()
            .any(|column| column == "has_credential")
    );
    assert!(
        provider_columns
            .iter()
            .any(|column| column == "masked_last4")
    );
    Ok(())
}

#[test]
fn v2_to_v3_migration_preserves_native_sessions_and_adds_metadata_columns() -> TestResult {
    let temp = TempDir::new("migrate-v3")?;
    let path = temp.db_path();
    let (thread_id, provider_id) = {
        let mut store = Store::open(&path)?;
        let (_agent, thread_id, model) = seed_thread(&mut store, "v2")?;
        (thread_id, model.provider)
    };
    {
        let conn = rusqlite::Connection::open(&path)?;
        conn.execute_batch(
            "DROP TABLE native_sessions;
             CREATE TABLE native_sessions (
                 thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
                 provider_id TEXT NOT NULL REFERENCES provider_instances(id) ON DELETE CASCADE,
                 session_id TEXT NOT NULL,
                 workspace_root TEXT NOT NULL,
                 updated_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (thread_id, provider_id)
             ) STRICT;
             PRAGMA user_version = 2;",
        )?;
        conn.execute(
            "INSERT INTO native_sessions (thread_id, provider_id, session_id, workspace_root, updated_at_ms)
             VALUES (?1, ?2, 'ses_legacy', '/workspace/v2', 1)",
            rusqlite::params![thread_id.as_str(), provider_id.as_str()],
        )?;
    }
    let store = Store::open(&path)?;
    let loaded = store
        .native_session(&thread_id, &provider_id)?
        .ok_or("missing migrated native session")?;
    assert_eq!(loaded.session_id, "ses_legacy");
    assert_eq!(loaded.workspace_root, "/workspace/v2");
    assert_eq!(loaded.parent_session_id, None);
    assert_eq!(loaded.last_message_id, None);
    assert!(loaded.mcp_servers.is_empty());
    assert_eq!(loaded.server_version, None);
    Ok(())
}
