//! Golden fixture replay tests for the OpenAI-compatible SSE reducer.
//!
//! Each `fixtures/openai_sse/<name>.sse` stream must reduce to the payloads in
//! `<name>.events.jsonl` and replay cleanly through `Session::apply_event`, with
//! identical events for every line ending and chunk boundary.

use core::protocol::{
    AgentId, Block, Capabilities, CoreError, Event, EventId, EventPayload, ItemId, ModelRef,
    ProviderInstanceId, SeqLog, Session, SessionStatus, StopReasonKind, StopReasonSource, ThreadId,
    TurnId, TurnStatus, Usage, UsageUpdateMode,
};
use core::reducers::ReducedEvent;
use core::reducers::openai_sse::{OpenAiSseConfig, OpenAiSseReducer, SseLimits};
use serde_json::Value;
use std::error::Error;

type TestResult = Result<(), Box<dyn Error>>;

struct Fixture {
    name: &'static str,
    sse: &'static str,
    golden: &'static str,
    usage_mode: UsageUpdateMode,
}

macro_rules! fixture {
    ($name:literal) => {
        fixture!($name, UsageUpdateMode::Cumulative)
    };
    ($name:literal, $usage_mode:expr) => {
        Fixture {
            name: $name,
            sse: include_str!(concat!("fixtures/openai_sse/", $name, ".sse")),
            golden: include_str!(concat!("fixtures/openai_sse/", $name, ".events.jsonl")),
            usage_mode: $usage_mode,
        }
    };
}

const FIXTURES: &[Fixture] = &[
    fixture!("text_keepalive_multiline"),
    fixture!("tool_args_fragmented_utf8"),
    fixture!("tool_args_invalid_at_close"),
    fixture!("tool_index_missing"),
    fixture!("tool_index_reused"),
    fixture!("tool_fragment_ambiguous"),
    fixture!("tool_identity_late"),
    fixture!("interleaved_reasoning_text_tools"),
    fixture!("trailing_usage_details"),
    fixture!("usage_cumulative_every_chunk"),
    fixture!("usage_delta_mode", UsageUpdateMode::Delta),
    fixture!("eof_without_finish_reason"),
    fixture!("eof_after_finish_reason"),
    fixture!("done_without_finish_reason"),
    fixture!("error_initial"),
    fixture!("error_mid_stream"),
    fixture!("error_event_frame"),
    fixture!("error_malformed_json"),
    fixture!("error_unframed_body"),
    fixture!("finish_reason_unknown"),
    fixture!("refusal"),
];

fn config(usage_mode: UsageUpdateMode) -> OpenAiSseConfig {
    OpenAiSseConfig {
        usage_mode,
        ..OpenAiSseConfig::new(TurnId::new("turn-1"))
    }
}

fn reduce<'a>(
    config: OpenAiSseConfig,
    chunks: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Vec<ReducedEvent>, CoreError> {
    let mut reducer = OpenAiSseReducer::new(config);
    let mut events = Vec::new();
    for chunk in chunks {
        if reducer.is_terminated() {
            break;
        }
        events.extend(reducer.feed(chunk)?);
    }
    events.extend(reducer.finish());
    Ok(events)
}

fn normalized_lf(sse: &str) -> String {
    sse.replace("\r\n", "\n")
}

fn streamed_blocks(session: &Session, item_id: &ItemId) -> Option<Vec<Block>> {
    session
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .find(|item| &item.id == item_id)
        .map(|item| item.blocks.clone())
}

fn as_streamed(blocks: &[Block]) -> Vec<Block> {
    let mut blocks = blocks.to_vec();
    for block in &mut blocks {
        if let Block::ToolUse {
            arguments_complete, ..
        } = block
        {
            *arguments_complete = false;
        }
    }
    blocks
}

fn replay(events: &[ReducedEvent]) -> Result<Session, Box<dyn Error>> {
    let model = ModelRef::new(ProviderInstanceId::new("openai-compat"), "test-model");
    let mut session = Session::new(
        ThreadId::new("thread-1"),
        AgentId::new("agent-1"),
        model.clone(),
        Capabilities::chat_model_default(),
    );
    let started = ReducedEvent {
        id: EventId::new("turn-1:start"),
        payload: EventPayload::TurnStarted {
            turn_id: TurnId::new("turn-1"),
            model,
        },
    };
    let mut log = SeqLog::new();
    for reduced in std::iter::once(&started).chain(events) {
        let outcome = log.append(reduced.id.clone(), ())?;
        assert!(!outcome.is_duplicate(), "duplicate event id {}", reduced.id);
        if let EventPayload::ItemCompleted {
            item_id, blocks, ..
        } = &reduced.payload
        {
            assert_eq!(
                streamed_blocks(&session, item_id),
                Some(as_streamed(blocks)),
                "streamed deltas diverge from final blocks of {item_id}"
            );
        }
        session.apply_event(&Event {
            seq: outcome.seq(),
            id: reduced.id.clone(),
            thread_id: session.thread_id.clone(),
            payload: reduced.payload.clone(),
        })?;
    }
    for reduced in events {
        assert!(log.append(reduced.id.clone(), ())?.is_duplicate());
    }
    assert_eq!(session.status, SessionStatus::Idle);
    assert!(session.turns.iter().all(|turn| {
        turn.status.is_terminal() && turn.items.iter().all(|item| item.status.is_terminal())
    }));
    Ok(session)
}

#[test]
fn golden_fixtures_match_and_replay_through_session() -> TestResult {
    for fixture in FIXTURES {
        let sse = normalized_lf(fixture.sse);
        let events = reduce(config(fixture.usage_mode), [sse.as_bytes()])?;
        let actual = events
            .iter()
            .map(|event| serde_json::to_value(&event.payload))
            .collect::<Result<Vec<Value>, _>>()?;
        let expected = fixture
            .golden
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(serde_json::from_str)
            .collect::<Result<Vec<Value>, _>>()?;
        for (index, (got, want)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(got, want, "{} event {index}", fixture.name);
        }
        assert_eq!(
            actual.len(),
            expected.len(),
            "{}: {actual:#?}",
            fixture.name
        );
        for (index, event) in events.iter().enumerate() {
            assert_eq!(event.id.as_str(), format!("turn-1:sse-{}", index + 1));
        }
        replay(&events)?;
    }
    Ok(())
}

#[test]
fn line_endings_and_chunk_boundaries_do_not_change_events() -> TestResult {
    for fixture in FIXTURES {
        let sse = normalized_lf(fixture.sse);
        let config = config(fixture.usage_mode);
        let baseline = reduce(config.clone(), [sse.as_bytes()])?;
        for ending in ["\n", "\r\n", "\r"] {
            let bytes = sse.replace('\n', ending).into_bytes();
            for stride in [1, 2, 3, 7, 13, 64, bytes.len()] {
                let events = reduce(config.clone(), bytes.chunks(stride))?;
                assert_eq!(
                    events, baseline,
                    "{} {ending:?} stride {stride}",
                    fixture.name
                );
                replay(&events)?;
            }
        }
        let bytes = sse.replace('\n', "\r\n").into_bytes();
        for split in 0..=bytes.len() {
            let (head, tail) = bytes.split_at(split);
            assert_eq!(
                reduce(config.clone(), [head, tail])?,
                baseline,
                "{} split at byte {split}",
                fixture.name
            );
        }
    }
    Ok(())
}

#[test]
fn turn_usage_is_never_double_counted() -> TestResult {
    let cases = [
        ("trailing_usage_details", 120, 30, 64, 16, 150),
        ("usage_cumulative_every_chunk", 10, 3, 8, 0, 13),
        ("usage_delta_mode", 10, 3, 0, 0, 13),
    ];
    for (name, input, output, cached, reasoning, total) in cases {
        let fixture = FIXTURES
            .iter()
            .find(|fixture| fixture.name == name)
            .ok_or("unknown fixture")?;
        let events = reduce(config(fixture.usage_mode), [fixture.sse.as_bytes()])?;
        let session = replay(&events)?;
        assert_eq!(
            session.turns.first().map(|turn| turn.usage),
            Some(Usage {
                input_tokens: input,
                output_tokens: output,
                cached_input_tokens: cached,
                reasoning_tokens: reasoning,
                total_tokens: total,
            }),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn terminated_reducer_rejects_new_input_and_finish_is_idempotent() -> TestResult {
    let completed: &[u8] = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\ndata: {\"error\":\"late\"}\n\n";
    let failed: &[u8] = b"data: {\"error\":\"boom\"}\n\n";
    for stream in [completed, failed] {
        let mut reducer = OpenAiSseReducer::new(config(UsageUpdateMode::Cumulative));
        let events = reducer.feed(stream)?;
        assert!(reducer.is_terminated());
        replay(&events)?;
        assert!(reducer.finish().is_empty());
        assert!(reducer.finish().is_empty());
        assert_eq!(reducer.feed(b"\r\n"), Ok(Vec::new()));
        assert!(matches!(
            reducer.feed(b"data: {\"choices\":[]}\n\n"),
            Err(CoreError::InvalidTransition { .. })
        ));
        assert!(reducer.finish().is_empty());
    }

    let mut empty = OpenAiSseReducer::new(config(UsageUpdateMode::Cumulative));
    let events = empty.finish();
    replay(&events)?;
    assert!(empty.finish().is_empty());
    Ok(())
}

fn assert_fails_locally(events: &[ReducedEvent], raw: &str, reason: &str) -> TestResult {
    let session = replay(events)?;
    let turn = session.turns.first().ok_or("missing turn")?;
    assert_eq!(turn.status, TurnStatus::Failed, "{reason}");
    let stop = turn.stop_reason.as_ref().ok_or("missing stop reason")?;
    assert_eq!(stop.kind, StopReasonKind::Error);
    assert_eq!(stop.source, StopReasonSource::Local);
    assert_eq!(stop.raw.as_deref(), Some(raw), "{reason}");
    let reasons: Vec<&str> = events
        .iter()
        .filter_map(|event| match &event.payload {
            EventPayload::Error {
                error: CoreError::InvalidInput { reason },
                ..
            } => Some(reason.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(reasons, [reason]);
    Ok(())
}

#[test]
fn limits_fail_closed() -> TestResult {
    let base = SseLimits::default();
    let cases = [
        (
            SseLimits {
                max_chunk_bytes: 8,
                ..base
            },
            "data: [DONE]\n\n",
            "chunk exceeds 8 bytes",
        ),
        (
            SseLimits {
                max_line_bytes: 16,
                ..base
            },
            "data: {\"choices\":[]}\n\n",
            "SSE line exceeds 16 bytes",
        ),
        (
            SseLimits {
                max_frame_bytes: 12,
                ..base
            },
            "data: {\"a\":1,\ndata: \"b\":2}\n\n",
            "SSE frame data exceeds 12 bytes",
        ),
        (
            SseLimits {
                max_output_bytes: 4,
                ..base
            },
            "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n",
            "response output exceeds 4 bytes",
        ),
        (
            SseLimits {
                max_tool_calls: 1,
                ..base
            },
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"a\"},{\"index\":1,\"id\":\"b\"}]}}]}\n\n",
            "response exceeds 1 tool calls",
        ),
    ];
    for (limits, stream, reason) in cases {
        let config = OpenAiSseConfig {
            limits,
            ..config(UsageUpdateMode::Cumulative)
        };
        let events = reduce(config, [stream.as_bytes()])?;
        assert_fails_locally(&events, "limit_exceeded", reason)?;
    }

    let config = OpenAiSseConfig {
        limits: SseLimits {
            max_line_bytes: 16,
            ..base
        },
        ..config(UsageUpdateMode::Cumulative)
    };
    let unterminated = [b'a'; 64];
    let events = reduce(config, unterminated.chunks(1))?;
    assert_fails_locally(&events, "limit_exceeded", "SSE line exceeds 16 bytes")
}

#[test]
fn invalid_utf8_fails_closed() -> TestResult {
    let stream: &[u8] = b"data: {\"choices\":[{\"delta\":{\"content\":\"\xff\"}}]}\n\n";
    let events = reduce(config(UsageUpdateMode::Cumulative), [stream])?;
    assert_fails_locally(&events, "invalid_utf8", "SSE line is not valid UTF-8")
}

#[test]
fn bom_id_and_retry_fields_are_handled() -> TestResult {
    let stream: &[u8] = b"\xef\xbb\xbfdata: {\"choices\":[{\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"}]}\nid: 42\nretry: 1500\nretry: soon\n\n";
    let mut reducer = OpenAiSseReducer::new(config(UsageUpdateMode::Cumulative));
    let mut events = Vec::new();
    for chunk in stream.chunks(1) {
        events.extend(reducer.feed(chunk)?);
    }
    assert_eq!(reducer.last_event_id(), Some("42"));
    assert_eq!(reducer.retry_ms(), Some(1500));
    events.extend(reducer.finish());
    let session = replay(&events)?;
    let turn = session.turns.first().ok_or("missing turn")?;
    assert_eq!(turn.status, TurnStatus::Completed);
    assert_eq!(
        turn.items.first().map(|item| item.blocks.clone()),
        Some(vec![Block::Text {
            text: "a".to_owned()
        }])
    );
    Ok(())
}
