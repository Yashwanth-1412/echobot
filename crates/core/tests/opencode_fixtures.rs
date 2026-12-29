//! Golden fixture replay tests for the OpenCode 2 reducer.
//!
//! Each `fixtures/opencode/<name>.input.jsonl` stream of SSE `data` payloads must
//! reduce to the payloads in `<name>.events.jsonl` and replay cleanly through
//! `Session::apply_event`.

use core::protocol::{
    AgentId, ApprovalDecisionKind, ApprovalPromptState, Block, Capabilities, Event, EventId,
    EventPayload, ItemKind, ItemStatus, ModelRef, ProviderInstanceId, SeqLog, Session,
    SessionStatus, StopReasonKind, StopReasonSource, ThreadId, TurnId, TurnStatus, Usage,
};
use core::reducers::ReducedEvent;
use core::reducers::opencode::{
    OpenCodeAction, OpenCodeConfig, OpenCodeErrorKind, OpenCodeLimits, OpenCodeReducer,
    classify_opencode_error,
};
use serde_json::{Value, json};
use std::error::Error;

type TestResult = Result<(), Box<dyn Error>>;

const SESSION: &str = "ses_fixture";

struct Fixture {
    name: &'static str,
    input: &'static str,
    golden: &'static str,
}

macro_rules! fixture {
    ($name:literal) => {
        Fixture {
            name: $name,
            input: include_str!(concat!("fixtures/opencode/", $name, ".input.jsonl")),
            golden: include_str!(concat!("fixtures/opencode/", $name, ".events.jsonl")),
        }
    };
}

const FIXTURES: &[Fixture] = &[
    fixture!("text_reasoning"),
    fixture!("tools"),
    fixture!("approvals"),
    fixture!("interrupted"),
    fixture!("failed"),
    fixture!("form"),
    fixture!("question_answered"),
    fixture!("malformed_form"),
    fixture!("orchestration_events"),
];

struct Reduced {
    events: Vec<ReducedEvent>,
    actions: Vec<OpenCodeAction>,
}

fn reducer(limits: OpenCodeLimits) -> OpenCodeReducer {
    let mut reducer = OpenCodeReducer::new(OpenCodeConfig {
        limits,
        ..OpenCodeConfig::new(TurnId::new("turn-1"), SESSION)
    });
    reducer.await_prompt("msg_prompt");
    reducer
}

fn feed(reducer: &mut OpenCodeReducer, events: &mut Vec<ReducedEvent>, event: Value) {
    events.extend(reducer.feed(&event).events);
}

fn session_event(id: &str, kind: &str, data: Value) -> Value {
    let mut data = data;
    data["sessionID"] = json!(SESSION);
    json!({ "id": id, "type": kind, "data": data })
}

fn started(reducer: &mut OpenCodeReducer, events: &mut Vec<ReducedEvent>) {
    let inbox = json!({ "inboxID": "msg_prompt" });
    feed(
        reducer,
        events,
        session_event("s1", "session.inbox.enqueued", inbox.clone()),
    );
    feed(
        reducer,
        events,
        session_event("s2", "session.execution.started", json!({})),
    );
    feed(
        reducer,
        events,
        session_event("s3", "session.inbox.delivered", inbox),
    );
}

fn reduce(input: &str) -> Result<Reduced, serde_json::Error> {
    let mut reducer = reducer(OpenCodeLimits::default());
    let mut reduced = Reduced {
        events: Vec::new(),
        actions: Vec::new(),
    };
    for line in input.lines().filter(|line| !line.trim().is_empty()) {
        let step = reducer.feed(&serde_json::from_str(line)?);
        reduced.events.extend(step.events);
        reduced.actions.extend(step.actions);
    }
    assert!(reducer.is_terminated());
    Ok(reduced)
}

fn replay(events: &[ReducedEvent]) -> Result<Session, Box<dyn Error>> {
    let model = ModelRef::new(ProviderInstanceId::new("opencode"), "opencode/big-pickle");
    let mut session = Session::new(
        ThreadId::new("thread-1"),
        AgentId::new("agent-1"),
        model.clone(),
        Capabilities::opencode_default(),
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
        session.apply_event(&Event {
            seq: outcome.seq(),
            id: reduced.id.clone(),
            thread_id: session.thread_id.clone(),
            payload: reduced.payload.clone(),
        })?;
    }
    assert_eq!(session.status, SessionStatus::Idle);
    assert!(session.turns.iter().all(|turn| {
        turn.status.is_terminal() && turn.items.iter().all(|item| item.status.is_terminal())
    }));
    Ok(session)
}

fn approval_states(session: &Session) -> Vec<(String, ApprovalPromptState)> {
    session
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .flat_map(|item| &item.blocks)
        .filter_map(|block| match block {
            Block::ApprovalPrompt {
                tool_name, state, ..
            } => Some((tool_name.clone(), *state)),
            _ => None,
        })
        .collect()
}

#[test]
fn golden_fixtures_match_and_replay_through_session() -> TestResult {
    for fixture in FIXTURES {
        let reduced = reduce(fixture.input)?;
        let actual = reduced
            .events
            .iter()
            .map(|event| serde_json::to_value(&event.payload))
            .collect::<Result<Vec<Value>, _>>()?;
        let expected = fixture
            .golden
            .lines()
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
        for (index, event) in reduced.events.iter().enumerate() {
            assert_eq!(event.id.as_str(), format!("turn-1:oc-{}", index + 1));
        }
        let forms: Vec<OpenCodeAction> = if fixture.name == "malformed_form" {
            vec![OpenCodeAction::CancelForm {
                form_id: "frm_ext".to_owned(),
            }]
        } else {
            Vec::new()
        };
        assert_eq!(reduced.actions, forms, "{}", fixture.name);
        replay(&reduced.events)?;
    }
    Ok(())
}

#[test]
fn replayed_turns_carry_terminal_status_usage_and_approval_outcomes() -> TestResult {
    let cases = [
        (
            "text_reasoning",
            TurnStatus::Completed,
            StopReasonKind::EndTurn,
            567,
        ),
        (
            "tools",
            TurnStatus::Completed,
            StopReasonKind::MaxTokens,
            205,
        ),
        (
            "interrupted",
            TurnStatus::Interrupted,
            StopReasonKind::Interrupted,
            40,
        ),
        ("failed", TurnStatus::Failed, StopReasonKind::Error, 0),
    ];
    for (name, status, stop, total) in cases {
        let fixture = FIXTURES
            .iter()
            .find(|fixture| fixture.name == name)
            .ok_or("unknown fixture")?;
        let session = replay(&reduce(fixture.input)?.events)?;
        let turn = session.turns.first().ok_or("missing turn")?;
        assert_eq!(turn.status, status, "{name}");
        assert_eq!(
            turn.stop_reason.as_ref().map(|reason| reason.kind),
            Some(stop),
            "{name}"
        );
        assert_eq!(turn.usage.total_tokens, total, "{name}");
    }

    let approvals = FIXTURES
        .iter()
        .find(|fixture| fixture.name == "approvals")
        .ok_or("unknown fixture")?;
    let session = replay(&reduce(approvals.input)?.events)?;
    assert_eq!(
        approval_states(&session),
        vec![
            (
                "external_directory".to_owned(),
                ApprovalPromptState::AcceptedOnce
            ),
            ("edit".to_owned(), ApprovalPromptState::Declined),
            ("shell".to_owned(), ApprovalPromptState::Declined),
        ]
    );
    Ok(())
}

#[test]
fn steer_keeps_the_turn_open_until_it_is_delivered() -> TestResult {
    let mut reducer = reducer(OpenCodeLimits::default());
    let mut events = Vec::new();
    started(&mut reducer, &mut events);
    events.extend(reducer.steer_accepted("msg_steer", "also update the docs"));
    feed(
        &mut reducer,
        &mut events,
        session_event("a", "session.execution.succeeded", json!({})),
    );
    assert!(reducer.is_held());
    assert!(!reducer.is_terminated());
    assert_eq!(reducer.undelivered_inputs(), vec!["msg_steer".to_owned()]);

    feed(
        &mut reducer,
        &mut events,
        session_event("b", "session.execution.started", json!({})),
    );
    assert!(!reducer.is_held());
    feed(
        &mut reducer,
        &mut events,
        session_event(
            "c",
            "session.inbox.delivered",
            json!({ "inboxID": "msg_steer" }),
        ),
    );
    feed(
        &mut reducer,
        &mut events,
        session_event("d", "session.execution.succeeded", json!({})),
    );
    assert!(reducer.is_terminated());
    let session = replay(&events)?;
    let turn = session.turns.first().ok_or("missing turn")?;
    assert_eq!(turn.status, TurnStatus::Completed);
    assert!(turn.items.iter().any(|item| {
        item.kind == ItemKind::UserMessage
            && item.blocks
                == vec![Block::Text {
                    text: "also update the docs".to_owned(),
                }]
    }));
    Ok(())
}

#[test]
fn held_success_completes_when_no_further_execution_arrives() -> TestResult {
    let mut reducer = reducer(OpenCodeLimits::default());
    let mut events = Vec::new();
    started(&mut reducer, &mut events);
    events.extend(reducer.steer_accepted("msg_steer", "one more thing"));
    assert!(reducer.finish_held().is_empty());
    feed(
        &mut reducer,
        &mut events,
        session_event("a", "session.execution.succeeded", json!({})),
    );
    events.extend(reducer.finish_held());
    assert!(reducer.is_terminated());
    let session = replay(&events)?;
    assert_eq!(
        session.turns.first().map(|turn| turn.status),
        Some(TurnStatus::Completed)
    );
    Ok(())
}

#[test]
fn local_decisions_and_interrupts_close_every_open_item() -> TestResult {
    let mut reducer = reducer(OpenCodeLimits::default());
    let mut events = Vec::new();
    started(&mut reducer, &mut events);
    for (id, call) in [("per_a", "call_a"), ("per_b", "call_b")] {
        let tool = json!({ "assistantMessageID": "msg_a", "id": call, "name": "shell" });
        feed(
            &mut reducer,
            &mut events,
            session_event(call, "session.tool.input.started", tool),
        );
        let asked = json!({
            "id": id,
            "action": "shell",
            "resources": ["make"],
            "source": { "type": "tool", "messageID": "msg_a", "id": call },
        });
        feed(
            &mut reducer,
            &mut events,
            session_event(id, "permission.asked", asked),
        );
    }
    assert!(!reducer.can_steer());
    assert!(reducer.has_pending_permissions());

    let first = events
        .iter()
        .find_map(|event| match &event.payload {
            EventPayload::ApprovalRequested { tool_call_id, .. } => Some(tool_call_id.clone()),
            _ => None,
        })
        .ok_or("missing approval")?;
    assert_eq!(
        reducer
            .permission(&first)
            .map(|permission| permission.request_id.as_str()),
        Some("per_a")
    );
    events.extend(reducer.resolve_approval(&first, ApprovalDecisionKind::Cancel));
    assert!(reducer.permission(&first).is_none());
    assert!(
        reducer
            .resolve_approval(&first, ApprovalDecisionKind::AcceptOnce)
            .is_empty()
    );
    let echoed = session_event(
        "r",
        "permission.replied",
        json!({ "requestID": "per_a", "reply": "reject" }),
    );
    assert!(reducer.feed(&echoed).events.is_empty());

    events.extend(reducer.force_interrupt("local_interrupt"));
    assert!(reducer.force_interrupt("again").is_empty());
    let late = session_event("late", "session.execution.succeeded", json!({}));
    assert!(reducer.feed(&late).events.is_empty());

    let session = replay(&events)?;
    let turn = session.turns.first().ok_or("missing turn")?;
    assert_eq!(turn.status, TurnStatus::Interrupted);
    assert_eq!(
        turn.stop_reason
            .as_ref()
            .map(|reason| (reason.source, reason.raw.as_deref())),
        Some((StopReasonSource::Local, Some("local_interrupt")))
    );
    assert!(
        turn.items
            .iter()
            .filter(|item| item.kind == ItemKind::ToolCall)
            .all(|item| item.status == ItemStatus::Interrupted)
    );
    assert_eq!(
        approval_states(&session),
        vec![
            ("shell".to_owned(), ApprovalPromptState::Cancelled),
            ("shell".to_owned(), ApprovalPromptState::Cancelled),
        ]
    );
    Ok(())
}

#[test]
fn limits_and_malformed_requests_fail_the_turn_closed() -> TestResult {
    let limits = OpenCodeLimits {
        max_output_bytes: 8,
        ..OpenCodeLimits::default()
    };
    let delta = json!({ "assistantMessageID": "msg_a", "ordinal": 0, "delta": "far too long" });
    let cases = [
        (
            limits,
            session_event("x", "session.text.delta", delta),
            "limit_exceeded",
        ),
        (
            OpenCodeLimits::default(),
            session_event("y", "permission.asked", json!({ "action": "shell" })),
            "protocol_error",
        ),
    ];
    for (limits, event, raw) in cases {
        let mut reducer = reducer(limits);
        let mut events = Vec::new();
        started(&mut reducer, &mut events);
        feed(&mut reducer, &mut events, event);
        assert!(reducer.is_terminated(), "{raw}");
        let session = replay(&events)?;
        let turn = session.turns.first().ok_or("missing turn")?;
        assert_eq!(turn.status, TurnStatus::Failed, "{raw}");
        assert_eq!(
            turn.stop_reason
                .as_ref()
                .and_then(|reason| reason.raw.as_deref()),
            Some(raw)
        );
        assert_eq!(turn.usage, Usage::default());
    }
    Ok(())
}

#[test]
fn oversized_approval_arguments_stay_valid_bounded_json() -> TestResult {
    let limits = OpenCodeLimits {
        max_approval_bytes: 4096,
        ..OpenCodeLimits::default()
    };
    let mut reducer = reducer(limits);
    let mut events = Vec::new();
    started(&mut reducer, &mut events);
    let tool = json!({ "assistantMessageID": "msg_a", "id": "call", "name": "write" });
    feed(
        &mut reducer,
        &mut events,
        session_event("t", "session.tool.input.started", tool),
    );
    let called = json!({
        "assistantMessageID": "msg_a",
        "id": "call",
        "input": { "path": "big.txt", "content": "é".repeat(100_000) },
    });
    feed(
        &mut reducer,
        &mut events,
        session_event("c", "session.tool.called", called),
    );
    let asked = json!({
        "id": "per",
        "action": "edit",
        "resources": ["big.txt"],
        "source": { "type": "tool", "messageID": "msg_a", "id": "call" },
    });
    feed(
        &mut reducer,
        &mut events,
        session_event("p", "permission.asked", asked),
    );
    let arguments = events
        .iter()
        .find_map(|event| match &event.payload {
            EventPayload::ApprovalRequested { arguments_json, .. } => Some(arguments_json.clone()),
            _ => None,
        })
        .ok_or("missing approval")?;
    assert!(arguments.len() <= 4096);
    let parsed: Value = serde_json::from_str(&arguments)?;
    assert_eq!(parsed["path"], "big.txt");
    assert!(
        parsed["content"]
            .as_str()
            .is_some_and(|content| content.contains("truncated"))
    );
    Ok(())
}

#[test]
fn error_classifier_categorizes_and_marks_retryability() {
    let cases = [
        (
            "rate_limit",
            Some(429),
            "Too many requests",
            OpenCodeErrorKind::RateLimit,
            true,
        ),
        (
            "error",
            Some(429),
            "Free usage limit reached",
            OpenCodeErrorKind::QuotaExceeded,
            false,
        ),
        (
            "auth",
            Some(401),
            "Invalid API key",
            OpenCodeErrorKind::Authentication,
            false,
        ),
        (
            "error",
            Some(400),
            "context length exceeded",
            OpenCodeErrorKind::ContextOverflow,
            false,
        ),
        (
            "error",
            Some(404),
            "model not found",
            OpenCodeErrorKind::ModelUnavailable,
            false,
        ),
        (
            "timeout",
            Some(504),
            "timed out",
            OpenCodeErrorKind::Timeout,
            true,
        ),
        (
            "network",
            None,
            "connection reset",
            OpenCodeErrorKind::Network,
            true,
        ),
        (
            "server",
            Some(502),
            "bad gateway",
            OpenCodeErrorKind::ServerError,
            true,
        ),
    ];
    for (err_type, status, message, expected_kind, expected_retryable) in cases {
        let classified = classify_opencode_error(err_type, status, message);
        assert_eq!(classified.kind, expected_kind, "{message}");
        assert_eq!(classified.retryable, expected_retryable, "{message}");
        assert!(!classified.friendly_message.is_empty(), "{message}");
    }
}

#[test]
fn interrupt_cancels_pending_questions_and_emits_cancel_actions() -> TestResult {
    let mut reducer = reducer(OpenCodeLimits::default());
    let mut events = Vec::new();
    started(&mut reducer, &mut events);
    let created = session_event(
        "f1",
        "form.created",
        json!({
            "form": {
                "id": "frm_wait",
                "sessionID": SESSION,
                "title": "Confirm",
                "fields": [{ "key": "ok", "type": "boolean" }]
            }
        }),
    );
    feed(&mut reducer, &mut events, created);
    assert!(reducer.has_pending_forms());
    assert!(!reducer.can_steer());
    assert_eq!(reducer.pending_form_ids(), vec!["frm_wait".to_owned()]);
    let step = reducer.feed(&session_event(
        "f2",
        "session.execution.interrupted",
        json!({ "reason": "user" }),
    ));
    assert_eq!(
        step.actions,
        vec![OpenCodeAction::CancelForm {
            form_id: "frm_wait".to_owned()
        }]
    );
    events.extend(step.events);
    assert!(reducer.is_terminated());
    assert!(!reducer.has_pending_forms());
    let session = replay(&events)?;
    let turn = session.turns.first().ok_or("missing turn")?;
    assert_eq!(turn.status, TurnStatus::Interrupted);
    Ok(())
}

#[test]
fn duplicate_orchestration_event_ids_are_ignored() -> TestResult {
    let mut reducer = reducer(OpenCodeLimits::default());
    let mut events = Vec::new();
    started(&mut reducer, &mut events);
    let retry = session_event(
        "dup_retry",
        "session.retry.scheduled",
        json!({
            "assistantMessageID": "msg_a1",
            "attempt": 1,
            "at": 1234,
            "error": { "type": "rate_limit", "message": "wait", "status": 429 }
        }),
    );
    let first = reducer.feed(&retry);
    let second = reducer.feed(&retry);
    assert_eq!(first.events.len(), 1);
    assert!(second.events.is_empty());
    events.extend(first.events);
    events.extend(
        reducer
            .feed(&session_event(
                "end",
                "session.execution.succeeded",
                json!({}),
            ))
            .events,
    );
    replay(&events)?;
    Ok(())
}
