//! Headless GPUI Kit UI integration tests exercising the production
//! `WorkspaceView`, `TranscriptViewModel`, approval transitions, capability
//! gating, trust badges, and overlay dismissal.

use std::time::Duration;

use core::protocol::{
    AgentId, ApprovalPromptState, Block, BlockDelta, Capabilities, Event, EventId, EventPayload,
    ItemId, ItemKind, ItemTerminalStatus, ModelRef, ProviderInstanceId, SandboxOwner, Seq, Session,
    SessionStatus, StopReason, ThreadId, ToolCallId, TurnId, TurnTerminalStatus, Usage,
    UsageUpdateMode,
};
use gpui_kit::component::ThemeMode;
use gpui_kit::test::{
    TestAppContextExt as _, TestEventExt as _, TestQueryExt as _, TestWindowExt as _,
};
use gpui_kit::{
    AnyWindowHandle, AppContext as _, Bounds, Entity, MouseButton, TestAppContext, WindowBounds,
    WindowOptions, px, size,
};
use ui::{
    PlaygroundScenario, TranscriptRowKind, TranscriptViewModel, WorkspaceInitialSelection,
    WorkspaceView, bind_workspace_keys, build_playground_seed, init_harbor_theme,
};

async fn open_playground_window(
    cx: &mut TestAppContext,
    scenario: PlaygroundScenario,
) -> Result<(AnyWindowHandle, Entity<WorkspaceView>), String> {
    let seed = build_playground_seed(scenario).map_err(|err| err.to_string())?;
    let (bridge, agent_id, thread_id, _) = seed.into_parts();
    let initial = WorkspaceInitialSelection::new()
        .with_agent(agent_id)
        .with_thread(thread_id);

    cx.update(|cx| {
        gpui_kit::init(cx);
        init_harbor_theme(cx, ThemeMode::Dark);
        bind_workspace_keys(cx);
    });

    let opening = cx.update(|cx| {
        gpui_kit::open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(Bounds::new(
                    Default::default(),
                    size(px(1280.), px(820.)),
                ))),
                ..Default::default()
            },
            cx,
            move |window, cx| cx.new(|cx| WorkspaceView::new(bridge, initial, window, cx)),
        )
    });
    let (handle, view) = opening.await.map_err(|err| err.to_string())?;
    Ok((handle, view))
}

#[test]
fn transcript_view_model_batches_deltas_and_preserves_stable_ids() {
    let thread_id = ThreadId::new("t-batch");
    let agent_id = AgentId::new("a-batch");
    let model = ModelRef::new(ProviderInstanceId::new("openai"), "gpt-4o-mini");
    let session = Session::new(
        thread_id.clone(),
        agent_id.clone(),
        model.clone(),
        Capabilities::chat_model_default(),
    );
    let mut vm = TranscriptViewModel::from_snapshot(session.snapshot());

    let turn_id = TurnId::new("turn-1");
    let assistant_id = ItemId::new("item-assistant");
    let batch_one = vec![
        Event {
            id: EventId::new("e1"),
            thread_id: thread_id.clone(),
            seq: Seq::new(1),
            payload: EventPayload::SessionOpened {
                agent_id,
                model: model.clone(),
                capabilities: Capabilities::chat_model_default(),
            },
        },
        Event {
            id: EventId::new("e2"),
            thread_id: thread_id.clone(),
            seq: Seq::new(2),
            payload: EventPayload::TurnStarted {
                turn_id: turn_id.clone(),
                model,
            },
        },
        Event {
            id: EventId::new("e3"),
            thread_id: thread_id.clone(),
            seq: Seq::new(3),
            payload: EventPayload::ItemCompleted {
                turn_id: turn_id.clone(),
                item_id: ItemId::new("item-user"),
                provider_item_id: None,
                kind: ItemKind::UserMessage,
                status: ItemTerminalStatus::Completed,
                blocks: vec![Block::Text {
                    text: "Hello".to_owned(),
                }],
            },
        },
        Event {
            id: EventId::new("e4"),
            thread_id: thread_id.clone(),
            seq: Seq::new(4),
            payload: EventPayload::ItemStarted {
                turn_id: turn_id.clone(),
                item_id: assistant_id.clone(),
                provider_item_id: None,
                kind: ItemKind::AssistantMessage,
            },
        },
        Event {
            id: EventId::new("e5"),
            thread_id: thread_id.clone(),
            seq: Seq::new(5),
            payload: EventPayload::BlockDelta {
                turn_id: turn_id.clone(),
                item_id: assistant_id.clone(),
                block_index: 0,
                delta: BlockDelta::TextDelta {
                    text: "First ".to_owned(),
                },
            },
        },
    ];

    let patch_one = vm.apply_events(&batch_one);
    assert!(patch_one.is_ok());
    if let Ok(patch) = patch_one {
        assert!(!patch.requires_reset());
        assert_eq!(patch.previous_len(), 0);
        assert_eq!(patch.new_len(), 2);
    }
    assert_eq!(vm.batches_applied(), 1);
    assert_eq!(vm.events_applied(), 5);
    assert_eq!(vm.cursor().as_u64(), 5);

    let first_assistant_row_id = vm.rows()[1].id().to_owned();

    let batch_two = vec![
        Event {
            id: EventId::new("e5"),
            thread_id: thread_id.clone(),
            seq: Seq::new(5),
            payload: EventPayload::BlockDelta {
                turn_id: turn_id.clone(),
                item_id: assistant_id.clone(),
                block_index: 0,
                delta: BlockDelta::TextDelta {
                    text: "duplicate ignored".to_owned(),
                },
            },
        },
        Event {
            id: EventId::new("e6"),
            thread_id: thread_id.clone(),
            seq: Seq::new(6),
            payload: EventPayload::BlockDelta {
                turn_id: turn_id.clone(),
                item_id: assistant_id.clone(),
                block_index: 0,
                delta: BlockDelta::TextDelta {
                    text: "second.".to_owned(),
                },
            },
        },
        Event {
            id: EventId::new("e7"),
            thread_id: thread_id.clone(),
            seq: Seq::new(7),
            payload: EventPayload::ItemCompleted {
                turn_id: turn_id.clone(),
                item_id: assistant_id,
                provider_item_id: None,
                kind: ItemKind::AssistantMessage,
                status: ItemTerminalStatus::Completed,
                blocks: vec![Block::Text {
                    text: "First second.".to_owned(),
                }],
            },
        },
        Event {
            id: EventId::new("e8"),
            thread_id,
            seq: Seq::new(8),
            payload: EventPayload::TurnCompleted {
                turn_id,
                status: TurnTerminalStatus::Completed,
                stop_reason: StopReason::end_turn(Some("stop".to_owned())),
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 5,
                    cached_input_tokens: 0,
                    reasoning_tokens: 0,
                    total_tokens: 15,
                },
                usage_mode: UsageUpdateMode::Cumulative,
            },
        },
    ];

    let patch_two = vm.apply_events(&batch_two);
    assert!(patch_two.is_ok());
    if let Ok(patch) = patch_two {
        assert!(!patch.requires_reset());
        assert_eq!(patch.previous_len(), 2);
        assert_eq!(patch.new_len(), 3);
        assert_eq!(patch.remeasure_range(), Some(1..2));
    }
    assert_eq!(vm.rows()[1].id(), first_assistant_row_id);
    assert_eq!(vm.batches_applied(), 2);
    assert_eq!(vm.events_applied(), 8);
    assert!(matches!(
        vm.rows()[1].kind(),
        TranscriptRowKind::AssistantMessage {
            text,
            streaming: false
        } if text == "First second."
    ));
}

#[test]
fn capability_gating_honors_steer_and_file_always_allow_rules() {
    let thread_id = ThreadId::new("t-cap");
    let agent_id = AgentId::new("a-cap");
    let model = ModelRef::new(ProviderInstanceId::new("openai"), "gpt-4o-mini");

    let mut chat_session = Session::new(
        thread_id.clone(),
        agent_id.clone(),
        model.clone(),
        Capabilities::chat_model_default(),
    );
    chat_session.status = SessionStatus::Running;
    chat_session.active_turn = Some(TurnId::new("t1"));
    let chat_vm = TranscriptViewModel::from_snapshot(chat_session.snapshot());
    let chat_policy = chat_vm.composer_policy("Harbor", true);
    assert!(!chat_policy.is_steer_enabled());
    assert!(chat_policy.is_stop_enabled());
    assert!(chat_policy.capability_note().is_some());

    let mut harness_session =
        Session::new(thread_id, agent_id, model, Capabilities::harness_default());
    harness_session.status = SessionStatus::Running;
    harness_session.active_turn = Some(TurnId::new("t1"));
    let harness_vm = TranscriptViewModel::from_snapshot(harness_session.snapshot());
    let harness_policy = harness_vm.composer_policy("Codex", true);
    assert!(harness_policy.is_steer_enabled());
    assert!(harness_policy.is_stop_enabled());
    assert_eq!(
        harness_vm.capabilities().sandbox_owner,
        SandboxOwner::Harness
    );

    assert!(ui::view_model::is_file_tool_always_allow_eligible("read"));
    assert!(ui::view_model::is_file_tool_always_allow_eligible("write"));
    assert!(ui::view_model::is_file_tool_always_allow_eligible("edit"));
    assert!(!ui::view_model::is_file_tool_always_allow_eligible("exec"));
    assert!(!ui::view_model::is_file_tool_always_allow_eligible(
        "mcp__fs__run"
    ));
}

#[gpui_kit::test]
async fn approval_exec_has_no_always_allow_and_locks_composer_until_decided(
    cx: &mut TestAppContext,
) {
    let opened = open_playground_window(cx, PlaygroundScenario::Approval).await;
    assert!(opened.is_ok());
    let Ok((handle, view)) = opened else {
        return;
    };

    let updated = cx.update_window(handle, |_, window, cx| {
        window.render_frame(cx);
        assert!(window.try_find("composer-approval-lock").is_some());
        assert_eq!(
            window.find("header-trust-badge").label(),
            Some("echobot-sandboxed")
        );
        assert!(window.try_find("approval-deny-call-exec-cargo").is_some());
        assert!(window.try_find("approval-once-call-exec-cargo").is_some());
        assert!(window.try_find("approval-always-call-exec-cargo").is_none());

        window.click("approval-deny-call-exec-cargo", cx);
    });
    assert!(updated.is_ok());

    cx.wait_for(handle, Duration::from_secs(2), |window, _| {
        window.try_find("composer-approval-lock").is_none()
    })
    .await;

    cx.update(|cx| {
        let transcript = view.read(cx).transcript();
        assert!(transcript.is_some());
        if let Some(vm) = transcript {
            assert!(vm.pending_approvals().is_empty());
            let declined = vm.rows().iter().any(|row| {
                matches!(
                    row.kind(),
                    TranscriptRowKind::ApprovalPrompt {
                        tool_call_id,
                        state: ApprovalPromptState::Declined,
                        ..
                    } if tool_call_id == &ToolCallId::new("call-exec-cargo")
                )
            });
            assert!(declined);
        }
    });
}

#[gpui_kit::test]
async fn approval_file_tool_offers_narrow_always_allow_and_transitions_to_receipt(
    cx: &mut TestAppContext,
) {
    let opened = open_playground_window(cx, PlaygroundScenario::FileApproval).await;
    assert!(opened.is_ok());
    let Ok((handle, view)) = opened else {
        return;
    };

    let updated = cx.update_window(handle, |_, window, cx| {
        window.render_frame(cx);
        let always_btn = window.try_find("approval-always-call-edit-features");
        assert!(always_btn.is_some());
        if let Some(btn) = always_btn {
            assert_eq!(btn.label(), Some("Always allow edit for FEATURES.md"));
        }
        window.click("approval-always-call-edit-features", cx);
    });
    assert!(updated.is_ok());

    cx.wait_for(handle, Duration::from_secs(2), |window, _| {
        window.try_find("composer-approval-lock").is_none()
    })
    .await;

    cx.update(|cx| {
        if let Some(vm) = view.read(cx).transcript() {
            let accepted = vm.rows().iter().any(|row| {
                matches!(
                    row.kind(),
                    TranscriptRowKind::ApprovalPrompt {
                        tool_call_id,
                        state: ApprovalPromptState::AcceptedAlwaysFileScope,
                        ..
                    } if tool_call_id == &ToolCallId::new("call-edit-features")
                )
            });
            assert!(accepted);
        }
    });
}

#[gpui_kit::test]
async fn harness_scenario_renders_harness_managed_badges_and_switches_threads(
    cx: &mut TestAppContext,
) {
    let opened = open_playground_window(cx, PlaygroundScenario::Harness).await;
    assert!(opened.is_ok());
    let Ok((handle, view)) = opened else {
        return;
    };

    let updated = cx.update_window(handle, |_, window, cx| {
        window.render_frame(cx);
        assert_eq!(
            window.find("header-trust-badge").label(),
            Some("Harness-managed")
        );
        assert_eq!(
            window.find("approval-badge-codex-cmd-2").label(),
            Some("Harness-managed")
        );

        let ollama_center = window.find_by_label("Local Ollama").bounds().center();
        window.pointer_down(ollama_center, MouseButton::Left, cx);
        window.pointer_up(ollama_center, MouseButton::Left, cx);
    });
    assert!(updated.is_ok());

    cx.update_window(handle, |_, window, cx| {
        window.render_frame(cx);
        assert_eq!(
            window.find("header-trust-badge").label(),
            Some("echobot-sandboxed")
        );
        assert!(window.try_find("transcript-empty-state").is_some());
    })
    .ok();

    cx.update(|cx| {
        assert_eq!(
            view.read(cx).selected_agent_id(),
            Some(&AgentId::new("pg-agent-ollama"))
        );
    });
}

#[gpui_kit::test]
async fn providers_dialog_opens_masks_api_key_and_dismisses_on_escape(cx: &mut TestAppContext) {
    let opened = open_playground_window(cx, PlaygroundScenario::Empty).await;
    assert!(opened.is_ok());
    let Ok((handle, _)) = opened else {
        return;
    };

    let clicked = cx.update_window(handle, |_, window, cx| {
        window.render_frame(cx);
        window.click("sidebar-providers-btn", cx);
    });
    assert!(clicked.is_ok());

    cx.wait_for(handle, Duration::from_secs(2), |window, _| {
        window.try_find("provider-apikey-input").is_some()
    })
    .await;

    let interacted = cx.update_window(handle, |_, window, cx| {
        window.render_frame(cx);
        assert!(window.try_find("save-provider-btn").is_some());

        window.click("provider-apikey-input", cx);
        window.input("sk-secret-value-9999", cx);
        assert_eq!(window.find("provider-apikey-input").value(), None);

        window.press("escape", cx);
    });
    assert!(interacted.is_ok());

    cx.wait_for(handle, Duration::from_secs(2), |window, _| {
        window.try_find("provider-apikey-input").is_none()
    })
    .await;
}
