# Formal Protocol Statecharts

TLA+ models and rendered Mermaid statecharts for the deterministic core state machines:

- `Protocol.tla` — the canonical `Session` / `Turn` / `Item` / `Approval` lifecycle implemented in `crates/core/src/protocol.rs` and `crates/core/src/seq.rs`.
- `OpenAiSse.tla` — the OpenAI-compatible SSE reducer lifecycle implemented in `crates/core/src/reducers/openai_sse.rs`.

## Protocol lifecycle

### Reproduce with TLC (`statechart`)

```sh
.agents/skills/statechart/scripts/statechart \
  docs/formal/Protocol.tla \
  --config docs/formal/Protocol.cfg \
  --view docs/formal/view.mjs \
  --out /tmp/echobot-protocol-statechart
```

Latest verified run: **425 states, 1,594 steps** — all 8 invariants hold (`SessionTurnCoherence`, `ApprovalCoherence`, `ItemCoherence`, `TerminalTurnHasStopReason`, `ActiveTurnNoStopReason`, `SnapshotNeverExceedsSeq`, `SeqWithinBound`, `NoDeadlock`).

*View notes:* `SteerTurn`, `TakeSnapshot`, `DuplicateEvent`, and `Done` are hidden by `docs/formal/view.mjs` because they stay within the same chart state.

### Rendered Statechart

```mermaid
---
title: "echobot Canonical Session / Turn / Item / Approval Lifecycle"
---
stateDiagram-v2
  state "Legend" as legend {
    lg0: Ready
    lg1: Active
    lg2: Paused
    lg3: Terminal
  }
  class lg0 blue
  class lg1 teal
  class lg2 orange
  class lg3 purple
  s0: Idle (New)
  s1: Closed
  s2: Running
  s3: Running (Item Active)
  s4: Awaiting Approval
  s5: Idle (Completed)
  s6: Idle (Failed)
  s7: Idle (Interrupted)
  s8: Awaiting Approval (Item Active)
  [*] --> s0
  s0 --> s1: close session
  s0 --> s2: start turn
  s2 --> s3: start item
  s2 --> s4: request approval
  s2 --> s5: complete turn
  s2 --> s6: fail turn
  s2 --> s7: interrupt turn
  s3 --> s2: complete item
  s3 --> s8: request approval
  s3 --> s6: fail turn
  s3 --> s7: interrupt turn
  s4 --> s2: resolve approval
  s4 --> s8: start item
  s4 --> s6: fail turn
  s4 --> s7: interrupt turn
  s5 --> s2: start turn
  s5 --> s1: close session
  s6 --> s2: start turn
  s6 --> s1: close session
  s7 --> s2: start turn
  s7 --> s1: close session
  s8 --> s3: resolve approval
  s8 --> s4: complete item
  s8 --> s6: fail turn
  s8 --> s7: interrupt turn
  class s0 blue
  class s1 purple
  class s2 teal
  class s3 teal
  class s4 orange
  class s5 blue
  class s6 blue
  class s7 blue
  class s8 orange
```

## OpenAI-compatible SSE reducer lifecycle

### Reproduce with TLC (`statechart`)

```sh
.agents/skills/statechart/scripts/statechart \
  docs/formal/OpenAiSse.tla \
  --config docs/formal/OpenAiSse.cfg \
  --view docs/formal/OpenAiSse.view.mjs \
  --out /tmp/echobot-openai-sse-statechart
```

Latest verified run: **228 states, 1,008 steps** with `MaxToolCalls = 1` — all 9 invariants hold (`PhaseOutcomeCoherent`, `AllItemsOpenWhileStreaming`, `ItemsResolvedAtTermination`, `ItemIdsUnique`, `ToolCallsWithinBound`, `FailedTurnHasError`, `InvalidToolFailsItem`, `InvalidToolReportsError`, `NoDeadlock`).

*Model notes:* the model tracks item opens (thinking, message, refusal-opened message, tool calls), finish-reason recording, extra-choice reporting, provider failures, resource-limit failures, stream termination, and terminal item/turn status coherence. Repeated deltas on an already-open item are abstracted as no-ops; chunk/line/frame/output limits are represented by nondeterministic `LimitExceeded`; parser details, usage reconciliation, and stop-reason raw strings are omitted.

*View notes:* `ReportExtraChoice` and `IdleAfterTermination` are hidden by `docs/formal/OpenAiSse.view.mjs` because they stay within the same chart state.

### Rendered Statechart

```mermaid
---
title: "echobot OpenAI-compatible SSE Reducer Lifecycle"
---
stateDiagram-v2
  state "Legend" as legend {
    lg0: Streaming
    lg1: Terminal
  }
  class lg0 teal
  class lg1 purple
  s0: Streaming (empty)
  s1: Streaming (items open)
  s2: Finish reason recorded
  s3: Failed
  s4: Completed
  s5: Interrupted
  [*] --> s0
  s0 --> s1: an item opens
  s0 --> s2: a finish reason is recorded
  s0 --> s3: stream ends without a finish reason or provider error, malformed frame, or limit exceeded
  s1 --> s2: a finish reason is recorded
  s1 --> s3: stream ends without a finish reason or provider error, malformed frame, or limit exceeded
  s2 --> s3: stream ends [error finish reason] or provider error, malformed frame, or limit exceeded
  s2 --> s5: stream ends [interrupted or cancelled finish reason]
  s2 --> s4: stream ends [normal finish reason]
  class s0 teal
  class s1 teal
  class s2 teal
  class s3 purple
  class s4 purple
  class s5 purple
```
