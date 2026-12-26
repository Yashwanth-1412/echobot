# Formal Protocol Statechart

TLA+ model and rendered Mermaid statechart for the canonical `Session` / `Turn` / `Item` / `Approval` lifecycle implemented in `crates/core/src/protocol.rs` and `crates/core/src/seq.rs`.

## Reproduce with TLC (`statechart`)

```sh
.agents/skills/statechart/scripts/statechart \
  docs/formal/Protocol.tla \
  --config docs/formal/Protocol.cfg \
  --view docs/formal/view.mjs \
  --out /tmp/echobot-protocol-statechart
```

Latest verified run: **425 states, 1,594 steps** — all 8 invariants hold (`SessionTurnCoherence`, `ApprovalCoherence`, `ItemCoherence`, `TerminalTurnHasStopReason`, `ActiveTurnNoStopReason`, `SnapshotNeverExceedsSeq`, `SeqWithinBound`, `NoDeadlock`).

*View notes:* `SteerTurn`, `TakeSnapshot`, `DuplicateEvent`, and `Done` are hidden by `docs/formal/view.mjs` because they stay within the same chart state.

## Rendered Statechart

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
