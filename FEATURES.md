# FEATURES.md

Shared map of user-facing features so humans and agents use the same vocabulary when scoping, implementing, and verifying changes.

| Feature | Status | Entry point | Verified by |
| --- | --- | --- | --- |
| Canonical protocol, monotonic `Seq`, and `Snapshot + Cursor` replay | Shipped (Slice 2) | `crates/core/src/protocol.rs`, `crates/core/src/seq.rs` | `just check-verify` (Kani Invariant 3), `cargo test -p core` |
| OpenAI-compatible SSE streaming reducer | Shipped (Slice 2) | `crates/core/src/reducers/openai_sse.rs` | `crates/core/tests/openai_sse_fixtures.rs` (18 golden fixtures) |
| SQLite workspace persistence (providers, agents, threads, snapshots, batched events) | Shipped (Slice 2) | `crates/app/src/store.rs` | `crates/app/tests/store.rs` |
| Cross-platform credential store (OS keyring + Argon2id/XChaCha20-Poly1305 vault + redactor) | Shipped (Slice 2) | `crates/app/src/secrets/` | `crates/app/tests/secrets.rs` |
| OpenAI-compatible direct `ChatModel` streaming & embedded `RuntimeHandle` | Shipped (Slice 2) | `crates/app/src/chat_model.rs`, `crates/app/src/runtime.rs` | `crates/app/tests/chat_model.rs`, `crates/app/tests/runtime.rs` |
| OpenCode 2 HTTP/SSE `AgentRuntime` adapter (streaming, tools, approvals, interactive questions, attachments, MCP registration, retry/compaction/progress notices, fork/revert/history, catalog/usage limits, steer, interrupt, resume) | Shipped | `crates/core/src/reducers/opencode.rs`, `crates/app/src/opencode.rs`, `crates/app/src/runtime.rs` | `crates/core/tests/opencode_fixtures.rs`, `crates/app/tests/opencode.rs` |
| Thin `gpui-kit` Harbor desktop shell, provider/agent/audit overlays, and Design Playground | Shipped (Slice 2) | `crates/ui/src/workspace.rs`, `crates/ui/src/playground.rs` | `crates/ui/tests/ui/main.rs` (`#[gpui_kit::test]` + Slice 2 E2E), `screenshot_playground` (`gpui_kit::driver`) |
