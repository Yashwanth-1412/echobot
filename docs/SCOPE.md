# echobot — v0.1 Scope & Architecture Spec

## 1. Direction & Wedge

`echobot` is a lean, cross-platform Rust local agent workspace (`crates/core` + `crates/app` + `crates/ui` on `gpui-kit`, with `web/` React reserved for later) built for personal teammates and coding workflows on modest hardware (8 GB homelab / laptop).
Unlike multi-hundred-MB Electron/container stacks with default-open shells, `echobot` pairs **multi-engine BYO subscriptions + direct APIs/local models** with **deterministic, Kani-verified approvals and fail-closed OS sandboxing** at native single-binary memory overhead.

---

## 2. Architectural Decisions & Rationales (ADRs)

These decisions resolve the open questions from the research brief and align with workspace rules (`AGENTS.md`, `Cargo.toml`, `clippy.toml`, `deny.toml`).

### ADR-01: Embedded `app` Library in v0.1 Behind a Transport-Agnostic `core` Seam
- **Decision:** In v0.1, `crates/app` exposes an in-process library (`RuntimeHandle`) embedded inside `crates/ui` over bounded async channels using `core::protocol::{Command, Event, Snapshot, Cursor}`. `crates/app/src/main.rs` remains a thin headless CLI entry point. A separate local daemon (`echobotd` over Unix domain socket / authenticated loopback WebSocket) is deferred to v0.2 alongside `web/`.
- **Why:** A separate cross-platform daemon requires UDS/named-pipe/WS transport, socket auth, auto-spawn, and crash recovery before a single prompt runs. Embedding `app` behind the exact snapshot+cursor seam gives Zed-class single-binary startup and low RSS in v0.1 while keeping `web/` a thin transport wrapper in v0.2 with zero rewrite of `core` or `app`.

### ADR-02: Adapter Strategy — Two Proving-Ground Adapters in v0.1, ACP & Claude Code in v0.2
- **Adapter landscape evaluated:**

| Adapter Family | Examples | Wire Protocol | Auth Ownership | Tool Execution | Target |
| --- | --- | --- | --- | --- | --- |
| **Official Harness App-Server** | OpenAI Codex (`codex app-server`) | JSON-RPC 2.0 over stdio | Official CLI profile dir (status-only) | Native tools + approval RPCs; optional MCP | **v0.1 (`AgentRuntime`)** |
| **Direct OpenAI-Compat API** | OpenAI, OpenRouter, Ollama, LM Studio | HTTPS + SSE | OS keyring / encrypted vault (or local none) | `echobot`-hosted sandboxed tools | **v0.1 (`ChatModel`)** |
| **Official Harness CLI (NDJSON)** | Claude Code (`claude -p --output-format stream-json`) | NDJSON over stdio + MCP permission hook | Official CLI login (ToS-sensitive) | Native tools + MCP hook | **Spike 2 → v0.2** |
| **Agent Client Protocol (ACP)** | Zed, Gemini CLI, Goose, Copilot ACP | JSON-RPC 2.0 over stdio (`session/prompt`, `session/request_permission`) | Provider-owned CLI login | Client-provided `fs/*` + `terminal/*` or native | **v0.2** (primary multi-engine expansion) |
| **Third-Party Agent Servers** | OpenCode HTTP/SSE server | HTTP + SSE | Server-owned | Server-owned | **v0.1 (`AgentRuntime`)** |

- **Decision:** v0.1 ships **Codex `app-server`** (`AgentRuntime`), **OpenAI-compatible direct APIs** (`ChatModel`), and **OpenCode 2 HTTP/SSE** (`AgentRuntime`). Reducers in `crates/core` cover those wire protocols until new adapters land.
- **Why:** Shipping two distinct adapter classes proves the canonical protocol abstraction without building speculative reducers (ACP/OpenCode) or blocking v0.1 on Anthropic's third-party CLI ToS check.

### ADR-03: Host Harness Sandbox Ownership — Honest Split + Capability Gating
- **Decision:** Host harnesses (`codex app-server`) run on the host outside `echobot`'s OS sandbox and **never** receive `echobot`'s API-key vault or unrelated credential directories. Spike 3 tests routing Codex exclusively through `echobot`'s sandboxed MCP tool server. If Codex cannot disable its native tools cleanly, v0.1 uses **Honest Split**:
  1. All `echobot`-hosted tools (`ChatModel` built-ins + `echobot` MCP tools) execute inside `echobot`'s fail-closed OS sandbox and Kani-verified policy engine.
  2. Codex native tool calls surface Codex's own approval RPCs (`item/commandExecution/requestApproval` and file-change approvals) with an explicit **"Harness-managed"** badge in the UI. Modes are capability-gated, never silently emulated, and any unknown approval option kind is rejected (never treated as an approval).
- **Why:** Matches how Codex's own app-server protocol works (Codex needs network access to OpenAI and access to its official auth store) while preventing false security claims.

### ADR-04: `exec` Tool & Always-Allow Policy — Direct `argv` + One-Shot `exec` in v0.1
- **Decision:** `echobot`'s built-in `exec` tool spawns `<program>` with explicit `argv: Vec<String>` directly inside the OS sandbox (no `sh -c` shell wrapper). In v0.1, **`exec` always requires a fresh one-shot approval** bound to `(tool_call_id, canonical_args_digest)`. Narrow scoped **Always-Allow** grants apply only to `read`, `write`, and `edit` scoped to `(agent_id, canonical_workspace_root, tool_kind, normalized_relative_path_prefix)` persisted in SQLite. Explicit `Deny` rules always override any `AlwaysAllow` grant.
- **Why (plain English):** Allowing prefix rules over shell strings (`sh -c "git status && rm -rf ."`) lets a prompt-injected model chain destructive commands onto an approved prefix. Removing shell parsing and restricting always-allow to workspace file operations gives smooth ergonomics without opening a policy-bypass hole.

### ADR-05: `crates/core` Dependencies & Kani Verification Split
- **Decision:** `crates/core` keeps **zero runtime, async, or I/O dependencies** (no `tokio`, `reqwest`, `rusqlite`, `std::fs`, `std::process`, `std::net`), and permits pure data crates (`serde`, `serde_json`, `sha2`) that pass `deny.toml`. Inside `crates/core`, Kani proofs target only the **bounded canonical kernel** (`policy`, `approval`, `seq`, `sandbox`), completely decoupled from raw wire-JSON decoding (`reducers/`), which is verified with unit + fixture replay tests.
- **Why:** Kani symbolically explores all paths and explodes on unbounded `serde_json::Value` trees. Separating the bounded policy/approval/seq/sandbox kernel from wire reducers keeps `just check-verify` fast and mathematically complete.

### ADR-06: Cross-Platform v0.1 Sandbox, Keyring & `clippy.toml` Process Seam
- **Decision:**
  - **OS-agnostic `SandboxPolicy` in `crates/core`:** Defines canonical policy (`workspace_root`, `read_only_binds`, `network: Deny | Allow`, `env_allowlist`, `timeout_ms`, `argv`) plus deterministic, fail-closed backend renderers:
    - **Linux:** `bwrap` (bubblewrap) argv renderer — Kani-proven in `crates/core/src/proofs.rs` (workspace-only RW bind, `--clearenv`, `--unshare-net` unless explicitly allowed, process-group kill).
    - **macOS:** Seatbelt (`sandbox-exec`) SBPL profile renderer (default-deny, workspace-only RW, system read-only, network off by default, cleared env).
    - **Windows:** Restricted Job Object + workspace-scoped restricted token / AppContainer backend in `crates/app` (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, scrubbed env).
    - **Fail-closed everywhere:** If the platform sandbox binary/API is missing, unsupported, or policy validation fails, `echobot`-hosted tools return `SandboxUnavailable` / `PolicyRejected` and **never** execute unsandboxed.
  - **Cross-platform Credential Vault (`crates/app`):** Native OS keyring first (Linux Secret Service / macOS Keychain / Windows Credential Manager), with a passphrase-derived encrypted local vault fallback (`Argon2id` + `XChaCha20-Poly1305` AEAD, `0600` file perms) for headless Linux / minimal Omarchy setups without D-Bus Secret Service.
  - **Single Process-Runner Seam (`crates/app`):** Because `clippy.toml` disallows `std::process::Command::new` and `Cargo.toml` denies `allow_attributes`, `crates/app` centralizes all process spawning in one audited `process_runner` module using `#[expect(clippy::disallowed_methods, reason = "...")]` so no other module can bypass sandboxing or environment scrubbing.

---

## 3. Domain Glossary

Use these canonical terms consistently across `crates/core`, `crates/app`, `crates/ui`, and `FEATURES.md`:

| Term | Definition |
| --- | --- |
| **Agent** | A named local teammate profile with a canonical `workspace_root`, system instructions, default `ModelRef`, permission policy, and attached MCP/skill configuration. |
| **Thread** | A persistent, resumable conversation belonging to one `Agent`, stored in SQLite with a monotonic event `seq`. |
| **Turn** | One user prompt (or steer) plus the resulting assistant/tool response lifecycle until a terminal `StopReason`. |
| **Item** | A logical unit within a `Turn` (assistant message, thinking trace, tool call, tool result, approval prompt, error) with a stable internal `ItemId` separate from provider IDs. |
| **Block** | A typed content segment inside an `Item` (text, thinking, tool-use args, redacted output, diff summary). |
| **Adapter** | A provider integration in `crates/app` implementing either `AgentRuntime` (external harness like Codex `app-server`) or `ChatModel` (direct LLM API + `echobot` tool loop). |
| **Capabilities** | Explicit feature flags declared by an `Adapter` (`supports_steer`, `supports_native_approvals`, `supports_mcp_tools`, `sandbox_owner: Echobot | Harness`); UI and `app` gate behavior strictly on these flags. |
| **PolicyDecision** | Deterministic evaluation result: `Allow`, `RequireApproval`, or `Deny`. |
| **ApprovalRequest / ApprovalToken** | A single-use prompt bound to `(thread_id, turn_id, tool_call_id, args_digest, policy_epoch)`. Consuming or changing context invalidates it permanently. |
| **Grant** | A durable narrow `AlwaysAllow` rule scoped to `(agent_id, workspace_root, file_tool_kind, relative_path_prefix)` stored in SQLite; always subordinate to `Deny`. |
| **SandboxPolicy / SandboxPlan** | Pure canonical isolation rules (`SandboxPolicy`) validated and compiled into a fail-closed OS execution plan (`SandboxPlan`: Linux `bwrap` argv, macOS SBPL, or Windows restricted plan). |
| **Seq / Cursor / Snapshot** | `Seq` is a strictly monotonic per-thread `u64` event counter; `Cursor` is the last `Seq` acknowledged by a client; `Snapshot` is a point-in-time thread state at `snapshot_seq` used for reconnect/resume before replaying events with `seq > snapshot_seq`. |

---

## 4. Scope Boundaries

### Explicit v0.1 Scope
1. **Two adapter classes + model picker:**
   - `ChatModel`: OpenAI-compatible direct APIs (OpenAI, OpenRouter, Ollama, LM Studio) with streaming SSE + `echobot` agentic tool loop.
   - `AgentRuntime`: OpenAI Codex `app-server` via official local CLI login (1 profile dir per harness, status-only read; never copies, refreshes, or pools tokens), and OpenCode 2 over its authenticated loopback/external HTTP+SSE API with supervised native approvals.
   - Capability-gated UI controls (never emulated).
2. **Cross-platform credential vault:**
   - API keys stored in native OS keyring (Linux Secret Service, macOS Keychain, Windows Credential Manager) with passphrase-derived Argon2id + AEAD encrypted file fallback on headless/minimal Linux.
   - Server/runtime-side injection only, last-4 masked display, automatic secret redaction in logs, transcripts, and audit records.
3. **Persistent agent workspace (SQLite):**
   - Agent CRUD (name, `workspace_root`, instructions, default provider/model, policy rules).
   - Persistent threads with `Snapshot + Cursor` replay protocol, resumable turns, idempotent event dedupe, and sanitized export/delete.
4. **Sandboxed tools, deterministic approvals, stdio MCP & `SKILL.md`:**
   - `echobot`-hosted `read`, `write`, `edit`, and direct-argv `exec` tools running inside fail-closed OS sandboxes (Linux `bwrap`, macOS Seatbelt `sandbox-exec`, Windows restricted backend).
   - Default **Supervised** mode: deterministic `Allow` / `RequireApproval` / `Deny`, single-use exact-arg approvals, narrow scoped always-allow for workspace file tools (`read`/`write`/`edit`), append-only redacted audit log.
   - Stdio MCP client (tools gated through the same policy/approval engine) and workspace `SKILL.md` loader.
5. **Thin `gpui-kit` desktop UI:**
   - Provider setup, model picker, agent/thread sidebar, streaming transcript (coalesced deltas at 16–50 ms, batched UI updates, virtualized list), tool execution cards, approval/question cards, honest sandbox-ownership badges, sanitized export/delete, and audit log drawer.

### Deferred (v0.2)
- Claude Code official-CLI adapter (pending Spike 2 ToS & schema go/no-go).
- Generic ACP (`Agent Client Protocol`) adapter (Zed / Gemini CLI / Goose / Copilot ACP).
- Multi-account subscription switcher (multiple isolated profile directories per harness).
- Separate local daemon (`echobotd`) over authenticated UDS / WebSocket + `web/` React frontend.
- `exec` scoped always-allow rules (exact binary + safe argv allowlists).
- Scheduled/cron runs and heartbeat automations.
- Multi-bot channels, handoffs, and delegation threads.
- Long-term memory / learned skills.
- Git worktrees and file-level checkpoints/revert.
- Browser / Computer Use (CUA) tools.
- Remote/mobile/cloud sync, Composio/marketplace integrations, voice/media I/O, 10+ model engines.

### Never-Build List
- Electron, Node.js runtime, PostgreSQL, `pg-boss`, Docker/multi-container, or VM orchestration stack.
- LLM-as-sole permission gate or heuristic trust checkers.
- Full-access default mode or silent mode/capability emulation.
- Subscription token import, extraction, refresh, relay, or multi-user pooling.
- Copying OpenBot source code or using xAI/Grok branding.
- Passing secrets, vault paths, or raw tokens into tool sandboxes, host-harness environments, or persisted transcripts.
- Per-token SQLite writes (must coalesce deltas and persist at turn/item boundaries or batched checkpoints).
- Unsandboxed fallback for any `echobot`-hosted tool when OS sandboxing is unavailable.

---

## 5. User Stories & Testing Seams (`to-spec`)

### Core User Stories (v0.1)
1. As a local user, I want to add an OpenAI-compatible API key (OpenAI, OpenRouter) or local endpoint (Ollama, LM Studio) without storing plaintext secrets on disk, so that my credentials stay protected in my OS keyring or encrypted vault.
2. As a local user, I want to connect my existing Codex CLI login (status-only) without `echobot` copying or touching my auth tokens, so that I can use my subscription safely within provider terms.
3. As a local user, I want to create multiple agents with separate workspace folders, instructions, and default models, so that each project or teammate role stays isolated.
4. As a local user, I want to switch models from a model picker that honestly reflects each adapter's capabilities, so that unsupported features are disabled rather than silently faked.
5. As a local user, I want streaming responses to remain smooth and low-memory on an 8 GB machine even in long threads, so that the UI never stalls or OOMs.
6. As a local user, I want every thread to persist in SQLite and resume cleanly after restart via snapshot + cursor replay, so that I never lose conversation or pending approval state.
7. As a security-conscious user, I want `echobot` to start in Supervised mode and prompt me with exact tool name and arguments before running writes or commands, so that no model can silently modify files or execute binaries.
8. As a security-conscious user, I want an explicit `Deny` rule to override any `AlwaysAllow` grant, so that sensitive paths or actions can never be bypassed.
9. As a security-conscious user, I want each approval to apply once to the exact tool call and arguments I reviewed, so that a model cannot reuse an old approval for mutated arguments.
10. As a security-conscious user, I want `echobot`-hosted `read`/`write`/`edit`/`exec` tools to run inside a fail-closed OS sandbox with network disabled by default and cleared environment variables, so that tool execution cannot read host secrets or exfiltrate data.
11. As a security-conscious user, I want a clear visual badge showing whether a tool is `echobot`-sandboxed or `Harness-managed` (Codex native), so that I always know which boundary protects my machine.
12. As a local user, I want to grant narrow `AlwaysAllow` rules for `read`/`write`/`edit` within an agent's workspace, so that routine repo inspection does not cause approval fatigue.
13. As a local user, I want to attach local stdio MCP servers and load workspace `SKILL.md` instructions with every MCP tool call still subject to policy and approvals, so that I can extend my agents safely.
14. As a local user, I want an append-only redacted audit log and one-click sanitized thread export or permanent deletion, so that I can inspect tool history and remove sensitive sessions cleanly.

### Testing Seams (Highest-Level External Behavior)
Prefer testing at three clean, stable seams rather than internal helpers:
1. **`crates/core` Pure State-Machine & Proof Seam:**
   - Kani proofs (`just check-verify`) over the bounded policy, approval, seq, and sandbox kernel (`crates/core/src/proofs.rs`).
   - Deterministic fixture-replay tests over wire reducers (`raw wire frames -> Vec<CanonicalEvent>`), asserting normalized blocks, usage reconciliation, out-of-order replay, and error preservation.
2. **`crates/app` `RuntimeHandle` Integration Seam:**
   - End-to-end command/event tests driving `RuntimeHandle` with temporary SQLite DB, in-memory `SecretStore` fake, and recorded mock SSE / mock Codex JSON-RPC child process.
   - Real OS-sandbox integration tests verifying workspace-only access, cleared env, network denial, process-group kill, and fail-closed error when the sandbox binary is absent.
3. **`crates/ui` GPUI Headless / View-Model Seam:**
   - Pure snapshot+delta view-model projection tests + GPUI test-context rendering checks for transcript batching, approval card state transitions, capability gating, and harness-managed badges.

---

## 6. Pre-Implementation Spikes (4 Timeboxed Spikes Before Slice 2)

Desktop UI (`gpui-kit` 1.1.0 for v0.1, `web/` React later) is already decided and skipped. Run these 4 short spikes before locking Slice 2–5 implementation details:

| # | Spike | Timebox | What to Validate | Pass / Fallback Exit Criteria |
| --- | --- | --- | --- | --- |
| **S1** | **Codex `app-server` Schema, Auth & Approvals** | 0.5 day | Spawn local `codex app-server`; verify `initialize` → `initialized` → `thread/start` → `turn/start`, `thread/resume` best-effort replay (`item/started` / `item/completed`), `item/commandExecution/requestApproval` + file-change approvals (`accept`/`decline`/`cancel`), model catalog + usage fields, and read-only login status check on the official profile dir. | **Pass:** Capture real JSON-RPC transcripts as golden test fixtures for `crates/core` and document exact method/event schema. **Fallback:** Pin minimum supported `codex` CLI version and degrade optional fields via `Capabilities`. |
| **S2** | **Claude Code Official-CLI Contract & ToS Check** | 0.5 day | Review current Anthropic Consumer/Commercial ToS regarding third-party local desktop UIs driving the user's official `claude` binary; inspect `claude -p --output-format stream-json --input-format stream-json` and `--permission-prompt-tool` stability. | **Pass:** Written Go/No-Go note recorded in `docs/` for v0.2 planning. **No-Go / Unclear ToS:** Keep Claude Code strictly out of `echobot` (API-key / ACP path only in v0.2). |
| **S3** | **Host Harness ↔ OS-Sandbox (`bwrap`/Seatbelt) MCP POC** | 0.5 day | Run a minimal stdio MCP server exposing 1 sandboxed tool (`read` inside `bwrap` / Seatbelt) and connect `codex app-server` to it; test whether Codex can disable its built-in shell/file tools cleanly so 100% of tool calls traverse our MCP server. | **Pass (Full MCP Routing):** Use `echobot` sandboxed MCP tools as Codex default in Slice 4. **Fallback (Expected):** Lock **Honest Split** (ADR-03) — forward Codex native approvals with explicit `Harness-managed` badge. |
| **S4** | **Cross-Platform Keyring & OS Sandbox Fallback (Omarchy / Linux + macOS/Windows)** | 0.5 day | Test D-Bus Secret Service on Omarchy and headless Linux (no D-Bus); prototype `Argon2id` + `XChaCha20-Poly1305` encrypted local vault fallback (`0600` perms); verify `bwrap` user-namespace flags on Linux, `sandbox-exec` SBPL profile on macOS, and Windows restricted Job Object feasibility. | **Pass:** Confirm exact crate choices pass `cargo deny check` (`deny.toml` license allowlist) and confirm fail-closed behavior when keyring or sandbox backend is missing. |

---

## 7. Small Vertical Tracer-Bullet Slices (Slice 2 → Slice 5)

*(Slice 1 is the completed workspace scaffold: `core`, `app`, `ui`, CI, lints, and Kani smoke proof.)*

### Slice 2: Canonical Protocol, SQLite Persistence & Direct `ChatModel` Streaming
**Goal:** End-to-end working local agent chat with persistent SQLite workspace, OS keyring/encrypted vault, OpenAI-compatible streaming (OpenAI/OpenRouter/Ollama/LM Studio), and virtualized `gpui-kit` transcript.

- **PR ordering:** Land `crates/core/src/protocol.rs`, `crates/core/src/seq.rs`, and the Kani `seq` proof first as a small standalone PR on `main` before fanning out `crates/app` and `crates/ui` work in parallel worktrees.
- **Dependency check:** Verify `serde`, `serde_json`, and `sha2` (added to `crates/core`) pass `cargo deny check` against `deny.toml` before merging.
- **`crates/core` ownership:**
  - `protocol.rs`: Canonical IDs (`AgentId`, `ThreadId`, `TurnId`, `ItemId`), `ProviderInstance`, `ModelRef`, `Capabilities`, `Session`/`Turn`/`Item`/`Block`, `Command`, `Event`, `Snapshot`, `Cursor`, `StopReason` (with raw stop reason preserved), `Usage`, `CoreError`.
  - `seq.rs`: Monotonic per-thread `Seq` generator, snapshot+cursor replay filter, and idempotent event deduplicator.
  - `reducers/openai_sse.rs`: Pure SSE reducer handling partial tool-arg JSON until close, missing/reused indices, interleaved text/thinking/tool blocks, trailing usage chunks, cumulative vs delta usage, EOF without stop, and HTTP 200 error events.
  - `proofs.rs`: Kani proof for monotonic `seq` + replay/dedupe invariants.
- **`crates/app` ownership:**
  - SQLite store (agents, threads, turns/items, snapshots, batched event persistence — no per-token DB writes).
  - `SecretStore` (native OS keyring + Argon2id/AEAD encrypted fallback, last-4 masking, runtime-only injection, secret redactor).
  - OpenAI-compatible HTTPS/SSE `ChatModel` adapter (works with OpenAI, OpenRouter, Ollama, LM Studio).
  - `RuntimeHandle` with 16–50 ms delta coalescing.
- **`crates/ui` ownership:**
  - Thin `gpui-kit` workspace shell: provider/key setup modal, agent CRUD & thread sidebar, model picker, streaming virtualized transcript with batched updates, interrupt/resume controls.
- **Done criteria:**
  - User creates an agent, adds an API key (stored in keyring/encrypted vault, displayed as `••••1234`) or local Ollama endpoint, streams a multi-turn thread, restarts the app, and resumes the exact thread via `Snapshot + Cursor`.
  - `just check-fast` and `just check-verify` pass; golden SSE edge-case fixtures pass; zero secrets in SQLite or logs.

### Slice 3: Deterministic Approvals, Fail-Closed OS Sandbox & Built-In Tools
**Goal:** Turn `ChatModel` into a true supervised local agent with built-in `read`/`write`/`edit`/`exec` tools, Kani-verified policy/approvals/sandbox kernel, and append-only redacted audit log.

- **`crates/core` ownership:**
  - `policy.rs`: Deterministic `PolicyEngine` (`Allow` / `RequireApproval` / `Deny`), explicit `Deny` precedence, narrow workspace-scoped `AlwaysAllow` grants for `read`/`write`/`edit`, one-shot-only rule for `exec`, canonical args digesting (`SHA-256`).
  - `approval.rs`: Single-use `ApprovalRegistry` binding `(thread_id, turn_id, tool_call_id, args_digest, policy_epoch)`, unknown approval option kind rejection, invalidation on workspace/policy/turn context change.
  - `sandbox.rs`: OS-agnostic `SandboxPolicy` + fail-closed Linux `bwrap` argv renderer and macOS SBPL renderer (rejects `..`, relative/NUL paths, host credential paths, missing env scrub, unrequested network, empty argv).
  - `proofs.rs`: Kani proofs for all 4 core invariants (`deny` precedence, single-use approval binding, monotonic `seq`, fail-closed `bwrap` policy).
- **`crates/app` ownership:**
  - Single audited `process_runner` module (`#[expect(clippy::disallowed_methods, ...)]`).
  - Cross-platform `SandboxBackend` (Linux `bwrap` with process-group kill, macOS `sandbox-exec`, Windows restricted Job Object; fail closed if unavailable).
  - Built-in `read`, `write`, `edit`, and direct-argv `exec` tool executor + agentic tool-call loop for `ChatModel`.
  - Append-only redacted SQLite audit log + grant persistence.
- **`crates/ui` ownership:**
  - Tool call/result cards (collapsible output, `echobot-sandboxed` badge), interactive Approval Cards (exact tool + args + one-shot Approve / Deny / narrow Always-Allow for file tools), and policy grant management view.
- **Done criteria:**
  - Agent reads/edits workspace files and executes direct-argv commands only after approval; explicit `Deny` overrides `AlwaysAllow`; replaying/mutating an approved call is rejected; removing `bwrap` (or sandbox binary) fails closed with `SandboxUnavailable` and never runs on host.
  - All 4 Kani proof suites pass under `just check-verify`; `just check-fast` passes.

### Slice 4: `AgentRuntime` Harness — OpenAI Codex `app-server` Integration
**Goal:** First subscription-backed external harness running side-by-side with `ChatModel` in the same agent workspace, with honest capability gating and approval forwarding.

- **`crates/core` ownership:**
  - `reducers/codex_rpc.rs`: Pure Codex JSON-RPC 2.0 reducer mapping `thread/*`, `turn/*`, `item/*` (including best-effort `thread/resume` replay where `item/completed` can arrive without `item/started`), and `item/commandExecution/requestApproval` / file-change approval RPCs into canonical `Event`s.
  - Capability-gating helpers (mapping unknown harness approval kinds to unapprovable/deny, never emulating unsupported modes).
- **`crates/app` ownership:**
  - Official CLI profile status detector (reads auth status only from one isolated profile dir; never copies/refreshes/extracts tokens).
  - `codex app-server` stdio JSON-RPC adapter spawned via `process_runner` with scrubbed env (zero `echobot` vault credentials passed to harness), supporting `start`, `steer`, `interrupt`, `approve`/`decline`/`cancel`, and `resume`.
  - Optional MCP tool wiring per Spike 3 outcome, or Honest Split native approval forwarding.
- **`crates/ui` ownership:**
  - Codex provider status card (linked official CLI status, no token entry), `Harness-managed` vs `echobot-sandboxed` visual badges, steer/interrupt controls, and unified approval card flow.
- **Done criteria:**
  - User runs a Codex-backed thread alongside an OpenAI/Ollama thread, approves/declines a Codex command checkpoint, interrupts/steers a live turn, and reconnects/resumes an unfinished turn cleanly.
  - Golden Spike-1 JSON-RPC replay tests, `just check-fast`, and `just check-verify` pass.

### Slice 5: Extensibility & Workspace Hygiene — Stdio MCP Client, `SKILL.md` & Sanitized Export/Delete
**Goal:** Complete GrokBot-class local workspace extensibility and privacy controls without breaking the deterministic security boundary.

- **`crates/core` ownership:**
  - Pure MCP tool-descriptor normalization (namespacing external tools, marking all tool output as untrusted data).
  - Pure `SKILL.md` frontmatter/instruction parser and prompt-assembly validation.
  - Pure transcript/audit redaction & sanitized export formatter.
- **`crates/app` ownership:**
  - Stdio MCP client (spawned via `process_runner` with explicit minimal env — never inheriting vault secrets; every MCP tool invocation passes through `PolicyEngine` + `ApprovalRegistry` + audit log).
  - Per-agent workspace `SKILL.md` discovery & loading.
  - Sanitized thread JSON/Markdown export, hard thread/agent deletion (cascading SQLite rows + grants), and audit log query API.
- **`crates/ui` ownership:**
  - Per-agent MCP server config & skill list panel, MCP tool approval cards (clearly labeled with server name), audit log viewer, and sanitized export / permanent delete actions.
- **Done criteria:**
  - User attaches a local stdio MCP server and a workspace `SKILL.md`, invokes an MCP tool gated by Supervised approval, inspects the redacted audit trail, exports a sanitized transcript with zero leaked secrets, and deletes a thread with zero residual rows in SQLite.
  - `just check-fast` and `just check-verify` pass; `FEATURES.md` updated with all shipped v0.1 features.

---

## 8. Kani Formal Verification Invariants (`crates/core/src/proofs.rs`)

All four invariants live in `crates/core/src/proofs.rs` behind `#[cfg(kani)]` and run via `just check-verify` (`cargo kani -p core`). Each proof operates on bounded, deterministic canonical types so verification terminates quickly and exhaustively.

### Invariant 1: `Deny` Precedence (`policy.rs`)
- **Domain:** Bounded rule table (`N <= 8` rules of `Allow | RequireApproval | Deny`), bounded durable grants (`M <= 4` `AlwaysAllow` grants), arbitrary `ToolAction` + `WorkspacePath` + `Mode` (default `Supervised`).
- **Proof obligations:**
  1. If **any** matching rule has effect `Deny`, `evaluate(policy, grants, action) == PolicyDecision::Deny` — regardless of rule order, mode, or matching `AlwaysAllow` grants.
  2. With no matching rules and no matching grant, default `Supervised` mode **never** returns `Allow` (always `RequireApproval` or `Deny`).
  3. Any `exec` action **never** evaluates to `Allow` via a durable grant in v0.1 (always `RequireApproval` unless `Deny`).

### Invariant 2: Single-Use Approval Binding & Fail-Closed Option Kinds (`approval.rs`)
- **Domain:** `ApprovalRequest { thread_id, turn_id, tool_call_id, args_digest: [u8; 32], policy_epoch: u64 }`, `ApprovalOptionKind { AcceptOnce, AcceptAlwaysFileScope, Decline, Cancel, Unknown(u16) }`, bounded registry state.
- **Proof obligations:**
  1. **Single-use consumption:** Once an approval token is consumed (approved, declined, or cancelled), any second attempt to consume the same token fails (`AlreadyConsumed`).
  2. **Exact binding:** Consuming a token with any differing `thread_id`, `turn_id`, `tool_call_id`, or `args_digest` fails (`BindingMismatch`) and leaves execution unauthorized.
  3. **Context invalidation:** Incrementing `policy_epoch` (e.g., workspace change, policy edit, turn abort) invalidates all outstanding tokens from prior epochs (`ContextInvalidated`).
  4. **Unknown option fail-closed:** Any `ApprovalOptionKind::Unknown(_)` never transitions a request to `Authorized`.

### Invariant 3: Monotonic `Seq` & Snapshot/Cursor Replay (`seq.rs`)
- **Domain:** `SeqLog` with `next_seq: u64`, `snapshot_seq: u64`, bounded event sequence and arbitrary `client_cursor: u64`, arbitrary `EventId` dedupe keys.
- **Proof obligations:**
  1. **Strict monotonicity & overflow safety:** Every accepted new event receives `seq == prev_seq + 1` (checked arithmetic; saturating/failing closed before `u64::MAX` wraparound — never wraps to `0` or repeats a `seq`).
  2. **Idempotent deduplication:** Submitting a duplicate `EventId` returns the existing `Seq` (or no-op) without advancing `next_seq` or duplicating state.
  3. **Snapshot + cursor soundness:** Replaying after loading a `Snapshot` at `snapshot_seq` emits only events with `seq > max(snapshot_seq, client_cursor)` in strictly ascending order with zero gaps or duplicates.

### Invariant 4: Fail-Closed `bwrap` & `SandboxPolicy` Rendering (`sandbox.rs`)
- **Domain:** Bounded `SandboxPolicy` (`workspace_root`, `argv`, `network: Deny | Allow`, `env_allowlist`, `target_os: LinuxBwrap | MacosSeatbelt | WindowsRestricted | Unsupported`) plus caller-supplied `forbidden_prefixes: &[CanonicalPath]` (since `crates/core` has zero OS/I/O access and cannot expand `~`, `crates/app` resolves host `.ssh`, `.codex`, and vault paths into canonical strings and passes them into `crates/core`).
- **Proof obligations:**
  1. **Path & argv hygiene:** Any empty, relative, NUL-containing, or `..`-traversal `workspace_root`, or any empty `argv`, or any bind/workspace matching any entry in the passed `forbidden_prefixes` parameter **always** returns `Err(SandboxError::InvalidPolicy)` — never produces a runnable plan.
  2. **Linux `bwrap` invariants:** Every `Ok(BwrapPlan { args })` strictly contains:
     - `--clearenv` (never inherits arbitrary host env),
     - `--die-with-parent`,
     - `--bind <canonical_workspace_root> <canonical_workspace_root>` as the sole RW bind,
     - `--unshare-net` whenever `policy.network == NetworkPolicy::Deny` (and never `--share-net` under `Deny`),
     - `--` separator before the user command `argv` (preventing flag injection into `bwrap`).
  3. **Cross-platform fail-closed:** `TargetOs::Unsupported` or any unimplemented/disabled backend **always** returns `Err(SandboxError::Unavailable)` — never an unsandboxed command plan.
