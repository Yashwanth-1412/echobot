# Reference-Repo Architecture Lessons

Research date: 2026-12-26. Read-only study of three local reference checkouts. These are **lessons and boundaries**, not code imports; no source code, fixtures, or prose from these repositories is copied into echobot. See the license/attribution section at the end.

- `/tmp/opencode/t3code-research/` — **MIT**
- `/tmp/opencode/OpenMausBot/` — **Apache-2.0** (excluding `enterprise/`, which was not read or used)
- `/tmp/opencode/openbot/` — **PolyForm Noncommercial 1.0.0** (README, SECURITY, and `docs/` architecture notes only; inspiration reference only; zero code or text copied)

## 1. T3 Code (MIT)

### 1.1 Provider adapter seam

- T3 Code defines a narrow provider boundary (`packages/provider-core/src/server/ProviderAdapter.ts`, `LazyProviderAdapter`) with a typed `ProviderAdapter` service per provider instance: session open/resume, turn start/steer/interrupt, runtime policy (runtime mode, interaction mode, cwd/workspace, environment), approvals (`respond`), and a stream of typed provider events. Provider-specific adapters (e.g. `apps/server/src/orchestration-v2/Adapters/CodexAdapter.ts`) translate each native protocol into that event vocabulary; orchestration/projection code consumes normalized events and never speaks provider wire JSON directly.
- `provider-core/src/server/lazyAdapter.ts` defers heavy provider module construction until a session/capability needs it, while avoiding side effects on mere settings reads; failed loads retry instead of poisoning the instance. `CodexProvider.ts` probes provider identity/auth/models/skills with bounded deadlines and degrades optional discovery via `Capabilities`-like snapshot fields.
- `ProviderAdapter` schemas separate `RuntimeMode`/policy from provider-native mode mapping; adapters declare what they support instead of emulating unsupported modes.

**echobot mapping:** `crates/core` owns canonical `Capabilities`, `Command`/`Event`, `Item`/`Block`, `Usage`, `StopReason`; `crates/app` owns `AgentRuntime` (Codex app-server) and `ChatModel` (OpenAI-compatible) traits/adapters behind the same canonical events. `crates/ui` reads only snapshots/capabilities, never raw provider JSON. Slice 2 builds the seam with `ChatModel`; Slice 4 plugs in `AgentRuntime` without changing `core`.

### 1.2 Generated protocol schemas + replay fixtures

- `packages/effect-codex-app-server` generates `_generated/meta.gen.ts` (method names, params/responses/notifications maps) and `_generated/schema.gen.ts` (effect schemas) from an upstream protocol ref (`687a119...`). The typed client validates every outbound/inbound payload, handles unknown notifications/requests explicitly, bounds message sizes, and tolerates schema drift (e.g. unknown fields/notification methods logged once, not fatal).
- Replay is a first-class transport: `src/replay.ts` consumes an NDJSON transcript of `expect_outbound` / `emit_inbound` / `runtime_exit` (and optional `afterMs`), normalizes volatile fields (client version, cwd/model/config, MCP server env, legacy shapes), and fails with precise errors (exhausted cursor, unexpected outbound, frame mismatch, runtime exit). `apps/server/src/provider/codexLaunchArgs.test.ts` also shows launch-arg parsing preserving escaped quotes/spaces and overriding `thread_unload_delay_secs`.
- Recorded fixtures under `apps/server/testkit/fixtures/*/codex_transcript.ndjson` (recorded from real `codex-cli 0.156.1`) cover handshake, steer, interrupt, resume, approvals, user input, rollback, token usage, streaming output, etc. `Codex.replay.test.ts` exercises steering (missing `item/completed` reconciliation), interrupt/prompt-dropped cases, and verifies batched DB writes (`providerBatch` writes count bounded, 6 total for multi-turn) rather than per-delta writes.

**echobot mapping:** `crates/core/src/reducers/codex_rpc.rs` (and `openai_sse.rs`) should be pure functions tested against sanitized golden NDJSON fixtures with a replay transport in `crates/app` tests (mock child process / mock SSE). Keep a pinned protocol ref/version note in S1 and tolerate unknown fields/methods. Persist at turn/item boundaries or batched checkpoints, never per token (`SCOPE.md` §4). Slice 2 sets up fixture-replay test pattern for SSE; Slice 4 reuses it for Codex JSON-RPC.

### 1.3 Snapshot/cursor recovery, coalescing & streaming

- `ThreadStream.ts`: `decideThreadResume` chooses **replay** only when the client cursor is within bounds (`afterSequence <= highWater`, event count ≤ `THREAD_RESUME_MAX_REPLAY_EVENTS` = 128, encoded bytes ≤ 1 MiB); otherwise it falls back to a **snapshot**. Snapshots include `snapshotSequence`; replay emits sequence-ordered events after the cursor. Oversized payloads/pruned history are bounded/replaced rather than replayed unboundedly.
- `ProviderTextDeltaCoalescer.ts`: buffers per `(turnId, itemId)` text, flushes on a short interval (or explicit complete/turn flush), supports discard/interrupt actions, and reconciles final text on completion so streaming doesn’t drop/duplicate text.
- `ThreadLiveEventCoalescer.ts`: 50 ms coalescing window with bounded pending updates (512), coalesces only whole-entity live updates (streaming messages/turn items), keeps survivor sequence/position so a resume cursor cannot skip unrelated earlier updates.
- `assistantStreaming.ts` / client-runtime: streaming markdown boundary handling and structure-vs-streaming splits so quiet/structure readers don’t re-render on every token; `ThreadStream` keeps a bounded recent delta cache.
- `CodexAdapter.ts` handles out-of-order provider events (turn/started before turn/start response, item/completed missing item/started, late tool output after turn settlement) by keying native ids and settling against `turn/completed.turn.items`.

**echobot mapping:** `crates/core/src/seq.rs` implements monotonic `Seq`, snapshot+cursor replay, dedupe; `crates/app` `RuntimeHandle` coalesces deltas at 16–50 ms and persists at item/turn boundaries; `crates/ui` virtualizes transcript and batches updates. Adopt the bounded replay→snapshot fallback and “sequence positions never reordered by coalescing” rule. Slice 2 done criteria cover restart/resume; Slice 4 adds Codex resume best-effort replay. Slice 2–5.

### 1.4 Failure typology, auth flow & provider snapshots

- `provider-core/src/server/failure.ts` maps provider errors to curated user-facing categories/guidance and explicitly avoids echoing raw provider output/secrets in messages (bounded lengths, curated cause messages, no secret values).
- `providerAuthFlow.ts` is a state machine (`idle`/auth flow, owner binding, timeouts, interaction prompts) that separates provider auth interactions from raw token handling; `CodexCliAuth.ts` never implements getAuthStatus token extraction — it uses `account/read` / login flows that keep `auth.json` owned by Codex.
- `managedProvider.ts` publishes provider snapshots with equality dedupe, merges usage enrichment without reverting newer usage updates, and bounds refresh timeouts; `model-manifest.json` encodes version compatibility ranges (`supported` / `graceful` / `unsupported` / `broken`) and recommended ranges.

**echobot mapping:** `crates/core` `CoreError` + canonical `StopReason`/`Usage`; `crates/app` maps adapter failures into safe user-facing errors and logs redacted diagnostics only. Official Codex profile is status-only via `account/read` (`refreshToken:false`), never credential copying/refresh/import. Version compatibility advisory in provider status card (`crates/ui`). Slice 2 (ChatModel errors/redaction) and Slice 4 (Codex provider card/pin).

### 1.5 Model-selection / settings ergonomics

- `V2Model` → `ModelCapabilities` maps reasoning effort options, defaults, service tiers, modalities, hidden/default flags; `model/list` paginates with `nextCursor`; `codexDefaultReasoningEffortOverride` and labels are presentation-layer concerns.
- Client model picker (`packages/client-runtime/src/providerModels.ts`, `state/models.ts`) uses favorites, visible/hidden groups, saved ordering, search/filter thresholds (>8 models adds filter, >25 adds fold), custom model entries, and capability badges (“Fast mode”, “No reasoning” only when proven). `modelSwitch.ts` inserts timeline dividers when model/effort changes between runs.
- `codexLaunchArgs.ts`/tests normalize launch-arg parsing (escaped TOML quotes, trailing spaces, env override precedence), showing settings need real parsing tests rather than naive whitespace splitting.

**echobot mapping:** canonical `ModelRef`, `ModelCapabilities`/`Capabilities` in `crates/core`; model picker in `crates/ui` gates controls on declared capabilities (no emulated modes), shows auth/capability status and compatibility advisory. Slice 2 builds model picker for OpenAI-compatible endpoints; Slice 4 extends for Codex models/reasoning/capability-gated controls.

## 2. OpenMausBot (Apache-2.0, excluding `enterprise/`)

### 2.1 Engine adapter boundary

- `server/contracts.ts` defines a single `ProviderAdapter` boundary: `sendTurn`, `interruptTurn`, `respondToRequest` (`allowed-once | rejected | answered | unavailable`, with `unavailable` fail-closed), optional `steer`, `hasSession`, process tracking, event listener, plus explicit `capabilities` (queueing/steer, image input, effort levels, MCP flags, guest confinement, ask tool, hooks, etc.). `server/runtime/capabilities.ts` maps engine kinds to capabilities (`resume`, `nativeReviewer`, `full`, `edits`, `subagents`) and runtime rules read flags, never driver names.
- `server/drivers/codex.ts` implements Codex headless app-server JSON-RPC over stdio (NDJSON, completion via `turn/completed`, approvals as server→client requests, resumeCursor = Codex thread id), with explicit `ApprovalMode` handling and fail-closed unknown server requests (`-32601`).
- `server/auto-approve.ts` passes approval levels through to providers; `approvalModeForOrigin` prevents a peer/outside origin from inheriting Full access or Custom; `delegatedApprovalMode` caps inherited level at engine capabilities; `asksAPerson` guard prevents any mode from auto-answering `AskUserQuestion` / `ask_user`.

**echobot mapping:** `crates/core` `Capabilities` + `PolicyDecision`; `crates/app` `AgentRuntime`/`ChatModel`; capability-gated behavior in `crates/ui`; unknown approval option kinds map to unapprovable/deny (`ApprovalOptionKind::Unknown` proofs). Slice 3–4.

### 2.2 Auth delegation without credential relay

- `server/engine-homes/own-sign-ins.ts` and `sign-ins.ts` keep a personal subscription sign-in in each person’s own engine home; team/shared places never hold a copy, and personal sign-ins aren’t copied/pooled into shared contexts. It treats provider subscription auth as purchaser-owned.
- `server/account-signin.ts` is app-level email OTP sign-in with an allowlist and server-side code exchange — not a provider credential vault; it doesn’t extract provider tokens.
- `harness-mcp-proxy.ts` / `harness-mcp-token.ts`: engines receive only a turn-scoped capability token in one env var for one harness MCP family; the proxy forwards to the host over loopback, where real credentials stay. `mcp-bot-rules.ts` masks secrets in tool-visible addresses/headers/env, merges “keep secret” sentinel values, and rejects raw secret references in text.
- `anthropic-key-env.ts` injects a workspace API key only into intended Claude instances; `docs/custom-engines.md` notes foreign provider API keys are stripped from custom CLI env so one engine can’t bill another login.

**echobot mapping:** Codex auth stays in official profile dir, status-only via `account/read`; `SecretStore` injects API keys only at runtime into the intended `ChatModel` request and scrubbed tool/MCP env; no token copying/refreshing/pooling. If we later expose an MCP proxy to external harnesses, use a per-turn capability token, not provider credentials. Slice 2–5.

### 2.3 `always-allow.ts` / `agent-tool-policy.ts` / `turn-allow.ts` scoping

- `always-allow.ts`: bounded grant list (`MAX_ALWAYS_ALLOW = 200`); when full, refuse an addition rather than dropping an existing grant or allowing the action, so the approval card stays honestly pending. Grant edits rewrite bot + each thread copy atomically; removing a grant propagates to all copies and in-flight turns; a failed save rolls back additions but keeps removals in force (fail-safe).
- `agent-tool-policy.ts`: read-only classification is an explicit reviewed allowlist (`READ_ONLY_AGENT_TOOL_NAMES` + fixed annotations), never inferred from names/prefixes/third-party hints.
- `turn-allow.ts`: turn-scoped in-memory grants only, never persisted; cleared at turn end/interrupt/session exit; never cover outbound actions, ask-a-person tools, sandbox widenings, local-computer/guest/link-held turns; eligibility is narrow (file-read style tools or explicit tool keys).

**echobot mapping:** ADR-04’s deterministic `PolicyEngine` + `ApprovalRegistry`: narrow scoped AlwaysAllow only for `read`/`write`/`edit` under `(agent_id, workspace_root, tool_kind, normalized_relative_path_prefix)`, `Deny` always overrides, `exec` always one-shot exact `(tool_call_id, canonical_args_digest)`. Adopt bounded grant storage, visible/revocable grants, and fail-closed full-grant behavior. Slice 3 (`policy.rs`, `approval.rs`, SQLite grants, UI grant management).

### 2.4 Approval UX & policy operations

- `auto-approve.ts` returns `AutoVerdict {approve, source}` so any automatic approval shows a chip saying why; Full access still never answers questions, outbound sends, or sandbox widenings; `turn-allow` is one-shot; `mayAnswerAlone` gates limited automatic answers; `requiresExplicitApproval` forces a human card for sandbox/permission widening; approval cards have timeout → deny.
- `respondToRequest` treats expired/vanished requests as unavailable/deny (`RequestOutcome`), and `autoVerdict` has explicit sources/guards (`outbound-guard`, `explicit-approval-block`, `no-grant`); `harness-mcp-request.ts` bounds input/output sizes and tool-list sizes, returns MCP errors as tool results for `tools/call`, and validates loopback URL + token shape.
- `server/mcp-bot-rules.ts`, `mcp-bot-servers.ts`, `mcp-registry.ts`: MCP server configs are per-bot/person, secrets write-only/masked, remote OAuth tokens sealed or in keyring, stdio server files confined to bot folders, and the MCP server tool surface intentionally cannot approve requests or remember grants.

**echobot mapping:** `crates/core` approval state machine (single-use binding, context invalidation, unknown option fail-closed, Kani proof); `crates/ui` approval cards show exact tool/args digest, one-shot Approve/Deny, narrow Always-Allow only for file tools, source/ownership badge, timeout/expiry closed. `crates/app` audit log records redacted decisions; MCP control surface (if ever added) cannot approve its own calls. Slice 3–5.

### 2.5 MCP/skills patterns

- Skills are `SKILL.md` folders with frontmatter, per-bot/workspace scoping; imported/learned skills start disabled or reviewed; skill revisions/digests, symlink/containment checks (`skill-storage.ts`, `skill-folder.ts`), per-skill enable/disable and explicit model-invocation flags. MCP servers are mounted per turn with env/headers, tool allow/deny lists, and policy gates; tool output is bounded (result budgets/truncation).
- `docs/custom-mcp-servers.md` requires connection test before enabling, shows “Connected: N tools” or “Saved, but off: test failed”, keeps secret values write-only, and routes MCP tool approvals through normal approval cards.

**echobot mapping:** Slice 5 pure `SKILL.md` frontmatter/instruction parser + MCP tool descriptor normalization in `crates/core`; `crates/app` stdio MCP client (through `process_runner`, minimal env, `bwrap` per S3), every MCP call through `PolicyEngine` + `ApprovalRegistry` + audit; `crates/ui` per-agent MCP config/skill panel, MCP approval cards labeled with server name. Treat all MCP output as untrusted data.

## 3. OpenBot (PolyForm Noncommercial 1.0.0 — inspiration ONLY, zero code copied)

Only public README, SECURITY, and `docs/` architecture notes were read for high-level design lessons. No source code, text, assets, schemas, or fixtures were copied or adapted.

### 3.1 High-level agent service lifecycle

- Single local SQLite database is the source of truth for agents, conversations, queues, and provider-session bindings; provider code cannot write UI state — adapters emit events to `AgentService`, which persists projections before main sends changes to the renderer.
- Per-agent isolated workspaces, FIFO message queues with pause/resume/cancel and crash-safe persistence, idempotent message/run records, and attention tracking for pending questions/approvals (opaque handles; expired handle cannot answer later request). Provider-owned login/resume dirs are separate from app conversation storage.
- Safe migrations: one transaction per schema version, frozen released migrations, schema parity + upgrade fixtures for every released schema; direct SQLite with bounded busy retry and idempotent run/delivery records.
- Local automation is narrow and loopback-only with per-agent opt-in, bearer token in 0600 files, origin/host rejection, and rate limits; remote/team surfaces cannot answer owner-only approvals.

**echobot mapping:** `crates/app` SQLite store + `RuntimeHandle` command/event loop and snapshot+cursor; single-writer batched persistence; deterministic schema migrations; persisted pending approvals bound to turn context (invalidate on restart/change). Slice 2 (store/threads/snapshots) and Slice 3 (approvals/audit) / Slice 5 (export/delete cascades). Avoid OpenBot’s heavy multi-client/cloud surface.

### 3.2 Tool/approval UX lessons

- Distinguish **tool** approvals from **agent questions** and from human-only actions; provider permission prompts render as approval cards with exact details, while questions wait on a human answer; full-auto/automation must not answer questions, secret requests, or product-level confirmations.
- Tool discovery scales via direct tools vs deferred discovery (`tool_search` / `tool_describe` / `tool_call`) and keeps one catalog + stable guidance in one place; approvals remain separate per action even when grouped in a model response.
- MCP/external access is off by default, scoped per client/agent/resource, with keys that cannot approve pending requests and a clear “use only trusted clients” warning; MCP servers are integrated as tools subject to native provider approvals (and docs explain provider-specific limits like Codex `approvalPolicy: never` denying MCP calls).
- Provider terms are documented explicitly per provider (separating own-sign-in vs API key vs cloud provider) rather than silently assuming subscription compatibility — reinforces S2’s No-Go for subscription wrapping.

**echobot mapping:** `crates/ui` approval/question/tool cards in one unified timeline; `crates/core` pure policy decision + approval binding; capability/ownership badges (`Harness-managed` vs `echobot-sandboxed`); never auto-answer user-input questions via policy mode. Slice 3 & 5.

### 3.3 What echobot intentionally does NOT adopt from OpenBot

- **No code/prose/assets** from the PolyForm Noncommercial repository; conceptual inspiration only.
- **No Electron / Node.js / Bun / React-SolidJS / heavy desktop stack**, no multi-process Electron trust-boundary machinery, no embedded browser/computer-use stack; echobot stays a lean Rust single binary (`gpui-kit` UI) per SCOPE never-build list.
- **No cloud/account/multi-tenant/mobile/remote-desktop/messaging/channel/workflow/routine marketplace surface** (Cloudflare Workers/D1/R2, auth API, WebRTC/remote desktop, WhatsApp/Slack/Telegram/Discord/email connectors, plugin marketplace, Obsidian/mobile apps, telemetry/accounts).
- **No default Full access**, no silent auto-approval heuristics, no provider/plugin marketplace, no OpenBot/xAI/Grok branding, no copying of their UI copy or provider-plugin catalogs.
- **No broad always-allow or multi-engine adapter sprawl** in v0.1: echobot ships two proving-ground adapters (Codex `app-server`, OpenAI-compatible `ChatModel`) and adds ACP later per ADR-02.

## 4. Adopted lessons mapped to echobot boundaries & roadmap

| Adopted lesson | Reference | echobot ownership | Slice |
| --- | --- | --- | --- |
| Narrow typed adapter seam + explicit capabilities, no driver-name branching or mode emulation | T3 Code (MIT), OpenMausBot (Apache-2.0) | `crates/core`: `Capabilities`, canonical events; `crates/app`: `AgentRuntime`/`ChatModel` traits/adapters; `crates/ui`: capability gating | 2 (ChatModel), 4 (Codex), 5 (MCP) |
| Pinned protocol schema + golden fixture replay (NDJSON) with tolerant decoding of missing/unknown fields | T3 Code (MIT) | `crates/core` pure reducers/fixtures; `crates/app` mock child/SSE replay transport; S1/S2/S3 docs record pins | 2 (SSE), 4 (Codex) |
| Bounded replay→snapshot fallback, monotonic sequence, coalesced deltas, persist at item/turn boundaries | T3 Code (MIT) | `crates/core/src/seq.rs`; `crates/app` `RuntimeHandle` 16–50 ms coalescing + batched SQLite writes; `crates/ui` virtualized batched transcript | 2 |
| Fail-closed approval binding, unknown options deny, explicit deny precedence, narrow visible grants | OpenMausBot (Apache-2.0), T3 Code (MIT), OpenBot (inspiration) | `crates/core` `policy.rs`/`approval.rs` + Kani proofs; `crates/app` grants/audit; `crates/ui` approval cards and grant management | 3 (and 4 forwarding) |
| Honest sandbox ownership + fail-closed OS sandbox for echobot tools/MCP; cleared env; no vault secrets to harness/tools | S3 POC, ADR-03, OpenMausBot (credential/turn-capability hygiene) | `crates/core` `sandbox.rs` + Kani proof; `crates/app` `process_runner`/`SandboxBackend`/MCP client; `crates/ui` ownership badges | 3, 4, 5 |
| Model picker driven by declared capabilities + version compatibility advisory; provider snapshot equality/dedupe | T3 Code (MIT) | `crates/core` model/capabilities types; `crates/app` provider status probe/version pin; `crates/ui` model picker/compat card | 2, 4 |
| Scoped `SKILL.md` parsing, stdio MCP client with minimal env, MCP tools gated by same policy/approval + audit | OpenMausBot (Apache-2.0), OpenBot (inspiration) | `crates/core` skill parser/MCP descriptor normalization/redaction; `crates/app` stdio MCP client, discovery, audit; `crates/ui` MCP/skills panel, audit drawer | 5 |
| Single source of truth SQLite + projections before UI, safe migrations, sanitized export/hard delete | OpenBot (inspiration only), T3 Code (projections) | `crates/app` SQLite store + batched persistence + export/delete; `crates/ui` settings/audit controls | 2, 5 |

### Top 5 lessons applied immediately to Slice 2

1. **Adapter seam with typed capabilities:** define canonical `Command`/`Event`/`Snapshot`/`Cursor` and `ChatModel`/`AgentRuntime` traits in `crates/core`/`crates/app`; UI gates on `Capabilities` rather than provider names or emulation.
2. **Pure reducers + fixture replay:** `crates/core/src/reducers/openai_sse.rs` handles partial tool-arg JSON, missing/reused indices, interleaved blocks, trailing usage, cumulative vs delta usage, EOF without stop, HTTP 200 error events; test with golden NDJSON/SSE fixture replay through a mock adapter, same pattern S4 will use for Codex JSON-RPC.
3. **Bounded snapshot+cursor + coalescing:** `seq.rs` monotonic `Seq` with snapshot/cursor replay and idempotent dedupe (Kani-proven); `RuntimeHandle` coalesces deltas at 16–50 ms and batches SQLite persistence; UI virtualizes transcript and avoids per-token writes.
4. **Safe failure/auth handling:** curated `CoreError`/`StopReason`, redacted logs/transcripts, `SecretStore` runtime-only injection with last-4 masking; Codex status-only via `account/read` (`refreshToken:false`), never `getAuthStatus`.
5. **Model picker & provider status ergonomics:** paginate/discover models, expose capability descriptors (reasoning/modalities/defaults), keep settings parsing tested (escaped args), and surface version/health advisories in provider status without blocking core chat.

## 5. License & attribution hygiene

- **T3 Code (MIT):** architectural study and upstream protocol schema provenance (`687a119...`); if any future code is derived, preserve MIT copyright/permission notice. No T3 Code source or recorded fixtures copied into this repo.
- **OpenMausBot (Apache-2.0):** architecture/pattern study only; `enterprise/` was explicitly excluded and not read. If any future code is reused, preserve Apache-2.0 notices/NOTICE and mark changes; for now no code copied.
- **OpenBot (PolyForm Noncommercial 1.0.0):** inspiration only; no code, text, assets, or fixtures copied or adapted. Its license is noncommercial; echobot does not incorporate it.
- **Anthropic terms** referenced in S2 are public legal/docs pages; S2 records the ToS decision and no Anthropic code/assets are used.
