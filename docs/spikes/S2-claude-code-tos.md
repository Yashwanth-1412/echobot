# Spike S2 — Claude Code Official-CLI Contract & ToS Check

**Status: No-Go for consumer/Pro/Max OAuth subscription wrapping in echobot (v0.2 planning). API-key / official ACP path only if Anthropic publishes an explicit third-party desktop allowance or via `ANTHROPIC_API_KEY` / approved cloud providers.**

- Date: 2026-12-26
- Decision owner: echobot v0.2 planning
- Sources checked (public web fetch on 2026-12-26):
  - Anthropic, *Claude Code — Legal and compliance*: https://code.claude.com/docs/en/legal-and-compliance (sections “Can customers offer Claude Code in their products?” and “Authentication and credential use”)
  - Anthropic, *Consumer Terms of Service* (effective Oct 8, 2025): https://www.anthropic.com/legal/consumer-terms
  - Anthropic, *Commercial Terms of Service* (effective Jun 17, 2025): https://www.anthropic.com/legal/commercial-terms
  - Anthropic, *Claude Code CLI reference* and *Run Claude Code programmatically*: https://code.claude.com/docs/en/cli-reference and https://code.claude.com/docs/en/headless
  - Secondary corroboration: `/tmp/opencode/openbot/docs/provider-terms.md` (PolyForm Noncommercial 1.0.0, read for research only; no code or text copied)
- Local check: `which claude` → not found. No live `claude` CLI transcript or schema capture was produced in this spike.

## 1. Decision

| Option | Decision for v0.2 planning | Reason |
| --- | --- | --- |
| **Wrap consumer/Pro/Max/Ultra subscription OAuth login** (offer claude.ai sign-in, read/import/refresh/relay tokens, pool accounts, or run subscription-authenticated turns on users’ behalf) | **NO-GO** | Anthropic’s published policy reserves subscription OAuth for ordinary use of Claude Code and native Anthropic applications by the plan purchaser, forbids third-party developers from offering Claude.ai login in their own apps or routing Free/Pro/Max/Ultra plan credentials, and forbids collecting/storing/intermediating Claude.ai credentials or session tokens. |
| **Run unmodified official `claude` binary using each user’s own direct `ANTHROPIC_API_KEY`**, or approved cloud provider credentials (Amazon Bedrock, Google Cloud’s Agent Platform / Vertex, Microsoft Foundry) | **Conditional Go (v0.2+)** | Anthropic explicitly directs developers building products/services that interact with Claude (including Agent SDK products) to API key authentication via Claude Console or a supported cloud provider. Each user must authenticate with their own credentials, billed directly to them; echobot must not pay for, resell, pool, or intermediate usage. Requires unmodified binary, no disabled auth methods, and no Claude/Anthropic branding implying endorsement. |
| **Official ACP / generic Agent Client Protocol path** where the user’s own provider CLI owns login and echobot does not intermediate credentials | **Conditional Go (v0.2+)** | Fits ADR-02 (ACP as v0.2 primary multi-engine expansion) only if Anthropic publishes an explicit third-party desktop allowance or the implementation stays on API-key/cloud-provider auth without claude.ai login/token intermediation. Otherwise keep Claude Code out. |
| **Claude Code in v0.1** | **Out of scope** | Matches ADR-02: v0.1 ships Codex `app-server` + OpenAI-compatible `ChatModel` only. |

**Bottom line:** Do not build a Claude Code subscription adapter or “Connect Claude account” flow in echobot. If Claude support is pursued in v0.2, make it an **API-key / cloud-provider mode only** (and generic ACP separately), with an explicit gate: Anthropic publishes an allowance for third-party desktop clients, or the implementation strictly uses each user’s direct API key / cloud provider credentials / unmodified CLI behavior without echobot intermediating subscription auth. Keep a written legal check before shipping.

## 2. Published Anthropic boundaries (why No-Go)

Paraphrased from the pages above; quotes are short exact excerpts for grounding.

### 2.1 Subscription OAuth vs. API key / cloud providers

From Anthropic’s *Claude Code — Legal and compliance* → “Authentication and credential use”:

- **OAuth is for subscription purchasers’ ordinary use of native apps/CLI:** “OAuth authentication is intended exclusively for purchasers of Claude Free, Pro, Max, Ultra, Team, and Enterprise subscription plans and is designed to support ordinary use of Claude Code and other native Anthropic applications.”
- **Third-party products should use API keys or supported cloud providers:** “Developers building products or services that interact with Claude’s capabilities, including those using the Agent SDK, should use API key authentication through Claude Console or a supported cloud provider.”
- **No third-party claude.ai login or subscription credential routing:** “Anthropic does not permit third-party developers to offer Claude.ai login into their own applications, or to route requests through Free, Pro, Max, or Ultra plan credentials on behalf of their users.”
- **No credential/token collection, storage, or intermediation:** “developers may not collect, store, or intermediate Claude.ai credentials or session tokens — sign-in to a Claude account must complete through Anthropic’s own flow.”
- **Enforcement:** “Anthropic reserves the right to take measures to enforce these restrictions and may do so without prior notice.”

### 2.2 Offering Claude Code in products/services

From the same page → “Can customers offer Claude Code in their products?” (unless separately agreed otherwise):

- Preinstalling or running Claude Code in products/services requires agreeing to Anthropic’s Commercial Terms and meeting conditions, including:
  - **Binary must remain unmodified:** installed and run as published; customers may not remove, disable, or restrict any built-in authentication method (including Claude-account sign-in or the user’s API key).
  - **No paying for, reselling, or intermediating usage:** each end user must authenticate with their own Anthropic API key, Claude subscription plan credentials, or third-party inference provider credential (Amazon Bedrock, Google Cloud’s Agent Platform, Microsoft Foundry); usage is billed directly to that end user under their own agreement.
  - **Trademark limits:** descriptive plain-text references to Claude Code are allowed, but no Anthropic/Claude product or company naming, logos, or implied endorsement/partnership.
  - Claude Code remains governed by Anthropic’s standard terms regardless of access platform.

### 2.3 Consumer Terms and the narrow direct-use carve-out

- Anthropic’s *Consumer Terms* (effective Oct 8, 2025) prohibit sharing account login/credentials, accessing the services via automated/non-human means except via Anthropic API key or where explicitly permitted, and competing/reselling uses. Subscription OAuth belongs to an individual account, not a credential echobot may copy or pool.
- The Legal page does say the authentication rules do **not** “prevent an end user from signing in to the unmodified Claude Code binary with their own Claude subscription, including where a platform hosts Claude Code as described under *Can customers offer Claude Code in their products?* above.” That is a narrow statement about an end user’s direct sign-in to an unmodified binary; it is **not** a permission for echobot to offer claude.ai login inside its own UI, extract/store/refresh credentials, manage multi-account subscription switching, or use one plan on others’ behalf. Because echobot is a third-party desktop UI whose value proposition includes “BYO subscription” wrappers and multi-account switching, relying on this sentence would be too risky; treat it as **No-Go / Unclear** per S2 exit criteria.
- Anthropic’s official auth-status command (`claude auth status`, JSON `authMethod`: `none | claude.ai | oauth_token | api_key | api_key_helper | third_party`) exists, but status-only reads do not cure the restrictions on *wrapping* subscription OAuth. For a future API-key mode, status checks should rely on official CLI output only and must not read token files or credential stores.

## 3. What echobot will and will not do

### Will not (hard rules)

- No claude.ai / Claude Pro / Max / Ultra sign-in UI, OAuth callback relay, device-code display, or deep-link login for Claude accounts in echobot.
- No reading, copying, importing, exporting, storing, refreshing, or relaying Claude subscription OAuth credentials or session tokens (`~/.claude/.credentials.json`, OS keychain entries, `CLAUDE_CODE_OAUTH_TOKEN`, etc.).
- No disabling, bypassing, or restricting Claude Code’s built-in auth methods; no modifying or patching the Claude Code binary.
- No paying for, reselling, sharing, or pooling subscription usage across users; no “connect another user’s Claude” or team-shared subscription login.
- No implied Anthropic/Claude partnership/endorsement or use of Anthropic/Claude names/logos in echobot branding.

### May do only behind the gate (v0.2+)

- Spawn the unmodified official `claude` CLI (or official Agent SDK if the same boundaries hold) with the user’s own `ANTHROPIC_API_KEY` in the process environment only, or with the user’s own cloud provider credentials (Bedrock/Vertex/Foundry) using official provider env/settings; never log/display the key beyond last-4 masking, never persist in plaintext, never pass unrelated echobot secrets.
- Surface auth state as `api_key` / `third_party` (e.g. via official `claude auth status --json` or provider capability check); if an account is signed in only with a subscription OAuth method, do **not** offer subscription execution mode in echobot; require the user to configure an API key or cloud provider, or use the official Claude Code CLI directly outside echobot.
- Show clear capability gating: “Claude Code (API key / cloud provider)” only; no misleading “Use your Claude subscription” control.
- Generic ACP adapter is independent (ADR-02) and must be gated on the same terms review before enabling Claude/Gemini/etc. agents; provider-owned login via ACP must not involve echobot collecting or relaying provider subscription tokens.

## 4. Technical CLI contract (documentation-verified; binary absent locally)

This is recorded for v0.2 planning only; no live capture was possible (`claude` not installed on host). Schema/transcript capture is **deferred and not needed while the subscription-mode No-Go holds**; re-capture live only if the API-key / cloud-provider path is approved for v0.2.

- Headless invocation: `claude -p` (print / non-interactive mode).
- Streaming NDJSON output: `--output-format stream-json --verbose` (verbose is required for stream-json); `--include-partial-messages` adds partial token/stream events. Each stdout line is a JSON event (e.g. `system`/`init`, `assistant`, `user`, `stream_event`, `result`).
- Bidirectional streaming input: `--input-format stream-json` (requires `-p`; used with `--output-format stream-json`); `--replay-user-messages` re-emits user messages for acknowledgement.
- Permissions in print mode:
  - `--permission-prompt-tool mcp__<server>__<tool>` names an MCP tool that answers permission prompts in non-interactive mode; Claude Code waits for that MCP server to connect before the first turn (up to `MCP_TIMEOUT`, default 30s). The CLI passes prompt details to the tool and expects an allow/deny result; invalid tool results have their own error path. `--permission-prompts none` denies anything that would prompt (v2.1.259+); `--permission-mode` selects `default|acceptEdits|plan|auto|dontAsk|bypassPermissions`; `--allowedTools` / `--tools` / `--disallowedTools` restrict tools.
  - Permission-prompt tool cannot approve MCP tools marked `requiresUserInteraction` (Claude converts allow to deny, v2.1.199+).
- MCP configuration: `--mcp-config <file-or-json>` plus `--strict-mcp-config` to ignore project/user MCP files; `--bare` skips hooks/skills/MCP auto-discovery (and in `-p` does not use subscription login; needs API-key auth / `apiKeyHelper` or cloud-provider credentials).
- Session continuity: `--session-id <uuid>`, `--resume <session-id-or-path>`, `--continue`; `result` message carries `session_id`, `is_error`, `subtype`, cost/turn metadata; `system/init` carries model/tools/MCP server statuses and optional `capabilities` array (feature-detect protocol behaviors such as `interrupt_receipt_v1` rather than version strings).
- Environment markers: OpenBot sets `CLAUDE_CODE_ENTRYPOINT` to identify its integration; echobot should not spoof another product’s entrypoint or use undocumented internal hooks as a permission gate.
- Claude Code `--tools` / `--restricted` can limit native tools, but using them is separate from the ToS question; even a technically sandboxed API-key mode needs the legal gate above.

## 5. Re-evaluation triggers (for v0.2 planning)

Re-open the Claude Code decision only if one of these happens:

1. Anthropic publishes an explicit written allowance or official integration path for third-party desktop clients to drive the official Claude Code CLI with the user’s own subscription login (including exact conditions on login UI, token handling, multi-account, and hosted/team use).
2. Anthropic publishes official ACP support / official SDK auth guidance that permits a path beyond API keys and cloud providers.
3. echobot ships an **API-key-only / cloud-provider-only** Claude Code adapter with a reviewed terms note confirming compliance, unmodified binary, per-user billing, and no claude.ai login/token handling.

Until then S2 exit is **No-Go for subscription wrapping**; record the decision as a blocker note in v0.2 planning and do not build Claude subscription surfaces.
