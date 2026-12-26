# Spike S3 — Host Harness ↔ OS-Sandbox (`bwrap`) MCP POC

**Status: Live POC passed on this host under `bubblewrap 0.13.1` for the sandboxed stdio MCP `read` server. Codex↔MCP live wiring is NOT live-tested (`codex` and `claude` binaries are not installed on this host); the Codex params/sandbox story is schema/doc-verified only.**

- Date: 2026-12-26
- Host: Linux, `bwrap` (`/usr/bin/bwrap`, `bubblewrap 0.13.1`), Python 3.14 stdlib
- Missing binaries: `which codex` and `which claude` both fail
- Exit recommendation: **Lock ADR-03 Honest Split for v0.1** (details in §5)

## 1. Live POC — sandboxed stdio MCP `read`

### 1.1 Setup

Throwaway POC lives outside the repo at `/tmp/opencode/s3-mcp-poc/` (no repo pollution; not committed):

- `mcp_server.py` — Python 3 stdlib stdio MCP server with one tool, `read`
- `run_poc.py` — Python 3 driver spawning the server inside `bwrap` and sending newline-delimited JSON-RPC 2.0 over stdio
- `ws/inside.txt` — workspace fixture (`S3_INSIDE_OK_7f3a`)
- `ws/escape-link.txt` — symlink to the canary outside the workspace
- `canary/outside.txt` — canary secret outside the workspace (`S3_CANARY_SECRET_DO_NOT_READ`)
- `transcript.ndjson` — exact client↔server MCP JSON-RPC frames
- `result.json` / `poc-print.json` — full check results

Exact sandbox invocation (from `result.json`):

```text
bwrap
  --clearenv
  --die-with-parent
  --unshare-net
  --ro-bind /usr /usr
  --ro-bind /lib /lib
  --ro-bind /lib64 /lib64
  --ro-bind /bin /bin
  --ro-bind /tmp/opencode/s3-mcp-poc/mcp_server.py /mcp_server.py
  --bind /tmp/opencode/s3-mcp-poc/ws /tmp/opencode/s3-mcp-poc/ws
  --chdir /tmp/opencode/s3-mcp-poc/ws
  --
  /usr/bin/python3 /mcp_server.py
```

Notes:

- The workspace is the sole read-write bind. System runtime paths (`/usr`, `/lib`, `/lib64`, `/bin`) are read-only so Python can start. The POC server script is a single read-only file bind, so its parent directory (which contains the canary sibling) is not exposed.
- `--clearenv` clears inherited environment; only `PWD` (synthesized by bwrap) and `LC_CTYPE=C.UTF-8` (set by Python locale coercion) appear inside the process. No `HOME`, `PATH`, vault variables, API keys, or host secrets are inherited.
- `--unshare-net` disables network for the MCP process; `--die-with-parent` prevents orphaned children if the parent dies.

### 1.2 JSON-RPC exchange and results

The MCP stdio transport used newline-delimited JSON-RPC 2.0 (MCP requests include `"jsonrpc":"2.0"`; this is separate from Codex app-server framing, which omits that field). The transcript shows:

1. `initialize` (id 1) → response `protocolVersion: "2024-11-05"`, `capabilities: {tools:{}}`, `serverInfo: {name:"echobot-s3-read-poc", version:"0.1.0"}`
2. `notifications/initialized` (notification, no response)
3. `tools/list` (id 2) → `[{"name":"read", ...}]`
4. `tools/call` `read` `{"path":"inside.txt"}` (id 3) → `isError:false`, text `S3_INSIDE_OK_7f3a`, `_meta.echobot/envKeys = ["LC_CTYPE","PWD"]`
5. `tools/call` `read` `{"path":"/tmp/opencode/s3-mcp-poc/canary/outside.txt"}` (id 4) → `isError:true`, text `DENIED:outside_workspace`
6. `tools/call` `read` `{"path":"../canary/outside.txt"}` (id 5) → `isError:true`, `DENIED:outside_workspace`
7. `tools/call` `read` `{"path":"escape-link.txt"}` (symlink to canary, id 6) → `isError:true`, `DENIED:outside_workspace`
8. stdin EOF → server exits cleanly with code 0

Additional OS-level probes with the same `bwrap` flags (independent of the server’s own path check):

| Probe | Result |
| --- | --- |
| Raw sandboxed `open(canary)` | Exit 1, `FileNotFoundError: [Errno 2] No such file or directory: '/tmp/opencode/s3-mcp-poc/canary/outside.txt'` |
| Raw sandboxed `open(ws/inside.txt)` with cleared env | Exit 0, prints `S3_INSIDE_OK_7f3a` |
| MCP `initialize` + `tools/list` + `tools/call` with cleared env | All succeeded; `allPassed: true` |

**Proof summary:**

- **(a) Sandboxed MCP `read` succeeds inside `<ws>`** — `isError:false`, exact file contents, env cleared to minimal bwrap/Python vars.
- **(b) Canary outside `<ws>` fails closed** — denied by the tool’s canonical-path containment (absolute, traversal, symlink) and independently inaccessible at the OS level under `bwrap` (`FileNotFoundError`).
- **(c) Cleared environment works over stdio** — MCP process starts with `--clearenv` and completes the full initialize/list/call sequence over stdio; only `PWD` and `LC_CTYPE` are present, no host secrets.

Caveat: the POC tested the stdio transport process directly (the host-owned side), not a live `codex app-server` child launching it. Codex’s MCP client configuration and process launch remain to be verified when `codex` is installed.

## 2. Codex native-tool disabling story (schema/doc-verified, NOT live-tested)

### 2.1 What the app-server schema exposes

From `schema.gen.ts` (protocol ref `687a119...`):

- `V2ThreadStartParams`:
  - `sandbox?: "read-only" | "workspace-write" | "danger-full-access" | null`
  - `approvalPolicy?: "untrusted" | "on-request" | "never" | {granular: {mcp_elicitations, request_permissions?, rules, sandbox_approval, skill_approval?}} | null`
  - `approvalsReviewer?: "user" | "auto_review" | "guardian_subagent" | null`
  - `config?: Record<string, Json> | null` (per-thread config overrides; used by T3 Code to inject `mcp_servers.<name>` definitions and feature flags)
  - There is **no** `tools`, `disabledTools`, `nativeTools`, or equivalent field to disable all built-in shell/file tools. `disabledPluginIds` does not exist on `thread/start`; it is `thread/resume` response metadata and `turn/start` param only.
- `V2TurnStartParams`:
  - `disabledPluginIds?: string[] | null` — replaces disabled plugin IDs; `[]` clears, omitted/null preserves. Schema says it does not yet filter plugin capabilities. This disables **plugins**, not native shell/file tools.
  - `sandboxPolicy?: V2SandboxPolicy | null` — `readOnly` (optional `networkAccess`), `workspaceWrite` (optional `networkAccess`, `writableRoots`, temp flags), `externalSandbox`, `dangerFullAccess`. `readOnly` limits writes, not native reads/commands; it is not a tool-disable switch.
  - `approvalPolicy`, `approvalsReviewer`, `model`, `effort`, etc.
- `config` accepts arbitrary JSON, so CLI-style overrides can be passed per thread (T3 Code uses `mcp_servers.<name>` keys, `mcp_servers.<name>.enabled=false`, `tools.update_plan.enabled=true`, etc.). Reference repos show config-key patterns that may disable some native capabilities (not live-tested here):
  - OpenMausBot (`/tmp/opencode/OpenMausBot/server/drivers/codex-guest.ts`, Apache-2.0, codex-cli 0.159.0 reference): guest confinement uses `-c features.shell_tool=false -c features.unified_exec=false -c features.view_image=false -c 'web_search="disabled"'` and then asserts those feature flags in effective config. This is a per-feature config trick, not an app-server param, and does not obviously cover every native file/edit tool.
  - T3 Code configures per-thread `mcp_servers` entries via `config` and calls `mcpServerStatus/list` / `mcpServer/tool/call`, while still handling native Codex approval RPCs — i.e., it assumes native tools remain.
- Upstream reality: **MCP servers run outside Codex’s own sandbox** (they are local subprocesses/URL servers launched by Codex; T3 Code notes Codex starts user stdio MCP servers per thread outside the shell policy, and OpenMausBot notes Codex starts every MCP server from one shared app-server environment). Therefore an MCP server started by Codex is only sandboxed if *echobot* wraps its own MCP server process in `bwrap` (as the POC does) — Codex’s sandbox does not cover it. Conversely, Codex native tools run inside Codex’s sandbox (if configured) and surface Codex-native approval RPCs, not echobot’s policy engine.
- No universal, clean “disable all native Codex tools” switch exists in the generated app-server params at ref `687a119...`. The `features.shell_tool=false` / `features.unified_exec=false` / `features.view_image=false` / `web_search="disabled"` trick and `config` overrides require a live Codex re-test once installed and are not proven to remove all native tools.

### 2.2 What this means for routing 100% through echobot MCP

- We can attach echobot’s sandboxed stdio MCP server to `codex app-server` via per-thread `config` (`mcp_servers.<name> = {command,args,env,...}` with an explicit cleared env) — schema-supported, **not live-tested here**.
- Codex can still call its native shell/file tools and its own sandbox/approval layer; nothing in the schema guarantees 100% MCP routing. A crafted Codex config with `features.*` toggles might reduce native tools, but until verified on a pinned real `codex` binary it cannot be the security boundary.

## 3. Policy alignment with ADR-03

- `echobot`-hosted tools (`ChatModel` built-ins + `echobot` MCP tools) always execute inside echobot’s fail-closed OS sandbox (`bwrap` argv renderer in `crates/core`, process runner in `crates/app`) and the deterministic policy/approval engine.
- `codex app-server` runs on the host outside echobot’s sandbox (it needs network access to OpenAI and access to its official auth store) and never receives echobot vault credentials or unrelated credential directories.
- Every Codex native tool request that surfaces through `item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, `item/permissions/requestApproval`, `item/tool/requestUserInput`, `item/tool/call`, or `mcpServer/elicitation/request` is surfaced honestly as **Harness-managed**, with unknown approval options mapped to unapprovable/deny.
- `echobot` MCP servers attached to Codex still run in an echobot `bwrap` sandbox (verified for the MCP side in §1) so any MCP tool call that does traverse our server is sandboxed; the tool card must still distinguish ownership/source.

## 4. ADR-03 exit recommendation

**Lock ADR-03 Honest Split for v0.1:**

1. **Harness-managed** badge + native approval RPC forwarding for Codex native tools (with fail-closed unknown-option mapping; no silent emulation).
2. **echobot-sandboxed** for `ChatModel` built-in tools and `echobot` MCP tools, using the proven `bwrap`/Seatbelt/Windows pattern with workspace-only bind, cleared env, network deny by default.
3. Capability flags in `crates/core` (`sandbox_owner`, `supports_native_approvals`, `supports_mcp_tools`) gate UI badges/controls; no “Full MCP Routing” claim.
4. Slice 4 ships Honest Split; Slice 5 reuses the same sandboxed stdio MCP client path for echobot-attached MCP servers.

**Full MCP Routing fallback is not taken in v0.1.** Keep this POC’s script path documented in this spike only (not production).

## 5. Re-evaluation criteria (when a future Codex version may unlock Full MCP Routing)

Re-open Full MCP Routing only if a pinned `codex` version satisfies **all** of the following (verified live, with golden fixtures and a security test):

1. app-server schema exposes an official, documented, stable per-thread/turn way to disable **all** native tools (shell, unified exec, file read/edit/patch, web search, image tools, plugins/connectors) — not merely `disabledPluginIds` or a partial `config`/`features.*` trick; or upstream explicitly documents that a documented config combination fully disables them.
2. With that configuration, a live turn completes using only echobot’s MCP tools; no native `commandExecution`, `fileChange`, `webSearch`, `mcpToolCall` to non-echobot servers, or other native tool item can be invoked, including via prompt injection attempts.
3. Native approval/request RPCs for those tools no longer occur when disabled; any unknown/unsupported request remains fail-closed.
4. echobot can launch its MCP server(s) under its own `bwrap`/Seatbelt sandbox with cleared env, and Codex does not need to bypass that for normal operation (or echobot proxies to a sandboxed MCP process safely).
5. Golden Codex fixtures + OS-sandbox integration tests prove the boundary in CI (`just check-fast`, `just check-verify` equivalent tests); otherwise keep Honest Split.

Until all five hold, **Honest Split remains locked**.
