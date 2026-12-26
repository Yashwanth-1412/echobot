# Spike S4 — Cross-Platform Keyring & OS Sandbox Fallback

- **Date:** 2026-12-26
- **Worktree branch:** `t3/run-spike-s4-keyring-vault-bwrap-and`
- **Base revision:** `e2917d9` (`Merge pull request #2 from Yashwanth-1412/feat/core-protocol-seq`)
- **Scope:** `docs/SCOPE.md` §6 Spike S4 (ADR-05, ADR-06, §7 Slice 2/3, §8 Invariant 4)
- **Host tested:** Omarchy 4.6.2 (`ID_LIKE=arch`), kernel `7.3.10-6-omarchy` x86_64, `rustc`/`cargo` 1.100.1, `cargo-deny` 0.22.3
- **Rule followed:** Only synthetic dummy probe values were used. No existing user keyring items were read, listed, or printed. All temporary probe directories were removed after recording outputs.

---

## Executive Summary & Go/No-Go

| Area | Recommendation | Key evidence |
| --- | --- | --- |
| **Slice 2 — `SecretStore` (native keyring)** | **GO on desktop Linux**, with mandatory fail-closed timeout/fallback wrapper | `keyring 4.2.0` round-trips cleanly against live `gnome-keyring 51.1-1` over `$DBUS_SESSION_BUS_ADDRESS`; missing bus fails fast (~6 ms) with `PlatformFailure(Zbus(Connection(... NotFound ...)))`. **Critical:** a session bus with no Secret Service provider (`dbus-run-session` with no `org.freedesktop.secrets` owner) hangs indefinitely on D-Bus activation (`Entry::store_status()` did not return in 10 s). |
| **Slice 2 — encrypted local vault fallback** | **GO** | Live prototype verified `Argon2id` (0.6.0) + `XChaCha20Poly1305` (0.11.0) encrypt/decrypt, wrong-passphrase rejection, tamper rejection (tag/ciphertext/salt/magic), `0700` dir / `0600` file permissions, atomic temp→fsync→rename→fsync-dir, no plaintext in file, zeroize. |
| **Slice 2 — SQLite / HTTP / SSE / logging crate graph** | **GO** with recommended pinned set | Exact recommended crate set passes unmodified repo `deny.toml` with exit 0: `advisories ok, bans ok, licenses ok, sources ok`. Only warnings: 5 unused license allowances + 5 duplicate-version warnings already present in the workspace lock. |
| **Slice 2 — latest `reqwest 0.13.5`** | **NO-GO without a `deny.toml` change** (or use `0.12.28`) | `reqwest 0.13.5` pulls `webpki-root-certs 1.0.12` (wasm32 target of `rustls-platform-verifier 0.7.1`) with `CDLA-Permissive-2.0`, which is not in `deny.toml` `licenses.allow`. Verified fixes: add `"CDLA-Permissive-2.0"` to `licenses.allow` **or** restrict `[graph] targets` to desktop triples; also uses `aws-lc-sys 0.48.0` (C/CMake) and duplicates workspace's existing `reqwest 0.12.28`. |
| **Slice 3 — Linux `SandboxBackend` (`bwrap`)** | **GO — live-verified** | `bubblewrap 0.13.1` on Arch merged-usr works with `--unshare-all --unshare-net --die-with-parent --new-session --clearenv`, `--ro-bind /usr /usr` + `/bin`,`/lib`,`/lib64` symlinks, `--proc /proc`, `--dev /dev`, `--tmpfs /tmp`, `--bind <ws> <ws>`, `--chdir <ws>`, `--` separator (plus optional `--remount-ro /` hardening). All isolation/write-read/env/network/flag-injection/fail-closed tests passed. |
| **Slice 3 — macOS Seatbelt backend** | **Conditional GO — design/doc-verified only, not host-tested** | `/usr/bin/sandbox-exec` is explicitly marked **DEPRECATED** in its man page (March 9, 2017), still ships through macOS 15/26 per community reports, and has no public replacement for unprivileged process sandboxes. Use default-deny SBPL profile, workspace-only RW, no network rules unless allowed, cleared env, canonical absolute command path; fail closed if unavailable. Must be validated on real macOS before Slice 3 acceptance. |
| **Slice 3 — Windows restricted Job Object / AppContainer backend** | **Conditional GO — design/doc-verified only; blocked on `unsafe_code = "forbid"` decision** | Job Object (`KILL_ON_JOB_CLOSE`) + restricted token / AppContainer (`SECURITY_CAPABILITIES` via `UpdateProcThreadAttribute`) is API-feasible on Windows 10/11, but raw Win32 FFI requires `unsafe`, which is forbidden workspace-wide. Requires explicit approval for an isolated audited `unsafe` module/new crate or a vetted safe wrapper, plus Windows VM tests. Job Object alone does **not** provide filesystem/network isolation. |

**Bottom line:** Slice 2 is fully unblocked with no changes to repo `Cargo.toml`, `Cargo.lock`, or `deny.toml` using the recommended dependency table below. Slice 3's Linux backend is proven live; macOS and Windows remain design-verified and must be exercised on their target OSes, and Windows requires an explicit lint-policy decision on `unsafe`.

---

## 1. Live Environment Snapshot

```
$ cat /etc/os-release
NAME="Omarchy"
PRETTY_NAME="Omarchy"
ID=omarchy
ID_LIKE=arch
BUILD_ID="4.6.2"
VERSION_ID="4.6.2"

$ uname -a
Linux DadYami 7.3.10-6-omarchy #1 SMP PREEMPT_DYNAMIC Wed, 23 Dec 2026 09:56:18 +0000 x86_64 GNU/Linux

$ bwrap --version
bubblewrap 0.13.1
$ ls -l /usr/bin/bwrap
-rwxr-xr-x 1 root root 84464 Oct 15 03:36 /usr/bin/bwrap
$ getcap /usr/bin/bwrap
(no output; not setuid, no file capabilities)

$ cargo --version && rustc --version && cargo deny --version
cargo 1.100.1 (3acc79c0c 2026-11-05)
rustc 1.100.1 (20ddd0173 2026-11-25)
cargo-deny 0.22.3

$ pacman -Q gnome-keyring libsecret bubblewrap dbus-broker
gnome-keyring 1:51.1-1
libsecret 0.21.8.2-1
bubblewrap 0.13.1-1
dbus-broker 37-3

$ cat /proc/sys/kernel/unprivileged_userns_clone
1
$ sysctl kernel.unprivileged_userns_clone
kernel.unprivileged_userns_clone = 1
$ cat /proc/sys/user/max_user_namespaces
59902
$ cat /proc/sys/kernel/apparmor_restrict_unprivileged_userns
cat: /proc/sys/kernel/apparmor_restrict_unprivileged_userns: No such file or directory
$ cat /sys/kernel/security/lsm
lockdown,capability,landlock,yama,bpf,ima,evm
```

Arch/Omarchy merged-`/usr` layout:

```
$ ls -ld /bin /lib /lib64 /sbin /usr/bin /usr/lib
lrwxrwxrwx 1 root root    7 Oct 12  2025 /bin -> usr/bin
lrwxrwxrwx 1 root root    7 Oct 12  2025 /lib -> usr/lib
lrwxrwxrwx 1 root root    7 Oct 12  2025 /lib64 -> usr/lib
lrwxrwxrwx 1 root root    7 Oct 12  2025 /sbin -> usr/bin
drwxr-xr-x 1 root root 89258 Dec 26 15:03 /usr/bin
drwxr-xr-x 1 root root 153624 Dec 26 15:03 /usr/lib
```

`/tmp/opencode` existed and was used for all throwaway probes; all probe directories were deleted afterwards.

---

## 2. D-Bus Secret Service on Omarchy / Linux — Live-Verified

### 2.1 Provider detection (names/units only, no keyring item access)

```
$ echo "DBUS_SESSION_BUS_ADDRESS=${DBUS_SESSION_BUS_ADDRESS:-<unset>}"
DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/1000/bus
$ echo "XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-<unset>}"
XDG_RUNTIME_DIR=/run/user/1000
$ echo "DISPLAY=${DISPLAY:-<unset>}"
DISPLAY=:0

$ systemctl --user status gnome-keyring-daemon --no-pager
● gnome-keyring-daemon.service - GNOME Keyring daemon
     Loaded: loaded (/usr/lib/systemd/user/gnome-keyring-daemon.service; disabled; preset: enabled)
     Active: active (running) since Thu 2026-12-24 15:46:02 IST; 2 days ago
   Main PID: 1449 (gnome-keyring-d)
      Tasks: 5 (limit: 17970)
     Memory: 2.8M (peak: 5.6M, swap: 516K, swap peak: 1.2M)

$ ps -ef | grep gnome-keyring-daemon
yami 1449 1349 ... /usr/bin/gnome-keyring-daemon --foreground --components=pkcs11,secrets --control-directory=/run/user/1000/keyring

$ busctl --user list --no-pager | grep -Ei 'secrets|keyring|kwallet|oo7'
:1.2                   1449 gnome-keyring-d yami :1.2 user@1000.service -
org.freedesktop.secrets 1449 gnome-keyring-d yami :1.2 user@1000.service -
org.gnome.keyring       1449 gnome-keyring-d yami :1.2 user@1000.service -
org.gnome.keyring.PrivatePrompter - - - (activatable) - -
org.gnome.keyring.SystemPrompter  - - - (activatable) - -

$ ls -la ~/.local/share/keyrings/
drwx------ 1 yami yami   60 Dec 26 21:21 .
-rw-r--r-- 1 yami yami   16 Dec 21 11:09 default
-rw------- 1 yami yami 8030 Dec 26 21:21 Default_keyring.keyring
```

D-Bus activation metadata on Arch:

```
$ ls /usr/share/dbus-1/services/ | grep -Ei 'secret|keyring|kwallet|oo7'
org.freedesktop.impl.portal.Secret.service
org.freedesktop.secrets.service
org.gnome.keyring.PrivatePrompter.service
org.gnome.keyring.service
org.gnome.keyring.SystemPrompter.service

$ cat /usr/share/dbus-1/services/org.freedesktop.secrets.service
[D-BUS Service]
Name=org.freedesktop.secrets
Exec=/usr/bin/gnome-keyring-daemon --start --foreground --components=secrets
```

Provider: **`gnome-keyring 51.1-1`** owns `org.freedesktop.secrets` on `$DBUS_SESSION_BUS_ADDRESS`; `oo7`/KWallet/KeepassXC are not installed/running.

### 2.2 Clean `secret-tool` round-trip and cleanup

Only unique temporary attributes (`service echobot-spike-s4-test account probe`) and synthetic value `dummy-s4-probe-value` were used:

```
$ printf 'dummy-s4-probe-value' | secret-tool store --label='echobot-spike-s4-test dummy probe' service echobot-spike-s4-test account probe
store_exit=0

$ secret-tool lookup service echobot-spike-s4-test account probe
lookup_exit=0
lookup_match=yes (value redacted dummy)

$ secret-tool clear service echobot-spike-s4-test account probe
clear_exit=0

$ secret-tool lookup service echobot-spike-s4-test account probe
post_clear_lookup_exit=1
post_clear_stdout_bytes=0
post_clear_stderr=(empty)

$ secret-tool search --all service echobot-spike-s4-test
(search output empty: search_output_bytes=0; exit code is 0 even when nothing matches)
```

Notes:
- `secret-tool search --all` exits `0` with empty output when no item matches; do **not** use its exit code to test existence.
- `secret-tool lookup` on a missing item exits `1` with empty stdout/stderr.
- **Cleanup confirmed:** `search --all service echobot-spike-s4-test` returns 0 bytes; all probe items removed.

### 2.3 Headless / missing-provider behavior

**Important GDBus fallback gotcha:** unsetting only `DBUS_SESSION_BUS_ADDRESS` did **not** make libsecret/GLib fail while `XDG_RUNTIME_DIR=/run/user/1000` existed; GDBus still connected via `/run/user/1000/bus`. During probing this accidentally stored one probe item (`account probe2`), which was immediately deleted and verified absent (`secret-tool clear ... probe2` exit 0; post-clear lookup exit 1; search bytes 0). Any headless test/simulation must isolate `XDG_RUNTIME_DIR` too.

True headless (`DBUS_SESSION_BUS_ADDRESS` unset, `DISPLAY` unset, empty isolated `XDG_RUNTIME_DIR=/tmp/opencode/s4-empty-runtime`):

```
$ env -u DBUS_SESSION_BUS_ADDRESS -u DISPLAY XDG_RUNTIME_DIR=/tmp/opencode/s4-empty-runtime \
    secret-tool lookup service echobot-spike-s4-test account probe
exit=1, stdout_bytes=0
stderr=secret-tool: Cannot autolaunch D-Bus without X11 $DISPLAY

$ printf 'dummy' | env -u DBUS_SESSION_BUS_ADDRESS -u DISPLAY XDG_RUNTIME_DIR=/tmp/opencode/s4-empty-runtime \
    secret-tool store --label='s4-headless' service echobot-spike-s4-test account probe3
exit=1, stdout_bytes=0
stderr=secret-tool: Cannot autolaunch D-Bus without X11 $DISPLAY
```

Explicit bogus bus address:

```
$ DBUS_SESSION_BUS_ADDRESS=unix:path=/tmp/opencode/does-not-exist-bus \
    secret-tool lookup service echobot-spike-s4-test account probe
exit=1, stdout=(empty)
stderr=secret-tool: Could not connect: No such file or directory
```

Session bus with **no Secret Service provider** (`dbus-run-session` creates a private session bus; `org.freedesktop.secrets` has only the `/usr/share/dbus-1/services/org.freedesktop.secrets.service` activation entry and no running daemon on that bus):

```
$ timeout 15 dbus-run-session -- secret-tool lookup service echobot-spike-s4-test account probe
exit=124 (timed out)
stdout_bytes=45  (GNOME_KEYRING_CONTROL=/run/user/1000/keyring from activation attempt)
stderr:
dbus-daemon[...]: Activating service name='org.freedesktop.secrets' requested by ':1.0' ...
discover_other_daemon: 1
```

**Result: `secret-tool` hung waiting for Secret Service activation instead of failing fast.**

### 2.4 `keyring 4.2.0` live probe

The throwaway probe used `keyring = "4.2.0"` (default features `v1`: `apple-native-keyring-store/keychain`, `windows-native-keyring-store`, `zbus-secret-service-keyring-store`). On Linux, `keyring 4.2.0` depends on `zbus-secret-service-keyring-store 1.x` with `features = ["crypto-rust"]` (resolved `1.0.1`), which depends on `secret-service 5.2.0` + `zbus 5.19.0`; no OpenSSL/libdbus C dependency.

Normal desktop round-trip (synthetic service `echobot-spike-s4-keyring-probe`, user `probe`, value `dummy-s4-keyring-value`, cleaned up):

```
$ ./target/debug/echobot-s4-probe keyring-roundtrip
store_status=Ok(())
entry_new=ok
set_password=Ok(())
get_password_ok=true match=Ok(true)
delete_credential=Ok(())
get_after_delete_is_err=true err=Some(NoEntry)
rc=0

$ secret-tool search --all service echobot-spike-s4-keyring-probe
remaining_search_bytes=0
```

True headless (DBUS + DISPLAY unset, empty isolated `XDG_RUNTIME_DIR`):

```
$ env -u DBUS_SESSION_BUS_ADDRESS -u DISPLAY XDG_RUNTIME_DIR=/tmp/opencode/s4-empty-runtime \
    timeout 10 ./target/debug/echobot-s4-probe keyring-op
rc=0 elapsed_ms=6
stdout: store_unavailable
stderr:
step=1 store_status
step=2 store_status_done ok=false err=Some(PlatformFailure(Zbus(Connection(Os { code: 2, kind: NotFound, message: "No such file or directory" }, Address { guid: None, transport: Unix(Unix { path: File("/tmp/opencode/s4-empty-runtime/bus") }) }))))
```

Explicit bogus bus address:

```
$ DBUS_SESSION_BUS_ADDRESS=unix:path=/tmp/opencode/does-not-exist-bus \
    timeout 10 ./target/debug/echobot-s4-probe keyring-op
rc=0 elapsed_ms=6
stdout: store_unavailable
stderr:
step=1 store_status
step=2 store_status_done ok=false err=Some(PlatformFailure(Zbus(Connection(Os { code: 2, kind: NotFound, message: "No such file or directory" }, Address { guid: None, transport: Unix(Unix { path: File("/tmp/opencode/does-not-exist-bus") }) }))))
```

Session bus with no Secret Service provider:

```
$ timeout 10 dbus-run-session -- ./target/debug/echobot-s4-probe keyring-op
rc=124 elapsed_ms=10003
stdout: GNOME_KEYRING_CONTROL=/run/user/1000/keyring
stderr:
step=1 store_status
dbus-daemon[...]: [session uid=1000 ...] Activating service name='org.freedesktop.secrets' requested by ':1.0' (uid=1000 pid=... comm="./target/debug/echobot-s4-probe keyring-op")
discover_other_daemon: 1
```

`step=2 store_status_done` never printed: **`keyring::Entry::store_status()` blocked inside zbus/D-Bus activation for the full 10 s timeout.**

### 2.5 Secret Service findings & fail-closed requirements for Slice 2

1. **Provider detection:** On this host, `gnome-keyring-daemon 51.1-1` runs as a systemd user service, exposes `org.freedesktop.secrets`, and `keyring 4.2.0` round-trips successfully (including delete and `NoEntry` afterwards).
2. **Fast failure when no bus exists:** Missing `$XDG_RUNTIME_DIR/bus` or an unreachable `DBUS_SESSION_BUS_ADDRESS` returns a `PlatformFailure(Zbus(...))` in ~6 ms with no secret access. That is clean fail-closed behavior and should select the encrypted vault fallback.
3. **Hang hazard when a session bus exists without a live provider:** Both `secret-tool` and `keyring 4.2.0` (`Entry::store_status()`) blocked indefinitely waiting for D-Bus activation of `org.freedesktop.secrets` under `dbus-run-session`. This is exactly the headless/minimal-Linux fallback scenario from ADR-06. **Never call keyring operations synchronously on the UI/main thread or without a timeout.**
4. **Recommended fail-closed design (`crates/app`):**
   - Treat keyring as an optional, bounded-time capability: probe availability before use and cache the result for the process/session.
   - Preferred preflight: check whether `org.freedesktop.secrets` has an owner on the user bus (e.g., bounded-time `GetNameOwner`/`NameHasOwner` on `org.freedesktop.DBus`) or run the keyring probe in a worker with a short timeout (e.g., 500 ms–2 s) and fall back to the encrypted vault on `Err`/timeout. Avoid methods that trigger D-Bus activation of a broken/unconfigured provider; if activation is desired, call `StartServiceByName` with an explicit short timeout.
   - **Blocking-thread caveat:** A timed-out synchronous zbus call cannot be cancelled; wrapping `keyring::Entry::store_status()` in `tokio::spawn_blocking` + `tokio::time::timeout` would leak a blocked worker thread if activation hangs. Prefer a bounded preflight that avoids calling the hanging Secret Service method, and/or perform the probe in a child helper process if strict cleanup is required.
   - If keyring is unavailable (headless/bus absent/timeout/provider missing/locked/denied), return a typed unavailable outcome and route `SecretStore` to the passphrase-derived local vault. Never retry unsandboxed/plaintext fallback.
   - Never log keyring errors containing secret material; log only error class (`NoBus`, `Timeout`, `NoEntry`, `PlatformFailure`), service/account identifiers already deemed non-secret, and never item values.
5. **GDBus fallback caveat:** A test that only unsets `DBUS_SESSION_BUS_ADDRESS` while leaving `XDG_RUNTIME_DIR` pointing at a live user bus still reaches Secret Service. Integration tests must clear/isolate both `DBUS_SESSION_BUS_ADDRESS` and `XDG_RUNTIME_DIR` (or use a fresh `dbus-run-session` with a deliberately absent provider + timeout assertion).

---

## 3. Encrypted Local Vault Fallback & Slice 2 Crate Graph

### 3.1 Candidate crates — versions, licenses, maintenance, advisory status

All metadata fetched live from crates.io on 2026-12-26; advisories checked by `cargo deny check` against the repo's exact `deny.toml` in `/tmp/opencode/echobot-s4-probe*` (throwaway, not the echobot workspace). "Created" is the crates.io release date; all resolved crates had no RustSec advisory hits (`advisories ok`).

| Crate | Latest stable (release date) | License (SPDX) | rust-version | Role / decision |
| --- | --- | --- | --- | --- |
| `keyring` | `4.2.0` (2026-08-29) | MIT OR Apache-2.0 | 1.88.0 | **Recommended** default `v1` cross-platform store layer. (`5.0.0-alpha.1` released 2026-12-24; prerelease — do not adopt for v0.1.) |
| `keyring-core` | `1.1.1` | MIT OR Apache-2.0 | 1.85 | Transitive via `keyring`. Direct use only if opting into per-store wiring (README recommends `keyring-core` + explicit store crates for fine control; not needed for v0.1 cross-platform defaults). |
| `zbus-secret-service-keyring-store` | `1.0.1` resolved (`2.0.0` exists, incompatible with keyring 4.2's `^1`) | MIT OR Apache-2.0 | 1.89 | Transitive Linux store; `crypto-rust` feature enabled by `keyring`; no OpenSSL. |
| `secret-service` | `5.2.0` | MIT OR Apache-2.0 | — | Transitive via zbus store; `crypto-rust` (pure Rust aes/cbc/sha2/hkdf). |
| `zbus` | `5.19.0` resolved (`6.9.0` also in workspace lock via gpui-kit) | MIT | — | Transitive; no new zbus version added by `keyring 4.2`. |
| `argon2` | `0.6.0` (2026-08-27) | MIT OR Apache-2.0 | 1.85 | **Recommended** with `features = ["zeroize"]`; uses default `alloc`, `getrandom`, `password-hash`. |
| `chacha20poly1305` | `0.11.0` (2026-06-28) | Apache-2.0 OR MIT | 1.85 | **Recommended** with `features = ["zeroize"]`; `XChaCha20Poly1305` (24-byte nonce). |
| `getrandom` | `0.4.4` (2026-12-07) | MIT OR Apache-2.0 | 1.85 | **Recommended** direct CSPRNG for salt/nonce (`getrandom::fill`). Note `ring` transitively still uses `getrandom 0.2.17`. |
| `rand_core` | `0.10.1` (2026-04-13) | MIT OR Apache-2.0 | 1.85 | Not needed as a direct dep; resolved transitively (`getrandom`, `uuid`, `crypto-common`). |
| `rand` | `0.10.5` (2026-12-09) | MIT OR Apache-2.0 | 1.85 | Not needed as a direct dep; `getrandom::fill` + `chacha20poly1305` suffice; resolved `rand 0.10.5` transitively (via `uuid`/rng stack). |
| `zeroize` | `1.9.2` (2026-11-17) | Apache-2.0 OR MIT | 1.85 | **Recommended** with `features = ["derive"]`; `Zeroizing<T>` + zeroize secrets. |
| `directories` | `6.0.0` (2025-01-12) | MIT OR Apache-2.0 | — | **Recommended** (`ProjectDirs::from("dev", "echobot", "echobot")`; on this host data dir = `/home/yami/.local/share/echobot`). Depends on `dirs-sys 0.5.0`, already in workspace lock. Last release is older (Jan 2025) but crate is a thin stable wrapper; passes deny. |
| `dirs` | `7.0.0` (2026-09-05) | MIT OR Apache-2.0 | — | Verified equivalent alternative (also depends `dirs-sys 0.5.0`). Adds a third `dirs` version to the existing workspace lock (`5.0.1`, `6.0.0`), so slightly more lock churn/duplicate warning noise. |
| `rusqlite` | `0.44.0` (2026-12-10) | MIT | 1.89.0 | **Recommended** `default-features = false, features = ["bundled"]`. **Important:** 0.44 default features are `cache` + `ffi-sqlite-wasm-rs`; disable defaults. Bundled `libsqlite3-sys 0.41.0` reports SQLite **3.55.0** live. |
| `libsqlite3-sys` | `0.41.0` | MIT | — | Transitive bundled SQLite 3.55.0 (compiled via C compiler; gcc/clang present here). |
| `tokio` | `1.55.0` (2026-12-20) | MIT | 1.85 | **Recommended** features `["rt-multi-thread", "macros", "sync", "time"]` (tested). |
| `reqwest` | `0.13.5` (2026-09-08) vs `0.12.28` (2025-12-22) | MIT OR Apache-2.0 | 1.85 / 1.64 | **Recommended `0.12.28`** with `default-features = false, features = ["json", "stream", "http2", "rustls-tls-native-roots"]`; passes unmodified `deny.toml`. `0.13.5` requires license exception/target filter (see 3.4). Workspace lock already contains `reqwest 0.12.28` via `gpui-kit-assets`. |
| `hyper` | `1.13.1` | MIT | — | Transitive; already in workspace lock. |
| `hyper-rustls` | `0.27.11` | MIT OR Apache-2.0 | — | Transitive via reqwest. |
| `rustls` | `0.23.49` | Apache-2.0 OR ISC OR MIT | — | Transitive; already in workspace lock; uses `ring 0.17.14` (license `Apache-2.0 AND ISC`, already in workspace lock). |
| `rustls-native-certs` | `0.8.5` | Apache-2.0 OR ISC OR MIT | — | Transitive with `rustls-tls-native-roots`; already in workspace lock. Uses OS trust store (no bundled root list / no CDLA crate). |
| `futures-util` | `0.3.34` (2026-08-11) | MIT OR Apache-2.0 | 1.71 | **Recommended** for `StreamExt` over `reqwest::Response::bytes_stream()`. |
| `bytes` | `1.12.2` (2026-11-17) | MIT | 1.57 | **Recommended** for SSE chunk buffering (`Bytes`/`BytesMut`); already in workspace lock. |
| `tokio-stream` | `0.1.19` (2026-07-22) | MIT | 1.71 | Tested and passes; optional depending on whether `ReceiverStream` is used. |
| `serde` | `1.0.230` | MIT OR Apache-2.0 | 1.85 | Already in workspace lock via `core`; add same version if `app` needs derives. |
| `serde_json` | `1.0.157` | MIT OR Apache-2.0 | — | Already in workspace lock via `core`; same version. |
| `sha2` | `0.11.3` | MIT OR Apache-2.0 | 1.85 | Already in workspace lock via `core`; same version. |
| `thiserror` | `2.0.24` (2026-12-23) | MIT OR Apache-2.0 | 1.77 | **Recommended** typed `app` error enums. |
| `tracing` | `0.1.45` (2026-12-14) | MIT | 1.71 | **Recommended** for structured/redacted logs. |
| `tracing-subscriber` | `0.3.24` (2026-12-14) | MIT | 1.71 | **Recommended** with `features = ["env-filter"]` (tested); all transitive licenses pass. |
| `uuid` | `1.30.0` (2026-12-22) | Apache-2.0 OR MIT | 1.89.0 | **Recommended** with `features = ["v4", "serde"]`; passes deny. (`getrandom`/`rand 0.10.5`/`rand_core 0.10.1` transitive.) |

`deny.toml` license allowlist: `0BSD`, `Apache-2.0`, `BSD-2-Clause`, `BSD-3-Clause`, `BSL-1.0`, `CC0-1.0`, `ISC`, `MIT`, `MIT-0`, `MPL-2.0`, `Unicode-3.0`, `Unlicense`, `Zlib`.

Notes on `keyring` alternatives:
- `keyring 4.2.0`'s `v1` default features include target-specific `apple-native-keyring-store 1.0.3` (macOS) and `windows-native-keyring-store 1.1.0` (Windows), plus Linux `zbus-secret-service-keyring-store 1.0.1`. All pass license/advisory checks in the probe lock (cargo-deny examines all targets because `[graph] targets` is unset).
- Alternative Linux store `dbus-secret-service-keyring-store 1.1.0` (MIT OR Apache-2.0, features `crypto-rust`/`crypto-openssl`/`vendored`) exists but uses libdbus C (possibly vendored) and was not selected; `zbus` pure-Rust store is cleaner and avoids OpenSSL.
- `keyring` 4.1.3 was yanked per crates.io version list; `4.2.0` is not yanked.

### 3.2 Exact recommended `crates/app` Slice 2 `Cargo.toml` dependencies

This is the exact dependency set used in the final throwaway probe (`/tmp/opencode/echobot-s4-probe-12/Cargo.toml`), resolved and tested against the repo's unmodified `deny.toml` on 2026-12-26:

```toml
[dependencies]
core = { path = "../core" }

# Slice 2: SecretStore (native keyring)
keyring = "4.2.0"

# Slice 2: encrypted local vault fallback + secret hygiene
argon2 = { version = "0.6.0", features = ["zeroize"] }
chacha20poly1305 = { version = "0.11.0", features = ["zeroize"] }
getrandom = "0.4.4"
zeroize = { version = "1.9.2", features = ["derive"] }
directories = "6.0.0"

# Slice 2: SQLite persistence
rusqlite = { version = "0.44.0", default-features = false, features = ["bundled"] }

# Slice 2: async runtime + OpenAI-compatible HTTPS/SSE ChatModel
tokio = { version = "1.55.0", features = ["rt-multi-thread", "macros", "sync", "time"] }
reqwest = { version = "0.12.28", default-features = false, features = ["json", "stream", "http2", "rustls-tls-native-roots"] }
futures-util = "0.3.34"
bytes = "1.12.2"
tokio-stream = "0.1.19"

# Slice 2: config/protocol serialization, digests, errors, redacted logging, IDs
serde = { version = "1.0.230", features = ["derive"] }
serde_json = "1.0.157"
sha2 = "0.11.3"
thiserror = "2.0.24"
tracing = "0.1.45"
tracing-subscriber = { version = "0.3.24", features = ["env-filter"] }
uuid = { version = "1.30.0", features = ["v4", "serde"] }
```

Why these exact pins/features:
- `reqwest` **must** use `default-features = false`: in 0.12, default `default-tls` uses `native-tls`/OpenSSL; `rustls-tls-native-roots` uses pure-Rust `rustls 0.23.49` + `ring 0.17.14` + `rustls-native-certs 0.8.5`, all already in the workspace lock. Do **not** use `rustls-tls` / `rustls-tls-webpki-roots` on 0.12 (that pulls `webpki-roots 1.0.12`, license CDLA-Permissive-2.0, rejected — see 3.4).
- `rusqlite` **must** use `default-features = false` (or default `ffi-sqlite-wasm-rs` sneaks in); `features = ["bundled"]` compiles SQLite 3.55.0 into the binary, avoiding system SQLite version drift. `cache` can be added later if prepared-statement caching is desired (not tested here).
- `directories 6.0.0` adds no new `dirs`/`dirs-sys` versions to the workspace lock; `dirs 7.0.0` also passed deny but would add a third `dirs` version.
- `tokio-stream` is only needed if wrapping channels into `Stream`; it is tiny and tested; omit if unused.
- `serde`, `serde_json`, `sha2` are already locked at these versions by `crates/core`; keeping the same ranges avoids duplicate versions.

### 3.3 `cargo deny check` result against exact repo `deny.toml`

Command in throwaway probe (with a byte-for-byte copy of repo `deny.toml`):

```
$ cargo deny check
advisories ok, bans ok, licenses ok, sources ok
exit code: 0
```

Warnings emitted (all warning-level; no errors):
- `license-not-encountered` (5): allowed licenses not used by this graph: `0BSD`, `BSD-2-Clause`, `CC0-1.0`, `MIT-0`, `Zlib`.
- `duplicate` (5 families):
  - `base64`: `0.22.1` (reqwest) + `0.23.1` (hyper-util)
  - `getrandom`: `0.2.17` (ring) + `0.4.4` (RustCrypto/getrandom direct)
  - `syn`: `2.0.119` (enumflags2/zeroize_derive etc.) + `3.0.10` (zbus derivations, futures-macro, etc.)
  - `windows-link`: `0.2.1` + `0.101.0`
  - `windows-sys`: `0.52.0` + `0.61.2` + `0.101.0`
- These duplicate families already exist in the current workspace `Cargo.lock` (`base64 0.22.1/0.23.1`, `getrandom 0.2.17/0.3.4/0.4.4`, `syn 2.0.119/3.0.10`, `windows-link 0.1.3/0.2.1/0.101.0`, `windows-sys 0.48.0/0.52.0/0.61.2/0.101.0`), so adding the recommended table does not introduce new duplicate family names; `deny.toml` has `multiple-versions = "warn"`.
- Current workspace `cargo deny check` baseline also passes: `advisories ok, bans ok, licenses ok, sources ok` (exit 0).

### 3.4 `reqwest 0.13.5` (latest) license blocker and verified fixes

Using latest `reqwest = { version = "0.13.5", default-features = false, features = ["json", "stream", "http2", "rustls"] }` in the probe with the exact repo `deny.toml` failed `licenses`:

```
error[rejected]: failed to satisfy license requirements
   ┌─ .../webpki-root-certs-1.0.12/Cargo.toml:26:12
   │ license = "CDLA-Permissive-2.0"
   │ rejected: license is not explicitly allowed
   ├ CDLA-Permissive-2.0 - Community Data License Agreement Permissive 2.0
   ├ webpki-root-certs v1.0.12
     └── rustls-platform-verifier v0.7.1
         └── reqwest v0.13.5
advisories ok, bans ok, licenses FAILED, sources ok
exit code: 4
```

Details:
- `webpki-root-certs` is referenced by `rustls-platform-verifier` only under `[target.'cfg(target_arch = "wasm32")'.dependencies]`, not on desktop Linux/macOS/Windows; however repo `deny.toml` has no `[graph] targets` restriction, so cargo-deny resolves/checks all target-specific crates in `Cargo.lock` and rejects its `CDLA-Permissive-2.0` license.
- `reqwest 0.13.5`'s `rustls`/`rustls-no-provider` features both pull `rustls-platform-verifier`, so this cannot be avoided by feature choice alone. It also pulls `aws-lc-rs 1.20.0`/`aws-lc-sys 0.48.0` (all licenses allowed, but adds a C/CMake build dependency; cmake 4.5.1/clang 23.1.5 are present on this host).
- In the existing workspace, `gpui-kit-assets 1.1.0` already uses `reqwest 0.12.28`; choosing `0.13.5` in `app` would add duplicate `reqwest` versions to `Cargo.lock` (warning only).
- **Verified fix options for 0.13.5** (tested in throwaway probe copies, both passed with `advisories ok, bans ok, licenses ok, sources ok` and exit 0):
  1. Add `"CDLA-Permissive-2.0"` to `[licenses] allow` in `deny.toml` (a permissive data license used for Mozilla/root CA data; requires repo-owner approval because `deny.toml` was not modified in this spike).
  2. Restrict `[graph] targets` in `deny.toml` to the desktop triples (tested: `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `x86_64-apple-darwin`, `aarch64-apple-darwin`, `x86_64-pc-windows-msvc`, `aarch64-pc-windows-msvc`) so wasm32-only crates are not in the deny graph.
- **Recommendation:** use `reqwest 0.12.28` + `rustls-tls-native-roots` for Slice 2 so `deny.toml` stays untouched and the lock matches `gpui-kit-assets`; revisit 0.13.x if/when the repo approves the `deny.toml` change above.
- Note: `reqwest 0.12.28` with `rustls-tls` (which aliases `rustls-tls-webpki-roots`) also failed licenses on `webpki-roots 1.0.12` (`CDLA-Permissive-2.0`); only `rustls-tls-native-roots` passed on 0.12.28.

### 3.5 Vault prototype — live results

Throwaway Rust prototype under `/tmp/opencode/echobot-s4-probe-12` used the exact recommended crates (`argon2 0.6.0`, `chacha20poly1305 0.11.0`, `getrandom 0.4.4`, `zeroize 1.9.2`, `directories 6.0.0`) and synthetic strings only.

Prototype envelope format tested (not normative for implementation, but reproduced):
`EBVLT001` (8-byte magic) || 16-byte random salt || 24-byte random nonce || XChaCha20Poly1305 ciphertext+16-byte tag
- Key derivation: `Argon2::new(Algorithm::Argon2id, Version::V0x13, Params::new(Params::DEFAULT_M_COST, Params::DEFAULT_T_COST, Params::DEFAULT_P_COST, Some(32)))`; `hash_password_into(passphrase, salt, &mut key)`.
- AEAD AAD: `b"echobot-vault-v1"` (binds envelope version/purpose; in production bind fixed header/version and consider salt/nonce too).
- Key/nonce generated via `getrandom::fill`; key wrapped in `Zeroizing<[u8; 32]>`; explicit `Zeroize::zeroize` verified.

Live output:

```
$ ./target/debug/echobot-s4-probe vault
vault_blob_len=101 dir_mode=700 file_mode=600 tmp_left=false plaintext_in_file=false dummy_in_file=false
decrypt_ok=true roundtrip_match=true
wrong_passphrase_rejected=true err=Some("aead_auth_failed")
tamper_tag_rejected=true err=Some("aead_auth_failed")
tamper_ciphertext_rejected=true err=Some("aead_auth_failed")
tamper_salt_rejected=true err=Some("aead_auth_failed")
tamper_magic_rejected=true err=Some("bad_magic")
argon2id_default_params m_cost=19456 t_cost=2 p_cost=1 output_len=32 encrypt_ms=390
zeroize_key_all_zero=true
rc=0
```

Second run showed `encrypt_ms=424` (unoptimized debug build, 2026-12-26; release timing not measured). `stat`:

```
$ stat -c '%a %n' /tmp/opencode/s4-vault-probe /tmp/opencode/s4-vault-probe/vault.bin
700 /tmp/opencode/s4-vault-probe
600 /tmp/opencode/s4-vault-probe/vault.bin
```

What was proven live:
- `Argon2id` default params `m=19456 KiB` (~19 MiB), `t=2`, `p=1`, 32-byte key; suitable modest-memory default on 8 GB machines (sub-second even unoptimized here).
- Encrypt → atomic write (`create_dir_all`, dir `0700`, temp file `OpenOptions::create_new(true).mode(0o600)`, `write_all`, `sync_all`, `rename`, open dir + `sync_all`; temp file removed) → decrypt round-trip.
- Final file mode `0600`, dir mode `0700`, no `.vault.tmp` left, plaintext/dummy value absent from disk bytes.
- Wrong passphrase, tampered tag, tampered ciphertext, tampered salt, and tampered magic all rejected (AEAD auth failure / magic check).
- `Zeroizing`/`zeroize` zeroed key bytes in memory.
- API note for Slice 2: `chacha20poly1305 0.11` uses `Key::from([u8; 32])` / `XNonce::from([u8; 24])` and `Aead::encrypt(&nonce, Payload { msg, aad })`; `argon2 0.6` uses `Argon2::new(Algorithm, Version, Params)` + `hash_password_into` (not 0.5's `PasswordHasher` config API).

### 3.6 Cross-platform file permission handling (Linux verified; macOS/Windows design)

- **Linux (live-verified):** `OpenOptionsExt::mode(0o600)` for temp/final vault file, parent dir `0700`; `fsync` file + rename + `fsync` dir; create with `O_CREAT|O_EXCL`/`create_new` to avoid symlink/partial-write hazards. Mode `0600` is preserved under this host's umask (`0600 & ~0022 == 0600`). Verify metadata mode after creation and fail closed if not `0600`/dir not `0700`.
- **macOS (design/doc-verified, not host-tested):** POSIX `0600` file + `0700` dir works on APFS using the same Unix `OpenOptionsExt::mode(0o600)` path; native OS Keychain (via `keyring 4.2` `apple-native-keyring-store/keychain`) is primary and the encrypted vault is fallback. Consider FileVault / protection class caveats; do not claim Keychain protection for the file fallback. Validate on macOS VM.
- **Windows (design/doc-verified, not host-tested):** There is no POSIX `0600`; the equivalent is a **protected DACL granting only the current user SID** (no inherited ACEs) on the vault file and directory, or wrapping the vault file with DPAPI in addition to passphrase encryption. `std::os::windows::fs::OpenOptionsExt` has no `mode`; setting a protected DACL requires Win32 ACL APIs (`SetNamedSecurityInfoW`/`SetEntriesInAclW`) or a vetted safe wrapper crate. **Workspace lint blocker:** raw `windows-sys`/`windows` FFI requires `unsafe`, and `unsafe_code = "forbid"` in root `Cargo.toml` applies to `crates/app`; this needs explicit approval for an audited isolated module/new crate or a safe crate, and Windows tests. Native OS keyring (Windows Credential Manager via `keyring`'s `windows-native-keyring-store`) is the primary path and is safe to call through `keyring` with no direct unsafe code in `app`.

### 3.7 SQLite & directory resolution probe

```
$ ./target/debug/echobot-s4-probe sqlite
sqlite_version=3.55.0 count=1 foreign_keys=1
directories_data_dir=Some("/home/yami/.local/share/echobot")
rc=0

$ stat -c '%a %n' /tmp/opencode/s4-sqlite-probe/probe.sqlite
644 /tmp/opencode/s4-sqlite-probe/probe.sqlite
```

- Bundled SQLite live version is **3.55.0** (`libsqlite3-sys 0.41.0` + `rusqlite 0.44.0`); `PRAGMA foreign_keys=ON` works; insert/count works.
- `directories::ProjectDirs::from("dev", "echobot", "echobot")` resolves data dir to `/home/yami/.local/share/echobot` on Linux.
- Probe DB inherited umask `644` because the probe used default `Connection::open`; for app data (agents/threads/audit log) pre-create the DB/WAL directory `0700` and database `0600` via `OpenOptionsExt::mode(0o600)` (SQLite WAL/SHM files inherit DB creation mode behavior; verify on target platforms) even though no secrets are stored in SQLite. Secrets/vault values must never be written into SQLite.

### 3.8 Slice 2 crate recommendation summary

- **Go:** `keyring 4.2.0` + `argon2 0.6.0` + `chacha20poly1305 0.11.0` + `getrandom 0.4.4` + `zeroize 1.9.2` + `directories 6.0.0` + `rusqlite 0.44.0` (bundled, no defaults) + `tokio 1.55.0` + `reqwest 0.12.28` (`rustls-tls-native-roots`) + `futures-util 0.3.34` + `bytes 1.12.2` + `tokio-stream 0.1.19` + `serde 1.0.230` + `serde_json 1.0.157` + `sha2 0.11.3` + `thiserror 2.0.24` + `tracing 0.1.45` + `tracing-subscriber 0.3.24` (env-filter) + `uuid 1.30.0` (v4, serde).
- **No `deny.toml` exception needed** for this recommended set (exit 0, `advisories/bans/licenses/sources ok`).
- **If choosing latest `reqwest 0.13.5`:** add `"CDLA-Permissive-2.0"` to `deny.toml` `[licenses] allow` **or** restrict `[graph] targets` to desktop triples; also accept `aws-lc-sys` build and duplicate `reqwest` with `gpui-kit-assets`.
- `keyring 5.0.0-alpha.1` is a prerelease; stay on `4.2.0`.

---

## 4. OS Sandbox Feasibility

### 4.1 Linux / Omarchy `bwrap` — Live-Verified

#### 4.1.1 Exact recommended `bwrap` flag set (Arch/Omarchy minimal)

```text
/usr/bin/bwrap
  --unshare-all
  --unshare-net            # REQUIRED literal token for NetworkPolicy::Deny (Invariant 4)
  --die-with-parent
  --new-session
  --clearenv
  [--setenv VAR VALUE ...] # ONLY vars allowed by policy.env_allowlist (e.g. PATH=/usr/bin:/bin)
  --ro-bind /usr /usr
  --symlink usr/bin /bin   # Arch/Omarchy merged-usr layout
  --symlink usr/lib /lib
  --symlink usr/lib64 /lib64
  --proc /proc
  --dev /dev
  --tmpfs /tmp
  --bind <canonical_workspace_root> <canonical_workspace_root>
  --chdir <canonical_workspace_root>
  --remount-ro /           # recommended hardening; tested live (see below)
  --
  <argv...>
```

Notes:
- `--unshare-all` includes `--unshare-net`, but the renderer should still emit explicit `--unshare-net` under `NetworkPolicy::Deny` so the literal argv satisfies Kani Invariant 4. Duplicate `--unshare-all --unshare-net` is accepted by bwrap 0.13.1 (tested, exit 0).
- For `NetworkPolicy::Allow` (not live-tested for outbound success here): do not pass `--unshare-net`; if keeping `--unshare-all`, combine with `--share-net` (bwrap help: `--share-net` retains network namespace and can only combine with `--unshare-all`). Never emit `--share-net` under `Deny`. Validate Allow mode live in Slice 3.
- `/etc`, `/home`, `/root`, `/var`, `/opt`, vault paths, `~/.ssh`, `~/.codex` are **not** mounted by this minimal set. `/tmp` is a fresh ephemeral tmpfs (host `/tmp` hidden). Workspace path can live under `/tmp` (tested `/tmp/opencode/s4-bwrap-ws` with `--tmpfs /tmp` before `--bind`; bwrap creates bind parent dirs). If a tool needs CA certs/DNS in a future `Allow`-network mode, ro-bind only specific files/dirs (e.g., `/etc/ssl/certs`, `/etc/resolv.conf`), never all of `/etc`.
- `--clearenv` removes all host env; bwrap sets only `PWD` from `--chdir` plus any explicit `--setenv`. If `PATH` is needed, set it explicitly via policy allowlist (`PATH=/usr/bin:/bin`); absolute `argv[0]` executes even with no `PATH`.
- `--remount-ro /` after mounts makes the root tmpfs read-only (`Read-only file system` for `/root-ephemeral...`) while leaving `/tmp` tmpfs ephemeral-writable and the workspace bind RW. Without it, root tmpfs is writable but ephemeral (writes vanish with sandbox; not host writes). Invariant 4 still holds with it included.
- Always canonicalize/validate `workspace_root` in `crates/app` (and enforce forbidden prefixes there, passed into `crates/core` per Invariant 4) before rendering; reject `..`, NUL, relative paths, and control chars in paths.

#### 4.1.2 Live test matrix and exact outputs

Host prerequisites verified: `unprivileged_userns_clone=1`, `max_user_namespaces=59902`, bwrap non-setuid/no caps, LSM list has no AppArmor, `echo` works, host interfaces include `lo`, `enp2s0`, `tailscale0`, `wlo1`.

Test workspace: `/tmp/opencode/s4-bwrap-ws`; outside canary dir: `/tmp/opencode/s4-bwrap-outside/canary.txt` (mode 0600, content synthetic `host-outside-canary-value`); host env canary: `ECHOBOT_CANARY_SECRET=host-only-canary`.

| # | Test | Command (core part) | Live result |
| --- | --- | --- | --- |
| 0 | Env cleared, explicit PATH only | `... --clearenv --setenv PATH /usr/bin:/bin ... -- /usr/bin/env` | `PATH=/usr/bin:/bin`, `PWD=/tmp/opencode/s4-bwrap-ws`; rc 0. Host `ECHOBOT_CANARY_SECRET` absent. |
| 0b | No PATH set at all | `... --clearenv ... -- /usr/bin/env` | Only `PWD=/tmp/opencode/s4-bwrap-ws`; rc 0. Absolute binary runs; PATH-less binaries needing subprocess lookup would fail. |
| a | Write inside workspace succeeds | `... -- /usr/bin/touch <ws>/in-ws-ok` and `bash -c "printf 'ws-data' > <ws>/in-ws-data.txt"` | rc 0, 0; host has `in-ws-ok` and `in-ws-data.txt` content `ws-data`. |
| b1 | Write outside workspace (host path) fails | `... -- /usr/bin/touch /tmp/opencode/s4-bwrap-outside/should-fail.txt` | rc 1: `touch: cannot touch '...': No such file or directory`; host file does not exist. |
| b2 | Write host read-only system dir fails | `... -- /usr/bin/touch /usr/bin/should-fail.txt` | rc 1: `touch: cannot touch '/usr/bin/should-fail.txt': Read-only file system`. |
| b3 | Ephemeral tmpfs/root writes (host-visible check) | `... -- /usr/bin/touch /tmp/ephemeral-inside-bwrap` / `/root-ephemeral-inside-bwrap` | rc 0 inside (ephemeral); host files do not exist after exit (`host_tmp_file_exists_after=no`, `host_root_ephemeral_exists=no`). |
| c1 | Read outside canary fails | `... -- /usr/bin/cat /tmp/opencode/s4-bwrap-outside/canary.txt` | rc 1: `cat: ...: No such file or directory`. |
| c2 | Host `/etc/passwd` not visible | `... -- /usr/bin/cat /etc/passwd` | rc 1: `cat: /etc/passwd: No such file or directory`. |
| d | Host env secret canary hidden | `ECHOBOT_CANARY_SECRET=host-only-canary ... -- /usr/bin/printenv ECHOBOT_CANARY_SECRET` | rc 1, empty output. `printenv` shows only PATH/PWD (with `--setenv PATH`). |
| e1 | Outbound TCP fails under `--unshare-net` | `... -- /usr/bin/bash -c 'exec 3<>/dev/tcp/1.1.1.1/443'` | rc 1: `bash: connect: Network is unreachable`. |
| e2 | Network namespace has only loopback (host has 4 ifaces) | `... -- /usr/bin/cat /proc/net/dev` | Only `lo:` line (0 packets); host `/proc/net/dev` shows `lo`, `enp2s0`, `tailscale0`, `wlo1`. |
| e3 | DNS lookup fails | `... -- /usr/bin/getent hosts example.com` | rc 2, empty. |
| e4 | `--unshare-all` alone (no explicit `--unshare-net`) | `--unshare-all ... -- bash -c 'exec 3<>/dev/tcp/1.1.1.1/443'` | rc 1, Network is unreachable (confirms `--unshare-all` includes net; renderer still emits explicit `--unshare-net`). |
| e5 | Duplicate `--unshare-all --unshare-net` accepted | `... -- /usr/bin/true` | rc 0. |
| f1 | `--` passes flag-like argv[0] | Symlink `<ws>/--bind -> /usr/bin/echo`; `... --setenv PATH <ws>:/usr/bin:/bin ... -- --bind injected-arg` | rc 0, stdout `injected-arg`; `--bind` was not consumed by bwrap. |
| f2 | Same argv without `--` gets parsed by bwrap | `... --bind injected-arg` (no `--`) | rc 1: `bwrap: --bind takes two arguments` (flag injection; proves `--` is required for argv starting with `-`). |
| f3 | Normal flag-like args after `--` | `... -- /usr/bin/echo --bind /etc /etc` | rc 0, stdout `--bind /etc /etc`. |
| g | Hardening `--remount-ro /` | Base + `--remount-ro /`: touch `/root-ephemeral-ro-test`, `/tmp/ephemeral-ro-test`, `<ws>/in-ws-ro-hardened` | root touch rc 1 (`Read-only file system`); `/tmp` touch rc 0 ephemeral; ws touch rc 0 persists to host. Network still rc 1. |
| h | Nonexistent sandbox binary fails closed | `/nonexistent/bwrap -- /usr/bin/true` | rc 127: `/usr/bin/bash: ... /nonexistent/bwrap: No such file or directory`. |
| h2 | Missing inner command fails | `... -- /nonexistent/tool` | rc 1: `bwrap: execvp /nonexistent/tool: No such file or directory`. |
| i | `--die-with-parent` kills sandbox after parent exits | Python `subprocess.Popen(bwrap ... -- /usr/bin/sleep 987)`; Python parent exits without waiting | While parent alive: bwrap PIDs 1623040/1623041 + inner `/usr/bin/sleep 987` PID 1623043. After parent exit + 0.8 s: `pgrep -af 'sleep 987'` empty (`no_sleep_987_remaining`). |

#### 4.1.3 Linux fail-closed mapping

- Missing `/usr/bin/bwrap` → `std::process::Command::spawn` returns `NotFound` (or shell-style rc 127 if invoked via shell; app must spawn directly) → map to `SandboxError::Unavailable` / tool error `SandboxUnavailable`; never retry unsandboxed.
- bwrap installed but unusable (e.g., unprivileged user namespaces disabled, mount denied, missing symlink target) → bwrap exits non-zero before exec or fails setup; map any pre-exec/setup failure to `SandboxUnavailable` and do not run the command on host. On this host unprivileged userns is enabled (`=1`) and bwrap works without setuid/caps.
- Process-group/timeout handling: `--die-with-parent` handles parent death; Slice 3 `process_runner` should also run each child in its own process group and kill the group on timeout/interrupt (per ADR-06 / invariant). Note bwrap's `--die-with-parent` sends SIGKILL to child when bwrap or its parent dies (verified).
- `bwrap` 0.13.1 `--new-session` accepted (prevents terminal injection / TIOCSTI); tested live in non-interactive shell.

### 4.2 macOS Seatbelt (`sandbox-exec` / SBPL) — Design/Doc-Verified Only (NOT host-tested)

- **Deprecation status:** `/usr/bin/sandbox-exec` man page is explicitly titled `SANDBOX-EXEC(1)` "execute within a sandbox (**DEPRECATED**)" (dated March 9, 2017) and says developers should adopt App Sandbox instead. Community reports (2025–2026) consistently state it still ships and functions through macOS 15 Sequoia / macOS 26 despite deprecation, and no replacement public API exists for unprivileged CLI process sandboxing (App Sandbox requires app entitlements/bundle). Treat it as a **deprecated but currently available** dependency; do not assume future macOS removal; if `/usr/bin/sandbox-exec` is missing or fails, return `SandboxUnavailable` and never execute unsandboxed.
- **Invocation constraints:** `sandbox-exec [-f profile-file] [-n profile-name] [-p profile-string] [-D key=value ...] command [arguments ...]`. Use a canonical absolute command path starting with `/` (so it cannot be parsed as an option; the synopsis has no documented `--` separator — do not rely on one). Prefer `-p` with explicit profile string or `-f` a `0600` temp profile; never pass through a shell (`sh -c`), never interpolate untrusted strings without escaping/validation (reject `"`/`\`/newline/NUL/control chars in generated SBPL path literals, or use `-D` parameters carefully). Clear environment in-process with `Command::env_clear()` + explicit allowlist; SBPL does not scrub environment variables.
- **SBPL profile constraints (indicative skeleton — must be validated on real macOS):**
  ```scheme
  (version 1)
  (deny default)
  ;; Minimum process/system allowances (validate exact minimal set on macOS):
  (allow process-fork)
  (allow process-exec)
  (allow sysctl-read)
  (allow mach-lookup)                 ;; validate whether dyld/runtime needs this narrowed
  (allow file-read*
      (subpath "/usr")
      (subpath "/System")
      (subpath "/Library")
      (subpath "/bin")
      (subpath "/sbin")
      (subpath "/private/var/db/dyld")
      (subpath "<canonical_workspace_root>")
      (literal "/dev/null")
      (literal "/dev/zero"))
  (allow file-write*
      (subpath "<canonical_workspace_root>")
      (literal "/dev/null")
      (literal "/dev/zero"))
  ;; No (allow network*) rule => default-deny blocks network.
  ```
  Constraints to honor: first rules must be `(version 1)` + `(deny default)`; workspace-only `file-write*` (no `subpath "/"`, no `$HOME`, no vault/`~/.ssh`/`~/.codex` paths); system dirs read-only; no network allowance unless policy explicitly allows (and then narrow via `network-outbound`/`local ip` as appropriate; never `(allow network*)` under Deny); no Mach lookups beyond validated minimum; env scrubbed via `env_clear`; validate on macOS 14/15/26 VM including basic `/bin/sh`/Python/Node-like tool startup and negative tests (write outside workspace, read canary outside workspace, env canary, network canary, missing `sandbox-exec` fail-closed). Fail closed on any profile compile error (sandbox-exec exits non-zero; do not retry unsandboxed).
- **macOS keyring:** `keyring 4.2.0` default `v1` enables `apple-native-keyring-store/keychain` (macOS Keychain) via safe Rust; expected primary path, not host-tested here. Encrypted vault fallback uses same Argon2id + XChaCha20Poly1305 and POSIX `0600`/`0700` permissions.

### 4.3 Windows Job Object + Restricted Token / AppContainer — Design/Doc-Verified Only (NOT host-tested)

- **Feasibility:** API-feasible on Windows 10/11 using documented Win32 surfaces:
  - **Job Object lifecycle:** `CreateJobObjectW`; `SetInformationJobObject(JobObjectExtendedLimitInformation, JOBOBJECT_EXTENDED_LIMIT_INFORMATION { BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, ... })`; create process suspended (`CREATE_SUSPENDED`), `AssignProcessToJobObject` before `ResumeThread`; timeout/termination via `TerminateJobObject`. Do not set `JOB_OBJECT_LIMIT_BREAKAWAY_OK` / `SILENT_BREAKAWAY_OK` and do not pass `CREATE_BREAKAWAY_FROM_JOB`; nested-job compatibility on Windows 8+ is acceptable. Job Object provides lifetime/process-tree control, CPU/memory limits; **it does not restrict filesystem or network access by itself.**
  - **Filesystem/network confinement:** use an AppContainer process token (or restricted token) in addition to the Job Object:
    - Create/derive AppContainer SID (`CreateAppContainerProfile` / `DeriveAppContainerSidFromAppContainerName`), set `SECURITY_CAPABILITIES` (capability SIDs: **none** for Deny network => no `internetClient`/`privateNetworkClientServer`; loopback isolated by default without exemption), attach via `UpdateProcThreadAttribute` with `PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES` in a `STARTUPINFOEXW` to `CreateProcessW`/`CreateProcessAsUserW`. Grant workspace-only ACL to the AppContainer SID (read/write on workspace, nothing else); system binaries readable via default AppContainer access; registry/other user dirs inaccessible.
    - Alternative/complement: `CreateRestrictedToken` (`DISABLE_MAX_PRIVILEGE`, restricting SIDs) + Low/Untrusted integrity level (`SetTokenInformation(TokenIntegrityLevel)`), or a restricted token with AppContainer SID for filesystem ACLs. AppContainer is the stronger documented security boundary for network + filesystem isolation.
  - **Env scrub:** build an explicit environment block (no parent env inheritance; `CREATE_UNICODE_ENVIRONMENT` with null-terminated `KEY=VALUE\0...\0\0` containing only policy allowlist) — Windows `CreateProcessW` with a non-null environment block does not inherit; never include vault secrets. Use explicit inherited/redirected stdio pipes for stdio MCP/stdout; `--` separator not applicable because API takes argv separately (use standard Windows quoting rules).
  - **Network:** no network capabilities in AppContainer (`Deny`) blocks outbound via Windows Filtering Platform; for `Allow`, add only required capabilities (e.g., `internetClient`) and test loopback behavior. Validate on Windows 10/11 VM; no host testing was possible on this Linux machine.
- **Workspace lint blocker (important):** `Cargo.toml` sets `[workspace.lints.rust] unsafe_code = "forbid"`, inherited by `crates/app`. Calling `windows-sys`/Win32 Job Object, ACL, or AppContainer APIs requires `unsafe` blocks. Therefore a Windows backend cannot be implemented directly in `crates/app` under current lints without:
  1. explicit approval to add an audited, isolated `unsafe` module/crate for Windows syscalls (AGENTS.md says do not weaken workspace lints without explicit approval), or
  2. adopting a vetted safe wrapper crate (must pass `deny.toml` license/advisory checks; evaluate in Slice 3), or
  3. deferring Windows `SandboxBackend` and returning `SandboxUnavailable` (fail-closed) on Windows.
  `windows-sys` versions `0.61.2`/`0.101.0` are already transitive in the workspace lock (license MIT OR Apache-2.0, baseline `cargo deny check` passes); only the `unsafe` lint policy is the blocker, not crate licensing.
- **Fail-closed contract:** any failure creating job/token/AppContainer/ACL or spawning suspended process must terminate/close handles and return `SandboxUnavailable`/`PolicyRejected`; never spawn with default token and no job.

### 4.4 Verified-vs-design matrix

| Backend | Status | Evidence |
| --- | --- | --- |
| Linux `bwrap` (Arch/Omarchy merged-usr) | **Live-verified** | All tests in 4.1.2 passed on `bubblewrap 0.13.1`, kernel 7.3.10-6-omarchy, sysctl userns=1, non-setuid/no caps. |
| Linux Secret Service (gnome-keyring) | **Live-verified** | `keyring 4.2.0` + `secret-tool` round-trip + cleanup on `gnome-keyring 51.1-1`; headless/no-bus fast failure; no-provider activation hang captured. |
| Encrypted local vault | **Live-verified** | Argon2id + XChaCha20Poly1305 prototype in 3.5; 0600/0700, tamper/wrong-pass rejection, atomic write, zeroize. |
| SQLite (`rusqlite 0.44 bundled`) | **Live-verified** | Bundled SQLite 3.55.0, query + FK pragma; DB perms note. |
| macOS Seatbelt `sandbox-exec` | **Design/doc-verified only** | Man page deprecation + SBPL constraints documented; not executed on macOS here. |
| Windows Job Object / AppContainer | **Design/doc-verified only** | API sequence documented; not executed on Windows; `unsafe_code = "forbid"` blocker recorded. |

---

## 5. Blockers / Decisions Needed Before Slice 2 / Slice 3

1. **Slice 2 — no blockers for recommended table.** Use `reqwest 0.12.28` (`rustls-tls-native-roots`) to keep exact repo `deny.toml` untouched. If the team insists on latest `reqwest 0.13.5`, approve one of: add `"CDLA-Permissive-2.0"` to `deny.toml` `[licenses] allow`, or add desktop `[graph] targets` to `deny.toml`; both tested to pass.
2. **Slice 2 — keyring timeout/fallback is mandatory.** Because a session bus without a live Secret Service provider hangs D-Bus activation indefinitely, `SecretStore` must perform bounded preflight/worker timeout and fall back to the encrypted vault; never block the UI/main thread. Keyring 5.0.0-alpha.1 is prerelease; stay on 4.2.0.
3. **Slice 3 — macOS validation required.** `sandbox-exec` is deprecated though still functional per community reports; validate exact SBPL profile on a real macOS VM/CI before claiming Seatbelt support; fail closed if missing/profile fails.
4. **Slice 3 — Windows lint decision required.** Raw Win32 Job Object + AppContainer/restricted token needs `unsafe`; `unsafe_code = "forbid"` blocks direct implementation in `crates/app`. Need approval for an audited isolated `unsafe` module/crate or a vetted safe wrapper; otherwise Windows must fail closed as `SandboxUnavailable`. Must be tested on Windows VM/CI.
5. **Slice 3 — Linux renderer details:** include `--unshare-net` explicitly under Deny (even with `--unshare-all`), include `--` separator, consider `--remount-ro /` hardening, and ensure `process_runner` maps missing/failing `bwrap` to `SandboxUnavailable` without unsandboxed retry.

---

## 6. Cleanup / Repo Hygiene

- All throwaway probe projects and test dirs under `/tmp/opencode/` (`echobot-s4-probe`, `echobot-s4-probe-12`, `echobot-s4-probe-13`, `echobot-s4-probe-14`, `s4-bwrap-ws`, `s4-bwrap-outside`, `s4-vault-probe`, `s4-sqlite-probe`, `s4-empty-runtime`, `kr-*`, `s4-deny-*.txt`, `s4-build.log`, `s4-workspace-deny-baseline.txt`) were deleted after capturing outputs.
- Keyring probe verification after cleanup: `secret-tool search --all service echobot-spike-s4-test` → 0 bytes; `secret-tool search --all service echobot-spike-s4-keyring-probe` → 0 bytes; no probe items remain.
- Repo changes: only this file (`docs/spikes/S4-keyring-sandbox.md`); no `.rs`, `Cargo.toml`, `Cargo.lock`, or `deny.toml` modified.
