# AGENTS.md

## Layout

- Root Rust workspace (`edition = 2024`, `resolver = "3"`):
  - `crates/core`: Pure domain logic; zero external runtime, async, or I/O dependencies.
  - `crates/app`: Application shell/entry point; depends on `core` and owns I/O, runtime, and external integrations.
  - `crates/ui`: GPUI desktop frontend (`gpui-kit`); depends on `core`.
- `web/`: Reserved for a future React/TS frontend.
- `FEATURES.md`: Shared map of user-facing features and vocabulary for humans and agents.

## Core vs. App Boundary

- Keep `core` deterministic, side-effect free, and free of runtime/async/I/O crates.
- Put all I/O, networking, filesystem access, async runtimes, and CLI/process wiring in `app`.
- Put formal verification harnesses in `crates/core/src/proofs.rs` behind `#[cfg(kani)]`.

## When to Use Which Skill

| Task | Skill |
| --- | --- |
| Scope a feature or spec before coding | `grill-with-docs`, `to-spec` |
| `crates/core` invariants, state machines, or formal checks | `statechart`, `create-formal-verification-skill` |
| Single-crate bug fix or narrow slice with a cheap test path | `tdd` |
| `crates/ui` screens, components, layout, or design review | `gpui-kit-design-guides` |
| Clean-context PR review or moving repeated corrections into lints/tests | `interrogate`, `no-prose` |

## Rules & Lints

Defined in `Cargo.toml` (`[workspace.lints]`, inherited via `[lints] workspace = true`) and `clippy.toml`:

- `unsafe_code = "forbid"`, `unexpected_cfgs` allows `cfg(kani)`.
- Denied Clippy lints: `all`, `unwrap_used`, `expect_used`, `panic`, `disallowed_methods`, `disallowed_types`, `allow_attributes`.
- No inline (`//`) or block (`/* ... */`) comments in `crates/*/src/`; only `///` and `//!` doc comments are allowed. Express intent through types, naming, or lint rules.
- Dependency policy is checked against `deny.toml`.

## Checks

- `just check-fast` — comment check, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo deny check`, and `cargo test --workspace`.
- `just check-verify` — `cargo kani -p core`.

Do not bypass checks or weaken workspace lints without explicit approval.
