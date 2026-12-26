check-fast:
    python3 scripts/check-comments.py
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo deny check
    cargo test --workspace

check-verify:
    cargo kani -p core
