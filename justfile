check-fast:
    python3 scripts/check-comments.py
    cd backend && cargo fmt --all -- --check
    cd backend && cargo clippy --workspace --all-targets -- -D warnings
    cd backend && cargo deny check
    cd backend && cargo test --workspace

check-verify:
    cd backend && cargo kani -p core
