# Operations checklist

Before release, run `cargo fmt -- --check`, `cargo check --all-targets --all-features`, `cargo clippy --all-targets --all-features -- -D warnings`, and `cargo build --release`. Run `lazygram --fetch-schema` from a networked build host and review schema changes; no fetched schema file belongs in the repository.

Monitor queue depth, enqueue rejection, handler failures, DLQ growth, Telegram request latency, and readiness. Alert when the queue approaches capacity or the DLQ grows. Keep handlers idempotent and use `Store` for business state.

Configuration uses the standard TOML parser, so quoted secrets and paths may contain `#` and inline comments are handled outside strings. Unknown and duplicate keys are rejected; a CA without a server certificate/key pair is also rejected. Validate the effective TOML before deployment. For incident recovery, inspect the DLQ and use the embedding API's bounded `DurableQueue::replay_dead_letters` operation rather than manually editing binary spool files.
