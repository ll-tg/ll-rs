# lazygram for Rust

`ll-rs` is the Rust-only port of [lazygram](https://github.com/ll-tg/lazygram). It provides an import-free launcher, native Rust bot handlers, and the canonical method-free lazygram route syntax. The launcher accepts one `main.rs`, `bot.rs`, or explicitly named Rust source file; a `.lz` companion file is neither required nor supported.

## Install and run

Install from the current upstream branch:

```sh
cargo install --git https://github.com/ll-tg/ll-rs.git --branch main --package lazygram
```

Create `main.rs` or `bot.rs` with only a bot factory. The launcher injects the framework prelude and owns compilation and startup:

```rust
fn bot(token: String) -> NativeBot {
    NativeBot::new(token)
        .command("start", |ctx| { ctx.send("Welcome")?; Ok(()) })
        .any_text(|ctx| { ctx.send(&ctx.interpolate("You wrote: {text}")?)?; Ok(()) })
}
```

Run without imports or handwritten runner code:

```sh
lazygram main.rs --config configs/config.toml
# or
lazygram bot.rs --config configs/config.toml
```

`--check-config` validates source and TOML without starting the listener. `--fetch-schema` fetches and validates the current API schema in memory. The compatibility launchers `ll-rust` and `bot` remain available.

## Canonical DSL in a Rust source file

The launcher detects canonical lazygram syntax by content, even when the file is named `.rs`:

```text
/start "Welcome"
text "You wrote: {text}"
callback_query "Approved" alert
/location 16.8409 96.1735
/send "Choose" [Yes:yes, No:no]
```

Run it with the same launcher:

```sh
lazygram main.rs --config configs/config.toml --check-config
```

The DSL supports direct event routes, payload filters, inline replies, escaped and multiline strings, every current schema-derived Telegram API route and alias, required/unknown/excess argument validation, order-independent modifiers, keyboards, polls, location, media, albums, sequences, replies, forwards, copies, edits, deletes, webhook controls, callbacks, inline queries, placeholders, and confined multipart uploads.

## API schema and validation

Active DSL runs fetch the authoritative schema from:

`https://raw.githubusercontent.com/ll-tg/api/main/api.min.json`

The response is size- and time-bounded, parsed and validated in memory, and never written as a local JSON snapshot. Route names, parameter names, required fields, primitive types, and route aliases are derived from that response. `parse()` is an explicitly offline compatibility API using the generated Rust catalog; `parse_with_schema()` accepts a caller-provided in-memory `SchemaIndex`.

Telegram responses are checked for API-level `ok=false` failures and their descriptions are returned in deterministic errors. Malformed syntax, unknown routes, missing or excess arguments, invalid values, duplicate routes, unsafe paths, and unavailable placeholders report errors before or during execution as appropriate.

## Configuration and runtime

Copy config.toml.example and provide the token through TOML or deployment secret management. Configuration covers webhook or polling mode, listener and webhook paths, polling offsets, queue capacity, durable spool and dead-letter files, retries, metrics, request pacing, TLS/mTLS certificates, body limits, and the optional upload `file_root`.

The runtime provides a durable at-least-once queue, process-local leases, retry and bounded dead-letter replay, webhook update-id deduplication, polling offset persistence, health/readiness and Prometheus-style metrics endpoints, HTTPS/TLS listener support, native fail-closed middleware hooks, and graceful cancellation. Outbound Telegram requests use the configured shared pacing interval; `0` disables pacing.

## Native Rust API

`NativeBot` supports command, exact text, catch-all text, event, and event-payload handlers, with `on_*` compatibility aliases. `Context` includes send/reply/edit/delete-adjacent message helpers, replies, forwards, copies, pins, media, albums, polls, locations, keyboards, modifiers, and arbitrary Telegram API calls. `Modifiers` supports HTML, Markdown, MarkdownV2, mute/silent/quiet, notify/unmute, and pin behavior.

Placeholders support stable aliases such as `{text}`, `{chat_id}`, and `{message_id}` plus arbitrary scalar nested access using dotted paths (`{message.chat.title}`), bracket paths (`{message.entities[0].type}`), and JSON Pointers (`{/message/chat/id}`). Missing values are errors and inserted text is not recursively re-expanded.

Local uploads require `file_root`. Absolute paths, traversal, symlink escapes, non-regular files, and files larger than 16 MiB are rejected. The same confinement applies to local media-group items.

## Known parity boundaries

`@language {}` blocks and `language:name` route targets are rejected by ll-rs; they are not permission-gated, executed, or silently ignored. This Rust-only port does not add another implementation language, local API/data JSON snapshot, Makefile, shell script, or `.lz` artifact.

Other differences from the full Go daemon remain: ll-rs does not implement its Lua policy engine, cluster coordination/leases, audit log, or daemon source-reload machinery. Queue delivery is at-least-once; there is no durable per-action checkpoint for a multi-action route, so handlers and action sequences should be idempotent. `NativeBot` is intentionally narrower than the schema-backed DSL. The standalone launcher now uses a durable native file-backed `Store` at `store_path` (default `./store`); embedding applications can inject any native `Store` implementation through `run_config_with_store`. See the API and deployment notes for the remaining boundaries. These limits mean this port should not be described as full feature parity.

## Verification

```sh
cargo fmt -- --check
cargo test --all-targets --all-features
cargo check --all-targets --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo build --release
```

See SHORTEST-SYNTAX.md, API.md, DEPLOYMENT.md, OPERATIONS.md, and SECURITY.md for the complete reference.
