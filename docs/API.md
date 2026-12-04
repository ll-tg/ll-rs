# Lazygram Rust API

This page documents the native `ll_rust` library and `NativeBot` surface. See [shortest syntax and parity mapping](SHORTEST-SYNTAX.md) for the DSL feature boundary.

## Routes

```rust
fn bot(token: String) -> NativeBot {
    NativeBot::new(token)
        .command("start", |ctx| { ctx.send("Welcome")?; Ok(()) })
        .text("ping", |ctx| { ctx.send("pong")?; Ok(()) })
        .any_text(|ctx| { ctx.send(&ctx.interpolate("You wrote: {text}")?)?; Ok(()) })
        .event("callback_query", |ctx| {
            let id = ctx.field("callback_query_id").unwrap_or_default();
            let data = ctx.field("data").unwrap_or_default();
            let body = serde_json::json!({"callback_query_id":id,"text":data}).to_string();
            ctx.api.call("answerCallbackQuery", &body)?;
            Ok(())
        })
        .event_payload("shipping_query", "ship-1", |_ctx| Ok(()))
}
```

`command`/`on_command`, `text`/`on_text`, and `event`/`on_event` are aliases. `text(value, handler)` performs an exact ordinary-message-text match; `any_text(handler)` catches non-command ordinary message text. Event matching supports every event name listed in the shared syntax guide and can filter scalar payloads. Routes run in declaration order; the first match wins.

## Context and actions

`Context::field` extracts documented aliases and arbitrary scalar update values; `interpolate` expands `{field}` once and errors when a field is unavailable. Nested paths may use dotted syntax (`message.chat.title`), bracket syntax (`message.entities[0].type`), or JSON Pointer syntax (`/message/chat/id`).

Common current-chat helpers include `send`, `send_with`, `reply_to_current`, `edit_current`, `location(latitude, longitude)`, `poll(question, options)`, `photo(caption, URL_or_file_id)`, `document(caption, URL_or_file_id)`, `album(items)`, `forward`, `copy`, and `pin_current`. Location takes latitude then longitude. The explicit-destination methods remain available, as do `Api::call(method, json_body)` and positional profiles for common API actions. The generic API method remains explicit; this is not a generated, method-free route catalog for every Telegram method.

`Modifiers::html()`, `markdown()`, and `markdown_v2()` select parse mode. `mute`/`silent`/`quiet`, `notify`/`unmute`, and `pin` compose as builder methods. `send_with` executes a pin follow-up after a successful send and propagates mute to pin notifications. `Context::keyboard` builds a one-row inline keyboard; album helpers validate Telegram count/type rules.

When Telegram returns `ok: false`, `Api::call` and the upload helpers return `Error::TelegramApi(TelegramApiError)`. The public error data contains the canonical method, optional `error_code` and `description`, and optional `parameters.retry_after` / `parameters.migrate_to_chat_id` values. Numeric values are exposed only when the response contains JSON integers; omitted or malformed fields remain `None`. Existing success responses and request signatures are unchanged. Callers that exhaustively match the public `Error` enum must handle the added `TelegramApi` variant.

`retry_after` is metadata, not an instruction for the transport to replay the call. ll-rs deliberately does not automatically retry Telegram API requests (matching the reference transport): a failure can be returned after Telegram applied a side effect, and replaying methods such as `sendMessage` can duplicate it. Queue/update retry behavior is separate and does not replay a Telegram API request itself. If an application chooses to retry manually, it owns the delay and must establish that the operation is safe to repeat; this library has no method classifier or idempotency-key guarantee.

## Safe local media

Set optional top-level `file_root` in TOML to a directory that already exists. `Context::photo_local(caption, relative_path)` and `document_local(caption, relative_path)` send multipart local uploads through that root. `Api::upload_from_root` is the explicit-root equivalent. These safe helpers reject absolute paths, traversal, symlink escapes, non-regular files, and files over 16 MiB. The older generic `Api::upload` and historical `Context::send_photo`/`send_document` functions remain for compatibility and are not root-confined; use them only with trusted application-controlled paths. In DSL mode, `/album` supports local media items and uploads them together as a multipart media group under the same `file_root` policy. This album behavior is not a native `Context::album` upload guarantee.

## Runtime and entrypoints

A launcher entrypoint only needs to define `fn bot(token: String) -> NativeBot`. The launcher injects the Rust prelude, compiles the selected file, loads TOML settings, and starts the runtime; the user file need not call `run()` or `start()`. Either `main.rs` or `bot.rs` runs independently. See [entrypoints](ENTRYPOINTS.md).

The native `Store` contract provides `get`, `put`, `delete`, and `close` over opaque byte values. Standalone launchers use the durable file-backed `FileStore` at the top-level TOML `store_path` (default `./store`); values survive process restarts. Embedding applications can pass a custom implementation to `run_config_with_store`, and the runtime calls its `close` method on completion or startup/runtime errors. The runtime also retains webhook/polling configuration, durable queue and DLQ, health/readiness/metrics endpoints, TLS termination and optional CA-backed mutual TLS, and schema fetch/indexing. `serve_http_until` adds idle-listener cancellation for embedding applications; it does not install OS signal handlers or drain runner work automatically. TLS is enabled when `security.cert` and `security.key` are configured; see [deployment](DEPLOYMENT.md). The preferred executable is `lazygram`; `ll-rust` and `bot` remain compatibility launchers.

Register process-local callbacks on the `NativeBot` builder with `.every(Duration::from_secs(30), callback)`. The runtime invokes `NativeBot`'s `Bot::on_start` and `Bot::on_shutdown` hooks to start and stop its scheduler; shutdown waits for active callbacks, including when runtime cleanup follows an error. Tasks first run after one interval, do not overlap with themselves, and a panicking callback does not stop later ticks. `scheduler::IntervalScheduler` remains available as a standalone helper. Neither interface provides persisted schedule configuration, service management, or cluster-coordinated scheduling.

## Parity boundary

The native `NativeBot` API is intentionally narrower than the DSL and does not offer the generated method-free action map, full-schema argument inference, DSL diagnostics, language blocks, Lua policy runtime, or parser-only modifier/keyboard/sequence grammar. `Api::validate_body` performs common-method checks only. These native-API limitations do not describe the runtime-schema-backed DSL; its distinct remaining differences are listed in [shortest syntax](SHORTEST-SYNTAX.md).

## Native policy and durable recovery hooks

Embedding applications may attach one or more native-Rust `Middleware` values with `RunnerPool::with_middleware`. `before` is fail-closed and can deny an update before the bot handler; `after` observes the handler result. No foreign-language runtime is invoked by this boundary.

`DurableQueue::lease` exposes a process-local claim with an age and `release` schedules it for retry. Unacknowledged claims remain in the spool and are recovered after a crash. `replay_dead_letters(limit)` re-enqueues a bounded number of dead-letter records in file order and atomically retains the rest.
