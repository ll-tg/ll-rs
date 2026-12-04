# Lazygram shortest syntax in Rust

The launcher accepts either a native Rust bot or raw canonical lazygram DSL in one `.rs` file. A `.lz` extension, companion file, or separate lazygram executable is not required. Source contents select the mode; existing native Rust entrypoints keep their current behavior.

## Entrypoints and automatic startup

A user entrypoint is one source file that defines `fn bot(token: String) -> NativeBot`. The launcher injects the runtime prelude, builds the file, loads the selected TOML configuration, and owns bot startup; the file does not call `run()`, `start()`, or define another `main()`:

```rust
fn bot(token: String) -> NativeBot {
    NativeBot::new(token)
        .command("start", |ctx| { ctx.send("Welcome")?; Ok(()) })
        .any_text(|ctx| { ctx.send(&ctx.interpolate("You wrote: {text}")?)?; Ok(()) })
}
```

Run either a single `main.rs` or a single `bot.rs` independently:

```sh
lazygram main.rs --config configs/config.toml
lazygram bot.rs --config configs/config.toml
```

The `lazygram` launcher defaults to `main.rs` (or the bundled `src/main.rs` when there is no root-level file); the `bot` launcher defaults to `bot.rs` (or bundled `src/launcher/bot.rs`). Only the selected file is included. The launcher accepts any explicit Rust source path as well. See [entrypoint details](ENTRYPOINTS.md).

### Canonical DSL in a single `.rs` file

Write DSL directly in `main.rs` or `bot.rs`, then use the ordinary launcher command. No `.lz` fixture or helper source file is needed:

```text
/start "Welcome"
text "You wrote: {text}"
shipping_query "Shipping received"
/location 16.8409 96.1735
/send "Choose" [Yes:yes, No:no]
```

```sh
lazygram main.rs --config configs/config.toml
```

The complete no-import native Rust bot source is [`examples/shortest-syntax-bot.rs`](../examples/shortest-syntax-bot.rs). It needs no `use` declarations, `fn main`, or handwritten runner; the launcher injects the runtime prelude and starts the bot. Execute it with `lazygram examples/shortest-syntax-bot.rs --config configs/config.toml`. For canonical DSL directly in a `.rs` file, use the form shown above in `main.rs` or `bot.rs`; the launcher detects it and executes that route program. Use `--check-config` to validate either source form without starting the listener.

Use `lazygram bot.rs --config configs/config.toml` or the `bot` command for the standalone `bot.rs` case. `--check-config` fetches the upstream schema, parses, validates, and permission-checks source without starting the service. Active `.rs` DSL entrypoints fetch and validate `https://raw.githubusercontent.com/ll-tg/api/main/api.min.json` in memory, then use its routes, fields, and types. `parse_with_schema()` is available when callers supply a parsed schema directly; `parse()` remains an explicitly offline compatibility API. `lazygram --fetch-schema` retrieves the same schema into memory only and checks its version/method/field structure; redirects are HTTPS-only and fetch time/size are bounded. No fetched schema or JSON catalog is persisted by this repository.

Implemented parsing and route execution include direct Telegram event routes and payload filters, inline replies, escaped/multiline quoted strings, placeholders, method-free API routes and positional schema ordering/inference, required/extra/unknown parameter validation, order-independent shorthand modifiers, JSON values, keyboards, media/album/sequence actions, safe local file uploads, and duplicate/unknown/malformed diagnostics with source lines. `event:` is rejected as noncanonical.

ll-rs is host-language-only: foreign-language blocks (`@go`, `@lua`, `@rs`, `@rb`, `@py`, `@cpp`, `@js`, `@ts`) and `language:name` route targets are rejected during DSL parsing. They are not permission-gated or executed, and `--allow-block` is not a way to enable them. Multipart upload is confined to configured `file_root`, including each local item in a media album; local files in sequential media actions use the same safe single-file upload path. The canonical daemon's Lua policy surface is not implemented here. JSON object/array expressions in DSL source are grammar-level Telegram argument values, and JSON serialization is required at Telegram's HTTP wire boundary; neither is an internal JSON configuration/catalog file. Runtime config is TOML; operational queues are binary or line-oriented. Cargo manifests/lockfiles are required Rust build metadata, not framework JSON persistence.

## Routes and matching

```rust
NativeBot::new(token)
    .command("start", |ctx| { ctx.send("Welcome")?; Ok(()) })
    .text("ping", |ctx| { ctx.send("pong")?; Ok(()) })
    .any_text(|ctx| { ctx.send(&ctx.interpolate("Echo: {text}")?)?; Ok(()) })
    .event("shipping_query", |ctx| { let _ = ctx.field("shipping_query_id"); Ok(()) })
    .event_payload("callback_query", "approve", |ctx| { ctx.send("Approved")?; Ok(()) })
```

`.command`/`.on_command`, `.text`/`.on_text`, and `.event`/`.on_event` are aliases. `.text(value, ...)` is exact ordinary-message text; `.any_text(...)` is the catch-all for non-command ordinary message text. Command matching currently accepts `/name`, optional `@botname`, and trailing command arguments; canonical `.lz` route matching is exact, so this is a documented behavioral difference. Only the first matching route runs. Event matching uses top-level update keys; all event names listed by the canonical reference are supported. `event_payload` compares against the bounded scalar candidates `data`, `query`, `id`, `user_id`, `chat_id`, and `invoice_payload` (including common nested `from.id`, `chat.id`, and payment forms).

## Replies, placeholders, and actions

`Context` exposes current-update values through `field`, `text`, and `chat_id`. Use `interpolate` for `{field}` placeholders; missing fields are errors and inserted values are not expanded a second time. Stable aliases include `text`, `chat_id`, `message_id`, event IDs, user/chat fields, and payment payloads. Arbitrary scalar nested access is also supported with dotted paths (`message.chat.title`), bracket paths (`message.entities[0].type`), or JSON Pointers (`/message/chat/id`).

```rust
ctx.send("Hello")?;                                    // current chat
ctx.send_with("Hello", Modifiers::html().quiet())?;     // mode + mute
ctx.reply_to_current("In reply to the incoming message")?;
ctx.edit_current("Updated")?;
ctx.location(16.8409, 96.1735)?;                         // latitude, longitude
ctx.poll("Tea?", &["Yes", "No"])?;
ctx.forward()?;
ctx.copy()?;
ctx.pin_current(Modifiers::default().mute())?;
```

For explicit destinations, the existing helpers remain available: `reply(chat_id, text)`, `send_text(chat_id, text, modifiers)`, `send_location(chat_id, latitude, longitude)`, `send_poll(chat_id, question, options)`, `forward_current(destination_chat_id)`, and `copy_current(destination_chat_id)`. `Api::positional_body`/`call_positional` take an explicit Telegram API method and JSON values; supported profiles include send message/photo/document, poll, location, edit, forward, and copy. Positional location order is latitude then longitude. The edit profile takes text followed by the chat/message identifiers and handles the documented positive-number inference. These native Rust helpers are independent from raw DSL mode and do not expose its generated complete method-free route catalog.

`Modifiers::html()`, `markdown()`, and `markdown_v2()` select parse mode; `.mute()`, `.silent()`, `.quiet()`, `.notify()`, and `.unmute()` control notifications. Modifiers can be composed in any Rust expression order. `.pin()` on `send_with` sends first and then pins the returned message, carrying mute through to the pin call. `Context::keyboard` builds one-row inline buttons from `(label, callback_data)` pairs.

## Media and albums

For URL/file-ID media, caption-first helpers are concise:

```rust
ctx.photo("A photo", "https://example.com/photo.jpg")?;
ctx.document("Manual", "https://example.com/manual.pdf")?;
ctx.album(&[("photo", "https://example.com/a.jpg", None),
            ("video", "BAACAg", Some("Clip"))])?;
```

A local file is uploaded as multipart only through a configured safe root. Set optional top-level `file_root` in TOML, then use `photo_local(caption, relative_path)` or `document_local(caption, relative_path)`; alternatively call `Api::upload_from_root` with an explicit root. Absolute paths, `..`, symlink escapes, non-regular files, and files larger than 16 MiB are rejected. The older `Api::upload` and `Context::send_photo`/`send_document` functions remain for library compatibility and do not apply this confinement; do not use those compatibility methods with untrusted paths. Albums enforce 2–10 items and Telegram type compatibility, and `/album [photo:./a.jpg, video:./b.mp4]` uploads local items with `attach://` multipart references under the same root policy.

## Configuration

Runtime configuration stays in TOML/CLI rather than bot source. It covers token, webhook/polling mode, listen and webhook paths, queue/spool/retry limits, metrics, TLS checks, and optional `file_root`. Example configuration: [`configs/config.toml.example`](../configs/config.toml.example). Secrets should be provisioned outside source control.

## Native Rust API and remaining parity gaps

The native Rust API sections below continue to describe builder methods and helper calls; they are not DSL syntax. Remaining differences from the full canonical runner are foreign-language block support, the daemon Lua policy layer. Native `.command()` matching also remains more permissive than exact DSL route matching.

Runtime-schema DSL validation rejects missing/unknown parameters and invalid primitive integer, finite floating-point, or boolean values; it is not a full semantic validator for every Telegram field constraint. Rust dependencies are supported through Cargo in embedding applications: declare crates in the application's manifest and import them normally. The import-light one-file launcher does not consume an application's Cargo manifest or install additional crates; see [entrypoints](ENTRYPOINTS.md) and [`examples/rust-dependency.rs`](../examples/rust-dependency.rs).
