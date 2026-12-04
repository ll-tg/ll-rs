# Independent Rust entrypoints

A Rust entrypoint is one `.rs` file that defines `fn bot(token: String) -> NativeBot`. The launcher injects the framework prelude and generates the executable wrapper. The selected file does not need to import the crate, define `main()`, call `run()`, or call `start()`:

```rust
fn bot(token: String) -> NativeBot {
    NativeBot::new(token)
        .command("start", |ctx| { ctx.send("Welcome")?; Ok(()) })
}
```

Either one `main.rs` file **or** one `bot.rs` file can run alone; no second entrypoint is included or required:

```sh
lazygram main.rs --config configs/config.toml
lazygram bot.rs --config configs/config.toml
```

The `lazygram` executable uses `main.rs` by default and falls back to the bundled `src/main.rs` when the root file is absent. The `bot` executable uses `bot.rs` and falls back to bundled `src/launcher/bot.rs`. Any explicit `.rs` path can be supplied. The repository tests exercise each file separately through its launcher using `--check-config`, compiling source that contains no `start()` or `run()` call.

The launcher prelude makes `NativeBot`, `Context`, `Result`, `Bot`, and `Store` available. It loads standard TOML runtime configuration and starts the configured runtime itself. Both commands support `--fetch-schema`, `--check-config`, and `--config`; omitted `--config` uses default runtime settings (which require an application token for actual service startup).

### External Rust crates

For third-party crates, use a normal Cargo application rather than the single-file launcher: declare each crate in the application's `Cargo.toml`, import it with `use`, and build/run with Cargo. The launcher compiles an isolated entrypoint directly with `rustc`; it does not read a bot application's manifest or resolve that application's dependencies. No package is installed automatically.

For example, an embedding application's manifest can declare:

```toml
[dependencies]
lazygram = { git = "https://github.com/ll-tg/ll-rs.git", package = "lazygram" }
serde_json = "1"
```

Then use ordinary Rust imports and the library API:

```rust
use ll_rust::{Context, NativeBot};
use serde_json::json;

fn bot(token: String) -> NativeBot {
    NativeBot::new(token).any_text(|ctx: &Context<'_>| {
        let payload = json!({"echo": ctx.text().unwrap_or_default()});
        ctx.send(payload["echo"].as_str().unwrap_or_default())?;
        Ok(())
    })
}
```

`cargo build` resolves the explicitly declared crates according to Cargo's normal lockfile and registry rules. This repository's [`examples/rust-dependency.rs`](../examples/rust-dependency.rs) is a compile-checked illustration using the already-declared `serde_json` dependency. The launcher-injected entrypoint remains import-light by design; use a Cargo application when bot code needs additional crates.

The same `.rs` entrypoint path also accepts raw canonical shortest-syntax DSL, selected from source contents; no `.lz` extension or companion source is needed. DSL source is parsed and validated against the upstream `ll-tg/api/api.min.json` fetched into memory at startup before the launcher starts its runtime. Raw `rustc` or Cargo compilation does not run the launcher prelude or this DSL dispatch path. See [shortest syntax](SHORTEST-SYNTAX.md) for syntax, checks, and unsupported features.
