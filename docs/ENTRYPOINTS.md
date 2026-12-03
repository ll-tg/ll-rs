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

The same `.rs` entrypoint path also accepts raw canonical shortest-syntax DSL, selected from source contents; no `.lz` extension or companion source is needed. DSL source is parsed and validated against the upstream `ll-tg/api/api.min.json` fetched into memory at startup before the launcher starts its runtime. Raw `rustc` or Cargo compilation does not run the launcher prelude or this DSL dispatch path. See [shortest syntax](SHORTEST-SYNTAX.md) for syntax, checks, and unsupported features.
