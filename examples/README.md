# Shortest-syntax bot (Rust)

[`shortest-syntax-bot.rs`](shortest-syntax-bot.rs) is raw Lazygram DSL, not Rust wrapper code. Run it from the repository root with the Rust launcher:

```sh
cargo run --quiet --bin lazygram -- examples/shortest-syntax-bot.rs --config configs/config.toml --check-config
```

`--check-config` parses and validates the source without starting a listener or contacting Telegram. The launcher detects DSL from the file contents, not its suffix. No `.lz` file, import, or explicit bot runner is needed. For a normal run, remove `--check-config` and provide a valid token and configuration.
