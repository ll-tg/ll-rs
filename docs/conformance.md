# Rust Conformance and Platform Boundaries

This document compares this repository (`ll-rs`) with the canonical Lazygram implementation in `ll-tg/lazygram`. It describes the Rust implementation as it exists here; it is not a claim of complete feature parity. For concise syntax details, see [shortest syntax](SHORTEST-SYNTAX.md), and for the embedding API see [API](API.md).

## Areas implemented natively

| Area | Rust implementation | Boundary / notes |
|---|---|---|
| Rust applications and dependencies | A normal Cargo application can depend on this crate and other Rust crates through its own `Cargo.toml`. | The single-file `lazygram` launcher compiles an isolated entrypoint and does not resolve dependencies from a bot application's manifest. No foreign-language blocks or package-manager installation are involved. |
| DSL API catalog | The offline library includes a generated Telegram method/route snapshot. Launcher DSL mode fetches the current canonical schema in memory and derives routes from it. | Offline parsing uses the bundled snapshot, which can lag upstream. The upstream schema is not persisted as a local catalog by the launcher. |
| DSL argument checks | Compiler checks method/parameter names, duplicates, required fields, and basic primitive integer, finite floating-point, and boolean types. Dynamic schema parsing also checks required parameters and those primitive types. | This is not full Telegram semantic validation: field-specific ranges, cross-field rules, permissions, chat state, flood limits, and all constraints in method documentation are not inferred. Structured JSON/file values are accepted for later/runtime handling. |
| Telegram API transport | The Rust crate provides an explicit `Api` client used by `Context` and applications, and its shared request pacing can be configured with `telegram_request_interval` (`0` disables the interval). | This is a native client, not the canonical Go API package; compare supported helpers and validation in [API](API.md). Do not infer automatic retries for API calls from queue/poller retry behavior. |
| Queue/runtime | Native Rust runtime includes durable queueing, retry and dead-letter facilities, webhook/polling lifecycle, and operational endpoints. | Queue/update retry is distinct from retrying an outbound Telegram API request. Deployment details and limitations are in [deployment](DEPLOYMENT.md). |
| NativeBot interval scheduler lifecycle | `NativeBot::every` registers native callbacks; Bot lifecycle hooks start and join them with runtime startup/shutdown. | Process-local only: no persisted daemon schedule configuration or cluster coordination; covered by scheduler and NativeBot lifecycle tests. |

## Known feature differences from canonical Lazygram

- Foreign-language `.lz` blocks are rejected by Rust compilation; `ll-rs` is a Rust-native runtime and does not launch Go's language-block workers.
- The canonical daemon's Lua policy hooks (`transform`, `route`, `authorize`, `rate`, `before_update`, and optional rendering/feature hooks) are not part of this Rust runtime. Rust middleware is a separate native interface, not a Lua-compatible implementation.
- The canonical DSL and the Rust `NativeBot` builder are distinct surfaces. The native builder does not provide the complete method-free DSL route catalog, parser grammar, or DSL action inference. See the parity mapping in [shortest syntax](SHORTEST-SYNTAX.md).
- Runtime context placeholders are not equivalent in every execution mode. The daemon can expand update-derived placeholders after a `.lz` action; standalone VM execution has no Telegram update context and leaves placeholders unresolved. Native `Context` exposes its own field and interpolation API.
- Telegram API field validation is intentionally incomplete in both the Rust DSL schema checks and native API helper checks; application and Telegram-side authorization/state rules remain runtime concerns.

## Verification scope

The checks reported for a particular audit or release should be stated with the actual toolchain, platform, and commands run. Passing Rust tests or linting on Linux does not certify Windows/macOS behavior or a production deployment. This file records capability boundaries, not a release-validation certificate.
