# Rust Conformance and Platform Boundaries

This matrix describes the current Rust implementation and its documented boundaries; it does not claim complete feature parity. For concise syntax details, see [shortest syntax](SHORTEST-SYNTAX.md), and for the embedding API see [API](API.md).

## Areas implemented natively

| Area | Rust implementation | Boundary / notes |
|---|---|---|
| Rust applications and dependencies | A normal Cargo application can depend on this crate and other Rust crates through its own `Cargo.toml`. | The single-file `lazygram` launcher compiles an isolated entrypoint and does not resolve dependencies from a bot application's manifest. No foreign-language blocks or package-manager installation are involved. |
| DSL API catalog | The offline library includes a generated Telegram method/route snapshot. Launcher DSL mode fetches the current Telegram API schema in memory and derives routes from it. | Offline parsing uses the bundled snapshot, which can lag upstream. The upstream schema is not persisted as a local catalog by the launcher. |
| DSL argument checks | Compiler checks method/parameter names, duplicates, required fields, and basic primitive integer, finite floating-point, and boolean types. Dynamic schema parsing also checks required parameters and those primitive types. Runtime API calls additionally enforce a deterministic subset of shared method limits, including message/caption lengths, inline-result and media-group counts/types, location bounds, and selected method-specific constraints. | This is not full Telegram semantic validation: all field-specific constraints, permissions, chat state, flood limits, and every constraint in method documentation are not inferred. Structured JSON/file values are accepted for later/runtime handling. |
| Telegram API transport | The Rust crate provides an explicit `Api` client used by `Context` and applications, and its shared request pacing can be configured with `telegram_request_interval` (`0` disables the interval). | This is a native Rust client; see [API](API.md) for supported helpers and validation. Do not infer automatic retries for API calls from queue/poller retry behavior. |
| Queue/runtime | Native Rust runtime includes durable queueing, retry and dead-letter facilities, webhook/polling lifecycle, and operational endpoints. | Queue/update retry is distinct from retrying an outbound Telegram API request. Deployment details and limitations are in [deployment](DEPLOYMENT.md). |
| NativeBot interval scheduler lifecycle | `NativeBot::every` registers native callbacks; Bot lifecycle hooks start and join them with runtime startup/shutdown. | Process-local only: no persisted schedule configuration or cluster coordination; covered by scheduler and NativeBot lifecycle tests. |

## Verification scope

The checks reported for a particular audit or release should be stated with the actual toolchain, platform, and commands run. Passing Rust tests or linting on Linux does not certify Windows/macOS behavior or a production deployment. This file records capability boundaries, not a release-validation certificate.
