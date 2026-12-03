# Security

Keep the Telegram bot token and webhook secret in a secret manager or process environment. Never commit them, TLS private keys, spool files, polling offsets, or dead-letter files.

Telegram API requests pass their URL (which contains the token) to curl through its stdin-based config rather than an argument visible in ordinary process listings. This only reduces accidental exposure through process inspection; privileged processes can still inspect a running process, and the token must remain protected at rest and in logs.

The webhook listener uses rustls when `security.cert` and `security.key` are configured; configure `security.ca` as well to require client certificates chained to that CA. Certificate/key matching and PEM validity are checked while constructing the TLS listener. Without cert/key, the listener remains plain HTTP; use a trusted reverse proxy if TLS termination is external. Keep private keys protected and rotate server/client certificates and trust roots according to policy.

Validate the Telegram secret header with a constant-time comparison, enforce a strict request-size limit, and reject unknown HTTP methods and paths. Treat all Telegram payloads as untrusted input. Handlers should be idempotent because spool replay and polling retries are at-least-once.

Run as an unprivileged user with a private spool directory, restrictive file permissions, bounded CPU/memory/process limits, and outbound network access limited to Telegram and the schema source. Do not expose health, readiness, or metrics endpoints publicly.

The binary spool is not encrypted. Use an encrypted filesystem or disk and restrict its permissions when updates contain sensitive data. A final incomplete record from a crash is truncated during replay so later appends remain readable; retrying a popped update reuses its original durable record, and compaction preserves other in-flight records. Rotate and expire dead-letter files according to your retention policy.
