# Deployment

Build a release binary with `cargo build --release`, copy `target/release/lazygram` and a reviewed TOML configuration to the host, and install `curl` plus CA certificates. Create `/var/lib/lazygram` owned by the service user with mode `0700`.

A minimal service command is:

```sh
lazygram --config /etc/lazygram/config.toml
```

Use a supervisor such as systemd with `Restart=on-failure`, a stop timeout long enough for queue draining, `NoNewPrivileges=true`, a read-only root filesystem where practical, and a writable allow-list containing the spool, DLQ, polling-offset, and `store_path` directories.

For webhook mode, TLS can terminate in this listener by configuring both `security.cert` and `security.key`; add `security.ca` to require and verify client certificates against that CA. Without a certificate/key pair the listener remains plain HTTP, and a CA alone is rejected. A trusted reverse proxy remains a valid alternative; keep `/healthz`, `/readyz`, and metrics on a private listener. The launcher forwards Ctrl-C/SIGINT to the running entrypoint; the runtime stops accepting new requests (idle accept checks run at up to 10 ms intervals), finishes an accepted request, makes one pass over queued work, then calls the bot shutdown hook. Polling exits between long-poll requests and also attempts one queue drain. A drain pass is bounded by work present in the queue at shutdown, not by wall-clock time: a currently executing bot handler or HTTP request is not forcibly interrupted, so configure the supervisor stop timeout accordingly. Embedding applications can use `serve_http_until` or `serve_http_with_runner_until` with an `AtomicBool` cancellation token. For polling mode, run only one active poller per bot or implement a shared lease outside this crate; persist the offset after durable enqueue. Switching modes should first remove the old Telegram webhook and then start the new lifecycle.

Deploy by building a new binary, validating `--check-config`, starting a second instance on a separate listener if needed, checking readiness, then switching the proxy. Preserve spool, DLQ, and `store_path` data across restarts. The default store holds opaque values in atomically replaced per-key files; backups remain an operational responsibility.

The Rust runtime exposes native fail-closed middleware and durable queue leases for host applications. Leases are process-local and durable replay after crash is at-least-once, not exactly-once. The port also lacks the Go daemon's Lua policy engine, cluster coordination, audit log, daemon source reload, and durable per-action checkpoints; handlers and action sequences should therefore be idempotent. The standalone launcher uses a durable native file-backed `Store`; embedding applications may inject a custom `Store` through `run_config_with_store`, whose `close` hook is called at shutdown and on runtime errors. `@language {}` blocks and foreign `language:name` targets are rejected. No `.lz`, Makefile, shell script, or local API/data JSON snapshot is part of this port; these boundaries are not exhaustive certification of parity.

## Coordination, policy, and configuration

This repository implements cluster coordination and leases through `FileCoordinationBackend`, `FileSharedQueue`, `ClusterRuntime`, and `run_config_with_coordination`. These APIs provide lease ownership and shared-queue behavior; they are not limited to the single-process deployment described in older examples.

The security policy pipeline supports transformation, fail-closed authorization, update admission, and process-local rate buckets. Review `retry_base_seconds`, `max_body_bytes`, `telegram.polling_limit`, and `telegram.polling_offset_path` in addition to the fields in `configs/config.toml.example`. Native `--allow-block` permits a foreign block reference for parsing/compilation, but this runtime does not host another language's block execution process.

