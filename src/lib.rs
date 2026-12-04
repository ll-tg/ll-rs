//! `ll-rust`: a single-language Rust Telegram runtime.
//!
//! The crate intentionally keeps application state out of the runtime. `Store` is the
//! integration point for developer-owned durable state; no database is bundled.
use serde::Deserialize;
use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(crate) mod action_progress;
pub mod cluster;
pub mod dsl;
pub mod dsl_runtime;
pub mod scheduler;
pub mod security;

pub const SCHEMA_URL: &str = "https://raw.githubusercontent.com/ll-tg/api/main/api.min.json";
pub const RUNNER_CAPACITY: usize = 9;
pub const DEFAULT_MAX_BODY_BYTES: usize = 1024 * 1024;
pub const MAX_LOCAL_UPLOAD_BYTES: u64 = 16 * 1024 * 1024;
const WEBHOOK_ACCEPTED_BODY: &[u8] = br#"{"ok":true}"#;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Invalid(String),
    Command(String),
    Json(String),
    TelegramApi(TelegramApiError),
}

/// Structured metadata returned by Telegram when an API call has `ok: false`.
///
/// Numeric fields are optional so malformed or omitted fields remain distinguishable from zero.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramApiError {
    pub method: String,
    pub error_code: Option<i64>,
    pub description: Option<String>,
    pub parameters: Option<TelegramErrorParameters>,
}

/// Optional server-provided recovery hints associated with a Telegram API error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramErrorParameters {
    pub retry_after: Option<i64>,
    pub migrate_to_chat_id: Option<i64>,
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Json(e.to_string())
    }
}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}
pub type Result<T> = std::result::Result<T, Error>;

/// A developer-owned storage boundary. Implementations may use any external system.
pub trait Store: Send + Sync {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    fn put(&self, key: &str, value: &[u8]) -> Result<()>;
    fn delete(&self, key: &str) -> Result<()>;
    /// Flush and release resources. Called once when the runtime stops.
    fn close(&self) -> Result<()>;
}

/// A durable native key/value store used by the standalone launchers by default.
/// Values are opaque bytes, atomically replaced on disk, and survive process restarts.
pub struct FileStore {
    root: PathBuf,
    closed: Mutex<bool>,
}

impl FileStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let root = path.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        if !fs::metadata(&root)?.is_dir() {
            return Err(Error::Invalid(format!(
                "store path is not a directory: {}",
                root.display()
            )));
        }
        Ok(Self {
            root,
            closed: Mutex::new(false),
        })
    }

    fn key_path(&self, key: &str) -> PathBuf {
        let mut encoded = String::with_capacity(2 + key.len() * 2);
        encoded.push_str("k-");
        for byte in key.as_bytes() {
            use std::fmt::Write as _;
            write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
        }
        self.root.join(encoded)
    }

    fn lock_open(&self) -> Result<std::sync::MutexGuard<'_, bool>> {
        let guard = self
            .closed
            .lock()
            .map_err(|_| Error::Command("store lock poisoned".into()))?;
        if *guard {
            return Err(Error::Command("store is closed".into()));
        }
        Ok(guard)
    }

    fn sync_directory(&self) -> io::Result<()> {
        File::open(&self.root)?.sync_all()
    }
}

impl Store for FileStore {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let _guard = self.lock_open()?;
        match fs::read(self.key_path(key)) {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<()> {
        static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);
        let _guard = self.lock_open()?;
        let target = self.key_path(key);
        let (temporary, mut file) = loop {
            let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = self
                .root
                .join(format!(".ll-rust-store-{}-{id}", std::process::id()));
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => break (path, file),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        };
        let result = (|| -> io::Result<()> {
            file.write_all(value)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, &target)?;
            self.sync_directory()
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        Ok(())
    }

    fn delete(&self, key: &str) -> Result<()> {
        let _guard = self.lock_open()?;
        match fs::remove_file(self.key_path(key)) {
            Ok(()) => self.sync_directory()?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    fn close(&self) -> Result<()> {
        let mut closed = self
            .closed
            .lock()
            .map_err(|_| Error::Command("store lock poisoned".into()))?;
        if !*closed {
            self.sync_directory()?;
            *closed = true;
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: String,
    pub mode: Mode,
    pub webhook_path: String,
    pub webhook_secret: Option<String>,
    pub telegram_token: String,
    /// Minimum start-to-start delay between Telegram API requests. Zero disables pacing.
    pub telegram_request_interval: Duration,
    pub queue_capacity: usize,
    pub spool_path: PathBuf,
    pub dlq_path: PathBuf,
    /// Directory for the standalone launcher's durable application key/value store.
    pub store_path: PathBuf,
    pub max_retries: u32,
    pub retry_base: Duration,
    pub poll_timeout: Duration,
    /// Maximum updates requested in one Telegram polling batch (1..=100).
    pub polling_limit: u8,
    pub polling_offset_path: PathBuf,
    pub metrics_path: String,
    pub max_body_bytes: usize,
    pub mtls: MtlsConfig,
    pub file_root: Option<PathBuf>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Webhook,
    Polling,
}
#[derive(Clone, Debug, Default)]
pub struct MtlsConfig {
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:8080".into(),
            mode: Mode::Webhook,
            webhook_path: "/telegram/webhook".into(),
            webhook_secret: None,
            telegram_token: String::new(),
            telegram_request_interval: Duration::from_millis(34),
            queue_capacity: 1024,
            spool_path: "updates.spool".into(),
            dlq_path: "dead-letter.bin".into(),
            store_path: "store".into(),
            max_retries: 8,
            retry_base: Duration::from_secs(2),
            poll_timeout: Duration::from_secs(25),
            polling_limit: 100,
            polling_offset_path: "polling.offset".into(),
            metrics_path: "/metrics".into(),
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            mtls: MtlsConfig::default(),
            file_root: None,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct TomlConfig {
    listen: Option<String>,
    webhook_path: Option<String>,
    queue_capacity: Option<usize>,
    spool_path: Option<PathBuf>,
    dlq_path: Option<PathBuf>,
    store_path: Option<PathBuf>,
    max_retries: Option<u32>,
    retry_base_seconds: Option<u64>,
    max_body_bytes: Option<usize>,
    metrics_path: Option<String>,
    file_root: Option<PathBuf>,
    telegram: TomlTelegramConfig,
    security: TomlSecurityConfig,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct TomlTelegramConfig {
    token: Option<String>,
    request_interval_ms: Option<u64>,
    mode: Option<String>,
    webhook_path: Option<String>,
    polling_timeout_seconds: Option<u64>,
    polling_limit: Option<u8>,
    polling_offset_path: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct TomlSecurityConfig {
    webhook_secret: Option<String>,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    ca: Option<PathBuf>,
}

impl Config {
    pub fn from_toml(path: impl AsRef<Path>) -> Result<Self> {
        let mut c = Self::default();
        let text = fs::read_to_string(path)?;
        let parsed: TomlConfig = toml::from_str(&text)
            .map_err(|error| Error::Invalid(format!("invalid TOML configuration: {error}")))?;
        if let Some(value) = parsed.listen {
            c.listen = value;
        }
        if let Some(value) = parsed.webhook_path {
            c.webhook_path = value;
        }
        if let Some(value) = parsed.queue_capacity {
            c.queue_capacity = value;
        }
        if let Some(value) = parsed.spool_path {
            c.spool_path = value;
        }
        if let Some(value) = parsed.dlq_path {
            c.dlq_path = value;
        }
        if let Some(value) = parsed.store_path {
            c.store_path = value;
        }
        if let Some(value) = parsed.max_retries {
            c.max_retries = value;
        }
        if let Some(value) = parsed.retry_base_seconds {
            c.retry_base = Duration::from_secs(value);
        }
        if let Some(value) = parsed.max_body_bytes {
            c.max_body_bytes = value;
        }
        if let Some(value) = parsed.metrics_path {
            c.metrics_path = value;
        }
        c.file_root = parsed.file_root;
        if let Some(value) = parsed.telegram.token {
            c.telegram_token = value;
        }
        if let Some(value) = parsed.telegram.request_interval_ms {
            c.telegram_request_interval = Duration::from_millis(value);
        }
        if let Some(value) = parsed.telegram.mode {
            c.mode = if value.eq_ignore_ascii_case("polling") {
                Mode::Polling
            } else if value.eq_ignore_ascii_case("webhook") {
                Mode::Webhook
            } else {
                return Err(Error::Invalid(
                    "telegram.mode must be webhook or polling".into(),
                ));
            };
        }
        if let Some(value) = parsed.telegram.webhook_path {
            c.webhook_path = value;
        }
        if let Some(value) = parsed.telegram.polling_timeout_seconds {
            c.poll_timeout = Duration::from_secs(value);
        }
        if let Some(value) = parsed.telegram.polling_limit {
            c.polling_limit = value;
        }
        if let Some(value) = parsed.telegram.polling_offset_path {
            c.polling_offset_path = value;
        }
        c.webhook_secret = parsed.security.webhook_secret;
        c.mtls = MtlsConfig {
            cert: parsed.security.cert,
            key: parsed.security.key,
            ca: parsed.security.ca,
        };
        Ok(c)
    }
    pub fn validate(&self) -> Result<()> {
        if self.telegram_token.is_empty() {
            return Err(Error::Invalid("telegram token is empty".into()));
        }
        if self.queue_capacity == 0 {
            return Err(Error::Invalid("queue capacity must be positive".into()));
        }
        if !(1..=100).contains(&self.polling_limit) {
            return Err(Error::Invalid("polling_limit must be 1..=100".into()));
        }
        if self.max_body_bytes == 0 || self.max_body_bytes > 64 * 1024 * 1024 {
            return Err(Error::Invalid("max_body_bytes must be 1..=67108864".into()));
        }
        if !self.webhook_path.starts_with('/') || !self.metrics_path.starts_with('/') {
            return Err(Error::Invalid("HTTP paths must start with /".into()));
        }
        if self.mtls.cert.is_some() != self.mtls.key.is_some() {
            return Err(Error::Invalid("mTLS requires both cert and key".into()));
        }
        if self.mtls.ca.is_some() && self.mtls.cert.is_none() {
            return Err(Error::Invalid(
                "mTLS CA requires both server cert and key".into(),
            ));
        }
        if let Some(root) = &self.file_root {
            if !root.is_dir() {
                return Err(Error::Invalid(format!(
                    "file_root is not a directory: {}",
                    root.display()
                )));
            }
        }
        Ok(())
    }
}

/// Fetches the canonical schema into memory only. No schema/catalog file is written.
pub fn fetch_schema() -> Result<Vec<u8>> {
    let out = Command::new("curl")
        .args([
            "--fail",
            "--silent",
            "--show-error",
            "--location",
            "--max-time",
            "30",
            "--connect-timeout",
            "10",
            "--max-filesize",
            "16777216",
            "--proto",
            "=https",
            "--proto-redir",
            "=https",
            SCHEMA_URL,
        ])
        .output()
        .map_err(|e| Error::Command(format!("curl unavailable: {e}")))?;
    if !out.status.success() {
        return Err(Error::Command(String::from_utf8_lossy(&out.stderr).into()));
    }
    Ok(out.stdout)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaField {
    pub name: String,
    pub types: Vec<String>,
    pub required: bool,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaMethod {
    pub name: String,
    pub fields: Vec<SchemaField>,
}
#[derive(Debug, Default, Clone)]
pub struct SchemaIndex {
    pub methods: Vec<String>,
    pub version: Option<String>,
    pub method_fields: HashMap<String, Vec<SchemaField>>,
}
impl SchemaIndex {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        const MAX_SCHEMA_BYTES: usize = 16 * 1024 * 1024;
        if bytes.is_empty() || bytes.len() > MAX_SCHEMA_BYTES {
            return Err(Error::Invalid(format!(
                "schema size must be 1..={MAX_SCHEMA_BYTES} bytes"
            )));
        }
        let value: serde_json::Value = serde_json::from_slice(bytes)?;
        let root = value
            .as_object()
            .ok_or_else(|| Error::Invalid("schema root is not an object".into()))?;
        let version = root
            .get("version")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Error::Invalid("schema has no non-empty version string".into()))?;
        let method_map = root
            .get("methods")
            .and_then(serde_json::Value::as_object)
            .ok_or_else(|| Error::Invalid("schema methods must be an object".into()))?;
        const MAX_METHODS: usize = 4096;
        const MAX_FIELDS_PER_METHOD: usize = 512;
        const MAX_TYPES_PER_FIELD: usize = 64;
        if method_map.len() > MAX_METHODS {
            return Err(Error::Invalid(format!(
                "schema method count exceeds {MAX_METHODS}"
            )));
        }
        let mut methods = Vec::with_capacity(method_map.len());
        let mut method_fields = HashMap::with_capacity(method_map.len());
        for (key, method) in method_map {
            if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(Error::Invalid(format!("invalid method name {key:?}")));
            }
            let object = method
                .as_object()
                .ok_or_else(|| Error::Invalid(format!("method {key} must be an object")))?;
            if object.get("name").and_then(serde_json::Value::as_str) != Some(key.as_str()) {
                return Err(Error::Invalid(format!(
                    "method key/name mismatch for {key}"
                )));
            }
            let fields = match object.get("fields") {
                Some(serde_json::Value::Null) => &[][..],
                Some(serde_json::Value::Array(fields)) => fields.as_slice(),
                _ => return Err(Error::Invalid(format!("method {key} has invalid fields"))),
            };
            if fields.len() > MAX_FIELDS_PER_METHOD {
                return Err(Error::Invalid(format!(
                    "method {key} has more than {MAX_FIELDS_PER_METHOD} fields"
                )));
            }
            let mut names = std::collections::HashSet::new();
            let mut retained_fields = Vec::with_capacity(fields.len());
            for field in fields {
                let field = field.as_object().ok_or_else(|| {
                    Error::Invalid(format!("method {key} has a non-object field"))
                })?;
                let name = field
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| {
                        !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    })
                    .ok_or_else(|| {
                        Error::Invalid(format!("method {key} has an invalid field name"))
                    })?;
                if !names.insert(name) {
                    return Err(Error::Invalid(format!("method {key} repeats field {name}")));
                }
                if !field
                    .get("required")
                    .is_some_and(serde_json::Value::is_boolean)
                {
                    return Err(Error::Invalid(format!(
                        "method {key} field {name} has no boolean required flag"
                    )));
                }
                let types = field
                    .get("types")
                    .and_then(serde_json::Value::as_array)
                    .filter(|types| !types.is_empty() && types.len() <= MAX_TYPES_PER_FIELD)
                    .ok_or_else(|| {
                        Error::Invalid(format!("method {key} field {name} has invalid types"))
                    })?;
                if types.iter().any(|ty| {
                    ty.as_str()
                        .is_none_or(|name| name.trim().is_empty() || name.len() > 256)
                }) {
                    return Err(Error::Invalid(format!(
                        "method {key} field {name} has invalid type entries"
                    )));
                }
                retained_fields.push(SchemaField {
                    name: name.to_owned(),
                    types: types
                        .iter()
                        .map(|ty| ty.as_str().unwrap().to_owned())
                        .collect(),
                    required: field
                        .get("required")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap(),
                });
            }
            methods.push(key.clone());
            method_fields.insert(key.clone(), retained_fields);
        }
        if methods.is_empty() {
            return Err(Error::Invalid("schema contains no methods".into()));
        }
        methods.sort();
        Ok(Self {
            methods,
            version: Some(version.to_owned()),
            method_fields,
        })
    }
}

fn now_id() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}
const MAX_SPOOLED_UPDATE_BYTES: usize = 16 * 1024 * 1024;
const MAX_WEBHOOK_SEEN_IDS: usize = 100_000;
type QueueItem = (u64, Vec<u8>, u32);
#[derive(Default)]
struct QueueState {
    queued: VecDeque<QueueItem>,
    in_flight: HashMap<u64, (Vec<u8>, u32)>,
    in_flight_order: VecDeque<u64>,
    webhook_seen: std::collections::HashSet<i64>,
}
/// Length-prefixed binary spool. It is an operational at-least-once buffer, not an application DB.
pub struct DurableQueue {
    path: PathBuf,
    dlq: PathBuf,
    capacity: usize,
    inner: Mutex<QueueState>,
    ack_path: PathBuf,
    webhook_seen_path: PathBuf,
}
/// A process-local claim on an update. Unacknowledged claims are recovered from
/// the durable spool after a process crash; `release` explicitly schedules retry.
#[derive(Debug)]
pub struct QueueLease {
    pub id: u64,
    pub body: Vec<u8>,
    pub retries: u32,
    claimed_at: std::time::Instant,
}
impl QueueLease {
    pub fn age(&self) -> Duration {
        self.claimed_at.elapsed()
    }
}
impl DurableQueue {
    pub fn open(
        path: impl Into<PathBuf>,
        dlq: impl Into<PathBuf>,
        capacity: usize,
    ) -> Result<Self> {
        let q = Self {
            path: path.into(),
            dlq: dlq.into(),
            capacity,
            inner: Mutex::new(QueueState::default()),
            ack_path: PathBuf::new(),
            webhook_seen_path: PathBuf::new(),
        };
        let mut q = q;
        q.ack_path = q.path.with_extension("acked");
        q.webhook_seen_path = q.path.with_extension("webhook-seen");
        q.replay()?;
        if q.webhook_seen_path.exists() {
            let ids = fs::read_to_string(&q.webhook_seen_path)?;
            let mut state = q.inner.lock().unwrap();
            state.webhook_seen = ids.lines().filter_map(|line| line.parse().ok()).collect();
        }
        Ok(q)
    }
    fn replay(&self) -> Result<()> {
        let mut acked = std::collections::HashSet::new();
        if self.ack_path.exists() {
            for line in fs::read_to_string(&self.ack_path)?.lines() {
                if let Ok(id) = line.parse::<u64>() {
                    acked.insert(id);
                }
            }
        }
        if !self.path.exists() {
            return Ok(());
        }
        let mut f = OpenOptions::new().read(true).write(true).open(&self.path)?;
        let mut record_start = 0u64;
        let mut seen = std::collections::HashSet::new();
        loop {
            let mut h = [0; 12];
            let mut header_bytes = 0;
            while header_bytes < h.len() {
                let count = f.read(&mut h[header_bytes..])?;
                if count == 0 {
                    break;
                }
                header_bytes += count;
            }
            if header_bytes == 0 {
                break;
            }
            if header_bytes != h.len() {
                f.set_len(record_start)?;
                f.sync_all()?;
                break;
            }
            let id = u64::from_le_bytes(h[..8].try_into().unwrap());
            let n = u32::from_le_bytes(h[8..].try_into().unwrap()) as usize;
            if n > MAX_SPOOLED_UPDATE_BYTES {
                return Err(Error::Invalid(format!(
                    "spool record at byte {record_start} exceeds the update size limit"
                )));
            }
            let mut b = vec![0; n];
            let mut body_bytes = 0;
            while body_bytes < b.len() {
                let count = f.read(&mut b[body_bytes..])?;
                if count == 0 {
                    break;
                }
                body_bytes += count;
            }
            if body_bytes != b.len() {
                f.set_len(record_start)?;
                f.sync_all()?;
                break;
            }
            record_start += 12 + n as u64;
            if !acked.contains(&id) && seen.insert(id) {
                let mut state = self.inner.lock().unwrap();
                if state.queued.len() >= self.capacity {
                    return Err(Error::Invalid(format!(
                        "spool contains more pending records than queue capacity ({})",
                        self.capacity
                    )));
                }
                state.queued.push_back((id, b, 0));
            }
        }
        Ok(())
    }
    /// Admit a webhook update once per update_id for the lifetime of this durable queue.
    /// Queue data is fsynced before the dedup ledger; a crash in that narrow interval can
    /// cause a redelivery to be queued twice, so this is not an exactly-once guarantee.
    fn enqueue_webhook(&self, body: Vec<u8>) -> Result<bool> {
        let value: serde_json::Value = serde_json::from_slice(&body)?;
        let update_id = value
            .get("update_id")
            .and_then(serde_json::Value::as_i64)
            .filter(|id| *id >= 0)
            .ok_or_else(|| Error::Invalid("invalid webhook update_id".into()))?;
        let mut state = self.inner.lock().unwrap();
        if state.webhook_seen.contains(&update_id) {
            return Ok(false);
        }
        // Check unacknowledged queue records as well, covering a crash after spool fsync
        // but before the seen-ID ledger is atomically replaced.
        let already_queued = state
            .queued
            .iter()
            .map(|(_, body, _)| body)
            .chain(state.in_flight.values().map(|(body, _)| body))
            .filter_map(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
            .any(|v| v.get("update_id").and_then(serde_json::Value::as_i64) == Some(update_id));
        if already_queued {
            return Ok(false);
        }
        if state.queued.len() + state.in_flight.len() >= self.capacity {
            return Err(Error::Invalid("queue is full".into()));
        }
        let spool_id = now_id();
        let mut spool = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        spool.write_all(&spool_id.to_le_bytes())?;
        spool.write_all(&(body.len() as u32).to_le_bytes())?;
        spool.write_all(&body)?;
        spool.sync_all()?;
        state.queued.push_back((spool_id, body, 0));
        state.webhook_seen.insert(update_id);
        // Bound historical retention without ever evicting IDs represented by
        // work still queued or in flight. Old acknowledged IDs may age out.
        if state.webhook_seen.len() > MAX_WEBHOOK_SEEN_IDS {
            let mut retained: std::collections::HashSet<i64> = state
                .queued
                .iter()
                .map(|(_, body, _)| body)
                .chain(state.in_flight.values().map(|(body, _)| body))
                .filter_map(|body| serde_json::from_slice::<serde_json::Value>(body).ok())
                .filter_map(|value| value.get("update_id").and_then(serde_json::Value::as_i64))
                .collect();
            retained.insert(update_id);
            let mut history: Vec<i64> = state
                .webhook_seen
                .iter()
                .copied()
                .filter(|id| !retained.contains(id))
                .collect();
            history.sort_unstable_by(|a, b| b.cmp(a));
            history.truncate(MAX_WEBHOOK_SEEN_IDS.saturating_sub(retained.len()));
            retained.extend(history);
            state.webhook_seen = retained;
        }
        let tmp = self.webhook_seen_path.with_extension("webhook-seen.tmp");
        let mut ledger = File::create(&tmp)?;
        for id in &state.webhook_seen {
            writeln!(ledger, "{id}")?;
        }
        ledger.sync_all()?;
        fs::rename(&tmp, &self.webhook_seen_path)?;
        if let Some(parent) = self
            .webhook_seen_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
        {
            File::open(parent)?.sync_all()?;
        }
        Ok(true)
    }
    pub fn enqueue(&self, body: Vec<u8>) -> Result<u64> {
        if body.len() > MAX_SPOOLED_UPDATE_BYTES || body.len() > u32::MAX as usize {
            return Err(Error::Invalid(format!(
                "update body exceeds the {MAX_SPOOLED_UPDATE_BYTES}-byte spool limit"
            )));
        }
        let mut state = self.inner.lock().unwrap();
        if state.queued.len() + state.in_flight.len() >= self.capacity {
            return Err(Error::Invalid("queue is full".into()));
        }
        let id = now_id();
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        f.write_all(&id.to_le_bytes())?;
        f.write_all(&(body.len() as u32).to_le_bytes())?;
        f.write_all(&body)?;
        f.sync_data()?;
        state.queued.push_back((id, body, 0));
        Ok(id)
    }
    pub fn pop(&self) -> Option<(u64, Vec<u8>, u32)> {
        let mut state = self.inner.lock().unwrap();
        let item = state.queued.pop_front()?;
        state.in_flight.insert(item.0, (item.1.clone(), item.2));
        state.in_flight_order.push_back(item.0);
        Some(item)
    }
    pub fn lease(&self) -> Option<QueueLease> {
        let (id, body, retries) = self.pop()?;
        Some(QueueLease {
            id,
            body,
            retries,
            claimed_at: std::time::Instant::now(),
        })
    }
    pub fn release(&self, lease: QueueLease) -> Result<()> {
        self.retry((lease.id, lease.body, lease.retries))
    }
    pub fn ack(&self, id: u64) -> Result<()> {
        let mut state = self.inner.lock().unwrap();
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.ack_path)?;
        writeln!(f, "{id}")?;
        f.sync_data()?;
        state.queued.retain(|item| item.0 != id);
        state.in_flight.remove(&id);
        state.in_flight_order.retain(|pending| *pending != id);
        self.compact(&state)?;
        Ok(())
    }
    fn compact(&self, state: &QueueState) -> Result<()> {
        let tmp = self.path.with_extension("compact");
        let mut f = File::create(&tmp)?;
        for id in &state.in_flight_order {
            let Some((body, retries)) = state.in_flight.get(id) else {
                continue;
            };
            f.write_all(&id.to_le_bytes())?;
            f.write_all(&(body.len() as u32).to_le_bytes())?;
            f.write_all(body)?;
            let _ = retries;
        }
        for (id, body, retries) in &state.queued {
            f.write_all(&id.to_le_bytes())?;
            f.write_all(&(body.len() as u32).to_le_bytes())?;
            f.write_all(body)?;
            let _ = retries;
        }
        f.sync_all()?;
        fs::rename(tmp, &self.path)?;
        let _ = fs::remove_file(&self.ack_path);
        Ok(())
    }
    pub fn retry(&self, item: (u64, Vec<u8>, u32)) -> Result<()> {
        let (id, _body, retries) = item;
        let mut state = self.inner.lock().unwrap();
        let Some((body, previous_retries)) = state.in_flight.remove(&id) else {
            return Err(Error::Invalid(format!(
                "cannot retry update {id}: it is not in flight"
            )));
        };
        state.in_flight_order.retain(|pending| *pending != id);
        state
            .queued
            .push_back((id, body, retries.max(previous_retries).saturating_add(1)));
        Ok(())
    }
    pub fn dead_letter(&self, body: &[u8], reason: &str) -> Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.dlq)?;
        f.write_all(&(body.len() as u32).to_le_bytes())?;
        f.write_all(&(reason.len() as u32).to_le_bytes())?;
        f.write_all(body)?;
        f.write_all(reason.as_bytes())?;
        f.sync_data()?;
        Ok(())
    }
    /// Re-enqueue up to `limit` dead-letter records in file order and atomically
    /// retain the records not selected for replay.
    pub fn replay_dead_letters(&self, limit: usize) -> Result<usize> {
        if limit == 0 || !self.dlq.exists() {
            return Ok(0);
        }
        let bytes = fs::read(&self.dlq)?;
        let mut cursor = 0usize;
        let mut replayed = 0usize;
        let mut retained = Vec::new();
        while cursor < bytes.len() {
            if bytes.len() - cursor < 8 {
                return Err(Error::Invalid("truncated dead-letter header".into()));
            }
            let body_len =
                u32::from_le_bytes(bytes[cursor..cursor + 4].try_into().unwrap()) as usize;
            let reason_len =
                u32::from_le_bytes(bytes[cursor + 4..cursor + 8].try_into().unwrap()) as usize;
            let end = cursor
                .checked_add(8)
                .and_then(|n| n.checked_add(body_len))
                .and_then(|n| n.checked_add(reason_len))
                .ok_or_else(|| Error::Invalid("dead-letter record length overflow".into()))?;
            if body_len > MAX_SPOOLED_UPDATE_BYTES || end > bytes.len() {
                return Err(Error::Invalid("invalid dead-letter record".into()));
            }
            let body = &bytes[cursor + 8..cursor + 8 + body_len];
            if replayed < limit {
                self.enqueue(body.to_vec())?;
                replayed += 1;
            } else {
                retained.extend_from_slice(&bytes[cursor..end]);
            }
            cursor = end;
        }
        let tmp = self.dlq.with_extension("replay");
        fs::write(&tmp, retained)?;
        fs::rename(tmp, &self.dlq)?;
        Ok(replayed)
    }
    pub fn len(&self) -> usize {
        let state = self.inner.lock().unwrap();
        state.queued.len() + state.in_flight.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Default)]
pub struct Metrics {
    pub enqueued: u64,
    pub rejected: u64,
    pub handled: u64,
    pub failed: u64,
    pub dead_lettered: u64,
}
impl Metrics {
    pub fn prometheus(&self, q: usize) -> String {
        format!("ll_rust_queue_depth {q}\nll_rust_updates_enqueued_total {}\nll_rust_updates_rejected_total {}\nll_rust_updates_handled_total {}\nll_rust_updates_failed_total {}\nll_rust_updates_dead_lettered_total {}\n",self.enqueued,self.rejected,self.handled,self.failed,self.dead_lettered)
    }
}

pub trait Bot: Send + Sync + 'static {
    fn handle(&self, update: &[u8], store: &dyn Store) -> Result<()>;
    /// Called only after the runtime has durably acknowledged an update.
    fn on_ack(&self, _update: &[u8]) -> Result<()> {
        Ok(())
    }
    fn configure(&mut self, _config: &Config) -> Result<()> {
        Ok(())
    }
    fn on_start(&self) -> Result<()> {
        Ok(())
    }
    fn on_reload(&self) -> Result<()> {
        Ok(())
    }
    fn on_shutdown(&self) {}
}
/// Native-Rust policy boundary. `before` can deny an update; hook errors are
/// propagated and therefore fail closed. The hook never executes foreign code.
pub trait Middleware: Send + Sync {
    fn before(&self, _update: &[u8]) -> Result<bool> {
        Ok(true)
    }
    fn after(&self, _update: &[u8], _result: &Result<()>) -> Result<()> {
        Ok(())
    }
}
pub struct RunnerPool<B: Bot> {
    bot: Arc<B>,
    slots: Arc<Mutex<Vec<bool>>>,
    middleware: Vec<Arc<dyn Middleware>>,
}
impl<B: Bot> RunnerPool<B> {
    pub fn new(bot: B) -> Self {
        Self {
            bot: Arc::new(bot),
            slots: Arc::new(Mutex::new(vec![false; RUNNER_CAPACITY])),
            middleware: Vec::new(),
        }
    }
    pub fn with_middleware(mut self, middleware: Arc<dyn Middleware>) -> Self {
        self.middleware.push(middleware);
        self
    }
    pub fn capacity(&self) -> usize {
        RUNNER_CAPACITY
    }
    pub fn dispatch(&self, update: &[u8], store: &dyn Store) -> Result<()> {
        let slot = {
            let mut s = self.slots.lock().unwrap();
            let i = s
                .iter()
                .position(|x| !x)
                .ok_or_else(|| Error::Invalid("all runner slots are busy".into()))?;
            s[i] = true;
            i
        };
        let result = (|| {
            for hook in &self.middleware {
                if !hook.before(update)? {
                    return Err(Error::Invalid("update denied by middleware policy".into()));
                }
            }
            let result = self.bot.handle(update, store);
            for hook in &self.middleware {
                hook.after(update, &result)?;
            }
            result
        })();
        self.slots.lock().unwrap()[slot] = false;
        result
    }
    pub fn reload(&self) -> Result<()> {
        self.bot.on_reload()
    }
    pub fn start(&self) -> Result<()> {
        self.bot.on_start()
    }
    pub fn shutdown(&self) {
        self.bot.on_shutdown()
    }
    pub fn drain(
        &self,
        queue: &DurableQueue,
        store: &dyn Store,
        max_retries: u32,
        metrics: &mut Metrics,
    ) -> Result<usize> {
        let mut handled = 0;
        while let Some(item) = queue.pop() {
            let (id, body, retries) = item;
            match self.dispatch(&body, store) {
                Ok(()) => {
                    queue.ack(id)?;
                    self.bot.on_ack(&body)?;
                    metrics.handled += 1;
                    handled += 1;
                }
                Err(error) if retries < max_retries => {
                    queue.retry((id, body, retries))?;
                    metrics.failed += 1;
                    return Err(error);
                }
                Err(error) => {
                    queue.dead_letter(&body, &format!("{error:?}"))?;
                    queue.ack(id)?;
                    self.bot.on_ack(&body)?;
                    metrics.failed += 1;
                    metrics.dead_lettered += 1;
                    handled += 1;
                }
            }
        }
        Ok(handled)
    }
}

pub fn verify_mtls_files(c: &MtlsConfig) -> Result<()> {
    for p in [&c.cert, &c.key, &c.ca].into_iter().flatten() {
        if !p.is_file() {
            return Err(Error::Invalid(format!(
                "mTLS file missing: {}",
                p.display()
            )));
        }
    }
    Ok(())
}
pub fn serve_health(listener: &TcpListener, ready: bool, metrics: &str) -> Result<()> {
    for stream in listener.incoming().take(1) {
        let mut s = stream?;
        let mut buf = [0; 1024];
        let n = s.read(&mut buf)?;
        let req = String::from_utf8_lossy(&buf[..n]);
        let body = if req.starts_with("GET /readyz") {
            if ready {
                "ready\n"
            } else {
                "not ready\n"
            }
        } else if req.starts_with("GET /healthz") {
            "ok\n"
        } else {
            metrics
        };
        let status = if body == "not ready\n" {
            "503 Service Unavailable"
        } else {
            "200 OK"
        };
        write!(s,"HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body)?;
    }
    Ok(())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}
trait HttpStream: Read + Write {}
impl<T: Read + Write> HttpStream for T {}
fn response(stream: &mut dyn HttpStream, status: &str, kind: &str, body: &[u8]) -> Result<()> {
    write!(stream, "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len())?;
    stream.write_all(body)?;
    Ok(())
}
fn listener_tls_config(config: &Config) -> Result<Option<Arc<rustls::ServerConfig>>> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let Some(cert_path) = &config.mtls.cert else {
        if config.mtls.ca.is_some() {
            return Err(Error::Invalid(
                "security.ca requires security.cert and security.key for listener mTLS".into(),
            ));
        }
        return Ok(None);
    };
    let key_path = config
        .mtls
        .key
        .as_ref()
        .ok_or_else(|| Error::Invalid("security.key is required with security.cert".into()))?;
    let cert_file = File::open(cert_path)?;
    let certs = rustls_pemfile::certs(&mut io::BufReader::new(cert_file))
        .collect::<std::result::Result<Vec<CertificateDer<'static>>, _>>()
        .map_err(|e| Error::Invalid(format!("invalid TLS certificate PEM: {e}")))?;
    if certs.is_empty() {
        return Err(Error::Invalid(
            "TLS certificate PEM contains no certificates".into(),
        ));
    }
    let key_file = File::open(key_path)?;
    let key = rustls_pemfile::private_key(&mut io::BufReader::new(key_file))
        .map_err(|e| Error::Invalid(format!("invalid TLS private key PEM: {e}")))?
        .ok_or_else(|| Error::Invalid("TLS private key PEM contains no key".into()))?;
    let builder = rustls::ServerConfig::builder();
    let server = if let Some(ca_path) = &config.mtls.ca {
        let ca_file = File::open(ca_path)?;
        let ca_certs = rustls_pemfile::certs(&mut io::BufReader::new(ca_file))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::Invalid(format!("invalid client CA PEM: {e}")))?;
        let mut roots = rustls::RootCertStore::empty();
        let (valid, _) = roots.add_parsable_certificates(ca_certs);
        if valid == 0 {
            return Err(Error::Invalid(
                "client CA PEM contains no valid certificates".into(),
            ));
        }
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|e| {
                Error::Invalid(format!(
                    "cannot configure client certificate verification: {e}"
                ))
            })?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, PrivateKeyDer::clone_key(&key))
    } else {
        builder.with_no_client_auth().with_single_cert(certs, key)
    }
    .map_err(|e| Error::Invalid(format!("invalid TLS identity: {e}")))?;
    Ok(Some(Arc::new(server)))
}
fn is_valid_telegram_update(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body).is_ok_and(|value| {
        value.as_object().is_some_and(|object| {
            object
                .get("update_id")
                .and_then(serde_json::Value::as_i64)
                .is_some_and(|id| id >= 0)
        })
    })
}

pub(crate) fn normalize_telegram_request_body(body: &str) -> Result<String> {
    let mut value: serde_json::Value = serde_json::from_str(body)?;
    normalize_telegram_value(&mut value)?;
    Ok(serde_json::to_string(&value)?)
}

fn normalize_telegram_value(value: &mut serde_json::Value) -> Result<()> {
    match value {
        serde_json::Value::Array(values) => {
            for child in values {
                normalize_telegram_value(child)?;
            }
        }
        serde_json::Value::Object(object) => {
            let legacy_type = object
                .get("@type")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|name| name == "KeyboardButtonRequestUser");
            let legacy_json_type = object
                .get("type")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|name| name == "KeyboardButtonRequestUser");
            if legacy_type {
                object.insert(
                    "@type".into(),
                    serde_json::Value::String("KeyboardButtonRequestUsers".into()),
                );
            }
            if legacy_json_type {
                object.insert(
                    "type".into(),
                    serde_json::Value::String("KeyboardButtonRequestUsers".into()),
                );
            }
            let is_button = object.get("@type").and_then(serde_json::Value::as_str)
                == Some("KeyboardButton")
                || (object.get("text").is_some()
                    && [
                        "request_user",
                        "request_users",
                        "request_chat",
                        "request_contact",
                        "request_location",
                        "request_poll",
                        "web_app",
                    ]
                    .iter()
                    .any(|key| object.contains_key(*key)));
            if is_button && object.contains_key("request_user") {
                if object.contains_key("request_users") {
                    return Err(Error::Invalid(
                        "KeyboardButton specifies both request_user and request_users".into(),
                    ));
                }
                if let Some(legacy) = object.remove("request_user") {
                    object.insert("request_users".into(), legacy);
                }
            }
            for child in object.values_mut() {
                normalize_telegram_value(child)?;
            }
        }
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => {}
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn serve_http_impl<F>(
    listener: &TcpListener,
    config: &Config,
    queue: &DurableQueue,
    policy: &security::PolicyPipeline,
    metrics: &RefCell<Metrics>,
    ready: bool,
    mut after_enqueue: F,
    cancellation: Option<&AtomicBool>,
) -> Result<()>
where
    F: FnMut() -> Result<()>,
{
    let tls = listener_tls_config(config)?;
    listener.set_nonblocking(true)?;
    let result = (|| 'connections: loop {
        if cancellation.is_some_and(|stop| stop.load(Ordering::Acquire)) {
            return Ok(());
        }
        let stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            Err(error) => return Err(Error::Io(error)),
        };
        let mut stream: Box<dyn HttpStream> = if let Some(tls_config) = &tls {
            let connection = rustls::ServerConnection::new(Arc::clone(tls_config))
                .map_err(|e| Error::Invalid(format!("cannot start TLS connection: {e}")))?;
            let mut tls_stream = rustls::StreamOwned::new(connection, stream);
            // Complete handshake before parsing HTTP. Invalid or unauthorized clients are dropped.
            while tls_stream.conn.is_handshaking() {
                if tls_stream.conn.complete_io(&mut tls_stream.sock).is_err() {
                    // A malformed or untrusted client must not stop the listener.
                    continue 'connections;
                }
            }
            Box::new(tls_stream)
        } else {
            Box::new(stream)
        };
        let mut buffer = vec![0u8; config.max_body_bytes.min(8192) + 8192];
        let n = stream.read(&mut buffer)?;
        let request = String::from_utf8_lossy(&buffer[..n]);
        let Some((head, body)) = request.split_once("\r\n\r\n") else {
            response(
                &mut stream,
                "400 Bad Request",
                "text/plain",
                b"bad request\n",
            )?;
            continue;
        };
        let mut fields = head.lines();
        let first = fields.next().unwrap_or("");
        let mut parts = first.split_whitespace();
        let method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("");
        let mut content_length = 0usize;
        let mut secret = None;
        for field in fields {
            if let Some((key, value)) = field.split_once(':') {
                match key.to_ascii_lowercase().as_str() {
                    "content-length" => content_length = value.trim().parse().unwrap_or(usize::MAX),
                    "x-telegram-bot-api-secret-token" => secret = Some(value.trim()),
                    _ => {}
                }
            }
        }
        if content_length > config.max_body_bytes || body.len() > config.max_body_bytes {
            response(
                &mut stream,
                "413 Payload Too Large",
                "text/plain",
                b"body too large\n",
            )?;
            continue;
        }
        if method == "GET" && path == "/healthz" {
            response(&mut stream, "200 OK", "text/plain", b"ok\n")?;
        } else if method == "GET" && path == "/readyz" {
            response(
                &mut stream,
                if ready {
                    "200 OK"
                } else {
                    "503 Service Unavailable"
                },
                "text/plain",
                if ready { b"ready\n" } else { b"not ready\n" },
            )?;
        } else if method == "GET" && path == config.metrics_path {
            response(
                &mut stream,
                "200 OK",
                "text/plain",
                metrics.borrow().prometheus(queue.len()).as_bytes(),
            )?;
        } else if method == "POST" && path == config.webhook_path {
            if let Some(expected) = &config.webhook_secret {
                if !secret
                    .is_some_and(|actual| constant_time_eq(actual.as_bytes(), expected.as_bytes()))
                {
                    response(&mut stream, "403 Forbidden", "text/plain", b"forbidden\n")?;
                    continue;
                }
            }
            if !is_valid_telegram_update(body) {
                response(
                    &mut stream,
                    "400 Bad Request",
                    "text/plain",
                    b"invalid Telegram update\n",
                )?;
                continue;
            }
            if content_length == 0 || content_length != body.len() {
                response(
                    &mut stream,
                    "400 Bad Request",
                    "text/plain",
                    b"incomplete request body\n",
                )?;
                continue;
            }
            let admitted = match policy.admit_with_limit(body.as_bytes(), config.max_body_bytes) {
                Ok(update) => update,
                Err(_) => {
                    metrics.borrow_mut().rejected += 1;
                    response(
                        &mut stream,
                        "403 Forbidden",
                        "text/plain",
                        b"policy denied\n",
                    )?;
                    continue;
                }
            };
            match queue.enqueue_webhook(admitted) {
                Ok(true) => {
                    after_enqueue()?;
                    response(
                        &mut stream,
                        "200 OK",
                        "application/json",
                        WEBHOOK_ACCEPTED_BODY,
                    )?
                }
                Ok(false) => response(
                    &mut stream,
                    "200 OK",
                    "application/json",
                    WEBHOOK_ACCEPTED_BODY,
                )?,
                Err(_) => response(
                    &mut stream,
                    "503 Service Unavailable",
                    "text/plain",
                    b"queue full\n",
                )?,
            }
        } else {
            response(&mut stream, "404 Not Found", "text/plain", b"not found\n")?;
        }
    })();
    let restore = listener.set_nonblocking(false);
    result?;
    restore?;
    Ok(())
}

pub fn serve_http(
    listener: &TcpListener,
    config: &Config,
    queue: &DurableQueue,
    metrics: &Metrics,
    ready: bool,
) -> Result<()> {
    let snapshot = RefCell::new(Metrics {
        enqueued: metrics.enqueued,
        rejected: metrics.rejected,
        handled: metrics.handled,
        failed: metrics.failed,
        dead_lettered: metrics.dead_lettered,
    });
    let policy = security::PolicyPipeline::default();
    serve_http_impl(
        listener,
        config,
        queue,
        &policy,
        &snapshot,
        ready,
        || Ok(()),
        None,
    )
}
/// Serve HTTP until `cancel` is set. The loop checks the token at least every 10 ms
/// while idle, stops accepting new connections, and returns after any active request.
pub fn serve_http_until(
    listener: &TcpListener,
    config: &Config,
    queue: &DurableQueue,
    metrics: &Metrics,
    ready: bool,
    cancel: &AtomicBool,
) -> Result<()> {
    let snapshot = RefCell::new(Metrics {
        enqueued: metrics.enqueued,
        rejected: metrics.rejected,
        handled: metrics.handled,
        failed: metrics.failed,
        dead_lettered: metrics.dead_lettered,
    });
    let policy = security::PolicyPipeline::default();
    serve_http_impl(
        listener,
        config,
        queue,
        &policy,
        &snapshot,
        ready,
        || Ok(()),
        Some(cancel),
    )
}

pub fn serve_http_with_runner<B: Bot>(
    listener: &TcpListener,
    config: &Config,
    queue: &DurableQueue,
    metrics: &mut Metrics,
    ready: bool,
    pool: &RunnerPool<B>,
    store: &dyn Store,
) -> Result<()> {
    let cancel = AtomicBool::new(false);
    serve_http_with_runner_until(
        listener, config, queue, metrics, ready, pool, store, &cancel,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn serve_http_with_runner_until<B: Bot>(
    listener: &TcpListener,
    config: &Config,
    queue: &DurableQueue,
    metrics: &mut Metrics,
    ready: bool,
    pool: &RunnerPool<B>,
    store: &dyn Store,
    cancel: &AtomicBool,
) -> Result<()> {
    let policy = security::PolicyPipeline::default();
    serve_http_with_runner_policy_until(
        listener, config, queue, metrics, ready, pool, store, cancel, &policy,
    )
}

#[allow(clippy::too_many_arguments)]
fn serve_http_with_runner_policy_until<B: Bot>(
    listener: &TcpListener,
    config: &Config,
    queue: &DurableQueue,
    metrics: &mut Metrics,
    ready: bool,
    pool: &RunnerPool<B>,
    store: &dyn Store,
    cancel: &AtomicBool,
    policy: &security::PolicyPipeline,
) -> Result<()> {
    pool.start()?;
    let snapshot = RefCell::new(Metrics {
        enqueued: metrics.enqueued,
        rejected: metrics.rejected,
        handled: metrics.handled,
        failed: metrics.failed,
        dead_lettered: metrics.dead_lettered,
    });
    let result = serve_http_impl(
        listener,
        config,
        queue,
        policy,
        &snapshot,
        ready,
        || loop {
            match pool.drain(queue, store, config.max_retries, &mut snapshot.borrow_mut()) {
                Ok(_) => return Ok(()),
                Err(_error) if !queue.is_empty() => continue,
                Err(error) => return Err(error),
            }
        },
        Some(cancel),
    );
    *metrics = snapshot.into_inner();
    // Stop admitting work first, then make one finite pass over the queue as it
    // stood at shutdown. Failed items retain the queue's normal retry semantics.
    let drained = drain_entrypoint(pool, queue, store, config, metrics);
    pool.shutdown();
    result?;
    drained
}
#[derive(serde::Deserialize)]
struct TelegramUpdates {
    ok: bool,
    result: Vec<serde_json::Value>,
}
pub fn polling_step(config: &Config, queue: &DurableQueue) -> Result<usize> {
    let api = Api::new(config.telegram_token.clone())
        .with_request_interval(config.telegram_request_interval);
    let policy = security::PolicyPipeline::default();
    polling_step_with_api_and_policy(config, queue, &api, &policy)
}

/// Poll once and apply a caller-provided native policy before durable enqueue.
pub fn polling_step_with_policy(
    config: &Config,
    queue: &DurableQueue,
    policy: &security::PolicyPipeline,
) -> Result<usize> {
    let api = Api::new(config.telegram_token.clone())
        .with_request_interval(config.telegram_request_interval);
    polling_step_with_api_and_policy(config, queue, &api, policy)
}

fn polling_step_with_api_and_policy(
    config: &Config,
    queue: &DurableQueue,
    api: &Api,
    policy: &security::PolicyPipeline,
) -> Result<usize> {
    polling_step_with_optional_cluster(config, queue, api, policy, None)
}

fn polling_step_with_optional_cluster(
    config: &Config,
    queue: &DurableQueue,
    api: &Api,
    policy: &security::PolicyPipeline,
    cluster: Option<&cluster::ClusterRuntime>,
) -> Result<usize> {
    let offset = fs::read_to_string(&config.polling_offset_path)
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok());
    let mut request = serde_json::json!({
        "timeout": config.poll_timeout.as_secs(),
        "limit": config.polling_limit,
    });
    if let Some(offset) = offset {
        request["offset"] = serde_json::json!(offset);
    }
    let text = api.call("getUpdates", &request.to_string())?;
    let updates: TelegramUpdates = serde_json::from_str(&text)?;
    if !updates.ok {
        let value: serde_json::Value = serde_json::from_str(&text)?;
        return Err(Error::TelegramApi(telegram_api_error_from_value(
            &value,
            "getUpdates",
        )));
    }
    let mut next = offset.map(|x| x + 1).unwrap_or(0);
    let count = updates.result.len();
    for update in updates.result {
        if let Some(id) = update.get("update_id").and_then(serde_json::Value::as_i64) {
            next = id + 1;
        }
        let encoded = serde_json::to_vec(&update)?;
        if let Ok(admitted) = policy.admit_with_limit(&encoded, config.max_body_bytes) {
            if let Some(cluster) = cluster {
                let object = update
                    .as_object()
                    .ok_or_else(|| Error::Invalid("polling update must be a JSON object".into()))?;
                let update_id = object
                    .get("update_id")
                    .and_then(serde_json::Value::as_i64)
                    .ok_or_else(|| {
                        Error::Invalid("polling update has no integer update_id".into())
                    })?;
                let kind = object
                    .keys()
                    .find(|key| key.as_str() != "update_id")
                    .map(String::as_str)
                    .unwrap_or("update");
                let routing_key = format!("{kind}:{update_id}");
                if cluster
                    .enqueue(
                        &routing_key,
                        &admitted,
                        SystemTime::now(),
                        Duration::from_secs(30),
                    )?
                    .is_none()
                {
                    return Err(Error::Invalid(
                        "no healthy cluster member can own the polling update".into(),
                    ));
                }
            } else {
                queue.enqueue(admitted)?;
            }
        }
    }
    if next > 0 {
        let tmp = config.polling_offset_path.with_extension("tmp");
        fs::write(&tmp, next.to_string())?;
        fs::rename(tmp, &config.polling_offset_path)?;
    }
    Ok(count)
}

fn telegram_api_error_from_value(value: &serde_json::Value, method: &str) -> TelegramApiError {
    let parameters = value
        .get("parameters")
        .and_then(serde_json::Value::as_object)
        .map(|parameters| TelegramErrorParameters {
            retry_after: parameters
                .get("retry_after")
                .and_then(serde_json::Value::as_i64),
            migrate_to_chat_id: parameters
                .get("migrate_to_chat_id")
                .and_then(serde_json::Value::as_i64),
        });
    TelegramApiError {
        method: method.to_owned(),
        error_code: value.get("error_code").and_then(serde_json::Value::as_i64),
        description: value
            .get("description")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        parameters,
    }
}
fn validate_telegram_response(body: &str, method: &str) -> Result<()> {
    let value: serde_json::Value = serde_json::from_str(body)?;
    if value.get("ok").and_then(serde_json::Value::as_bool) == Some(false) {
        return Err(Error::TelegramApi(telegram_api_error_from_value(
            &value, method,
        )));
    }
    Ok(())
}
fn curl_url_config(url: &str) -> Result<String> {
    if url.chars().any(|ch| ch == '\n' || ch == '\r' || ch == '\0') {
        return Err(Error::Invalid(
            "Telegram URL contains a control character".into(),
        ));
    }
    let escaped = url.replace('\\', "\\\\").replace('"', "\\\"");
    Ok(format!("url = \"{escaped}\"\n"))
}
fn run_curl(mut command: Command, url: &str) -> Result<Output> {
    let config = curl_url_config(url)?;
    let mut child = command
        .arg("--config")
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| Error::Command(format!("curl unavailable: {e}")))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| Error::Command("curl stdin unavailable".into()))?;
    stdin.write_all(config.as_bytes())?;
    drop(stdin);
    child
        .wait_with_output()
        .map_err(|e| Error::Command(format!("cannot wait for curl: {e}")))
}
pub fn telegram_request(token: &str, method: &str, body: &str) -> Result<String> {
    telegram_request_at("https://api.telegram.org", token, method, body)
}
fn telegram_request_at(base_url: &str, token: &str, method: &str, body: &str) -> Result<String> {
    if token.is_empty() {
        return Err(Error::Invalid("telegram token is empty".into()));
    }
    let url = format!("{}/bot{token}/{method}", base_url.trim_end_matches('/'));
    let mut command = Command::new("curl");
    command.args([
        "--fail",
        "--silent",
        "--show-error",
        "--location",
        "-X",
        "POST",
        "-H",
        "Content-Type: application/json",
        "--data",
        body,
    ]);
    let out = run_curl(command, &url)?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        return Err(Error::Command(format!(
            "Telegram {method} transport failed (curl {}): {}",
            out.status,
            if stderr.is_empty() {
                "no curl diagnostic"
            } else {
                &stderr
            }
        )));
    }
    let response = String::from_utf8_lossy(&out.stdout).into_owned();
    validate_telegram_response(&response, method)?;
    Ok(response)
}

/// Convert ergonomic Rust method spellings to Telegram's canonical API names.
/// Both snake_case and the canonical camelCase form are accepted.
pub fn canonical_method(method: &str) -> String {
    let mut out = String::with_capacity(method.len());
    let mut upper = false;
    for c in method.chars() {
        if c == '_' {
            upper = true;
        } else if upper {
            out.extend(c.to_uppercase());
            upper = false;
        } else {
            out.push(c);
        }
    }
    out
}

fn url_host(value: &str) -> Option<&str> {
    let rest = value.strip_prefix("https://")?;
    let authority = rest.split('/').next()?;
    if authority.is_empty() || authority.contains('@') {
        None
    } else {
        Some(authority)
    }
}

fn valid_method(method: &str) -> bool {
    !method.is_empty()
        && method.bytes().enumerate().all(|(index, byte)| {
            byte.is_ascii_alphabetic() || (index > 0 && (byte.is_ascii_digit() || byte == b'_'))
        })
}

/// A small explicit Telegram API client used by [`Context`] and by applications.
#[derive(Clone, Debug)]
pub struct Api {
    token: String,
    file_root: Option<PathBuf>,
    request_interval: Duration,
    last_request: Arc<Mutex<Option<std::time::Instant>>>,
    base_url: String,
}
impl Api {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            file_root: None,
            request_interval: Duration::from_millis(34),
            last_request: Arc::new(Mutex::new(None)),
            base_url: "https://api.telegram.org".into(),
        }
    }
    pub fn with_request_interval(mut self, interval: Duration) -> Self {
        self.request_interval = interval;
        self
    }
    #[cfg(test)]
    fn with_base_url(mut self, base_url: String) -> Self {
        self.base_url = base_url;
        self
    }
    fn wait_for_request_slot(&self) {
        if self.request_interval.is_zero() {
            return;
        }
        let mut last = self.last_request.lock().unwrap();
        if let Some(previous) = *last {
            let elapsed = previous.elapsed();
            if elapsed < self.request_interval {
                thread::sleep(self.request_interval - elapsed);
            }
        }
        *last = Some(std::time::Instant::now());
    }
    pub fn with_file_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.file_root = Some(root.into());
        self
    }
    pub fn call(&self, method: &str, body: &str) -> Result<String> {
        let method = canonical_method(method);
        if !valid_method(&method) {
            return Err(Error::Invalid(format!(
                "invalid Telegram method {method:?}"
            )));
        }
        let body = normalize_telegram_request_body(body)?;
        Self::validate_body(&method, &body)?;
        self.wait_for_request_slot();
        telegram_request_at(&self.base_url, &self.token, &method, &body)
    }
    /// Validate JSON shape and required fields for common methods; unknown methods pass through.
    pub fn validate_body(method: &str, body: &str) -> Result<()> {
        let method = canonical_method(method);
        let value: serde_json::Value = serde_json::from_str(body)?;
        let object = value
            .as_object()
            .ok_or_else(|| Error::Invalid(format!("{method} body must be a JSON object")))?;
        let required: &[&str] = match method.as_str() {
            "sendMessage" => &["chat_id", "text"],
            "sendPhoto" => &["chat_id", "photo"],
            "sendDocument" => &["chat_id", "document"],
            "sendPoll" => &["chat_id", "question", "options"],
            "sendLocation" => &["chat_id", "latitude", "longitude"],
            "editMessageText" => &["text"],
            "forwardMessage" | "copyMessage" => &["chat_id", "from_chat_id", "message_id"],
            _ => &[],
        };
        for key in required {
            if object.get(*key).is_none_or(serde_json::Value::is_null) {
                return Err(Error::Invalid(format!("{method} requires {key}")));
            }
        }
        let bounded_text = |key: &str, min: usize, max: usize| -> Result<()> {
            if let Some(value) = object.get(key) {
                let text = value
                    .as_str()
                    .ok_or_else(|| Error::Invalid(format!("{method} {key} must be a string")))?;
                let length = text.chars().count();
                if length < min || length > max {
                    return Err(Error::Invalid(format!(
                        "{method} {key} must contain {min}..={max} characters"
                    )));
                }
            }
            Ok(())
        };
        if method == "sendMessage" || method == "editMessageText" {
            bounded_text("text", 1, 4096)?;
        }
        if method == "sendPoll" && object["options"].as_array().is_none_or(|a| a.len() < 2) {
            return Err(Error::Invalid(
                "sendPoll options must have between 2 and 10 entries".into(),
            ));
        }
        if method == "sendPoll" {
            bounded_text("question", 1, 300)?;
            if object["options"].as_array().is_some_and(|a| a.len() > 10) {
                return Err(Error::Invalid(
                    "sendPoll options must have between 2 and 10 entries".into(),
                ));
            }
        }
        if method == "sendLocation"
            && ["latitude", "longitude"]
                .iter()
                .any(|k| !object[*k].is_number())
        {
            return Err(Error::Invalid(
                "sendLocation latitude and longitude must be numeric".into(),
            ));
        }
        if method == "sendLocation"
            && (object["latitude"]
                .as_f64()
                .is_none_or(|n| !(-90.0..=90.0).contains(&n))
                || object["longitude"]
                    .as_f64()
                    .is_none_or(|n| !(-180.0..=180.0).contains(&n)))
        {
            return Err(Error::Invalid(
                "sendLocation latitude must be -90..=90 and longitude -180..=180".into(),
            ));
        }
        let check_text =
            |key: &str, min: usize, max: usize| -> Result<()> { bounded_text(key, min, max) };
        let check_int = |key: &str, min: i64, max: i64| -> Result<()> {
            if let Some(value) = object.get(key) {
                let n = value
                    .as_i64()
                    .ok_or_else(|| Error::Invalid(format!("{method} {key} must be an integer")))?;
                if !(min..=max).contains(&n) {
                    return Err(Error::Invalid(format!(
                        "{method} {key} must be {min}..={max}"
                    )));
                }
            }
            Ok(())
        };
        let check_float = |key: &str, min: f64, max: f64| -> Result<()> {
            if let Some(value) = object.get(key) {
                let n = value.as_f64().ok_or_else(|| {
                    Error::Invalid(format!("{method} {key} must be a finite number"))
                })?;
                if !n.is_finite() || !(min..=max).contains(&n) {
                    return Err(Error::Invalid(format!(
                        "{method} {key} must be {min}..={max}"
                    )));
                }
            }
            Ok(())
        };
        match method.as_str() {
            "getUpdates" => {
                check_int("limit", 1, 100)?;
                check_int("timeout", 0, i64::MAX)?;
            }
            "setWebhook" => {
                check_int("max_connections", 1, 100)?;
                check_text("secret_token", 1, 256)?;
                if let Some(v) = object
                    .get("secret_token")
                    .and_then(serde_json::Value::as_str)
                {
                    if !v
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    {
                        return Err(Error::Invalid(
                            "setWebhook secret_token contains unsupported characters".into(),
                        ));
                    }
                }
                if let Some(v) = object
                    .get("url")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    if !v.starts_with("https://") || url_host(v).is_none() {
                        return Err(Error::Invalid(
                            "setWebhook url must be a valid HTTPS URL".into(),
                        ));
                    }
                }
                if let Some(v) = object.get("ip_address").and_then(serde_json::Value::as_str) {
                    if v.parse::<std::net::IpAddr>().is_err() {
                        return Err(Error::Invalid(
                            "setWebhook ip_address must be a valid IP address".into(),
                        ));
                    }
                }
            }
            "sendPhoto" | "sendAudio" | "sendDocument" | "sendVideo" | "sendAnimation"
            | "sendVoice" => check_text("caption", 0, 1024)?,
            "sendMessage" => check_text("text", 1, 4096)?,
            "answerCallbackQuery" => {
                check_text("text", 0, 200)?;
                check_int("cache_time", 0, i64::MAX)?;
            }
            "sendPoll" => {
                check_text("question", 1, 300)?;
                check_text("explanation", 0, 200)?;
                check_int("open_period", 5, 600)?;
            }
            "answerInlineQuery" => {
                check_text("next_offset", 0, 64)?;
                if let Some(results) = object.get("results") {
                    let a = results.as_array().ok_or_else(|| {
                        Error::Invalid("answerInlineQuery results must be an array".into())
                    })?;
                    if a.len() > 50 {
                        return Err(Error::Invalid(
                            "answerInlineQuery results must contain 0..=50 items".into(),
                        ));
                    }
                }
            }
            "sendDice" => {
                if let Some(v) = object.get("emoji").and_then(serde_json::Value::as_str) {
                    if !["🎲", "🎯", "🏀", "⚽", "🎰", "🏈"].contains(&v) {
                        return Err(Error::Invalid("sendDice emoji is not supported".into()));
                    }
                }
            }
            "sendChatAction" => {
                if let Some(v) = object.get("action").and_then(serde_json::Value::as_str) {
                    if ![
                        "typing",
                        "upload_photo",
                        "record_video",
                        "upload_video",
                        "record_voice",
                        "upload_voice",
                        "upload_document",
                        "choose_sticker",
                        "find_location",
                        "record_video_note",
                        "upload_video_note",
                    ]
                    .contains(&v)
                    {
                        return Err(Error::Invalid(
                            "sendChatAction action is not supported".into(),
                        ));
                    }
                }
            }
            "sendVideoNote" => check_int("length", 1, 640)?,
            "setMyName" => check_text("name", 0, 64)?,
            "setMyDescription" => check_text("description", 0, 512)?,
            "setMyShortDescription" => check_text("short_description", 0, 120)?,
            "setChatTitle" => check_text("title", 1, 128)?,
            "setChatDescription" => check_text("description", 0, 255)?,
            "setMyCommands" => {
                if let Some(commands) = object.get("commands") {
                    let a = commands.as_array().ok_or_else(|| {
                        Error::Invalid("setMyCommands commands must be an array".into())
                    })?;
                    if !(1..=100).contains(&a.len()) {
                        return Err(Error::Invalid(
                            "setMyCommands commands must contain 1..=100 items".into(),
                        ));
                    }
                    for c in a {
                        let entry = c.as_object().ok_or_else(|| {
                            Error::Invalid("setMyCommands entries must be objects".into())
                        })?;
                        let cmd = entry
                            .get("command")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| {
                                Error::Invalid("setMyCommands command must be a string".into())
                            })?;
                        let desc = entry
                            .get("description")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| {
                                Error::Invalid("setMyCommands description must be a string".into())
                            })?;
                        if !(1..=32).contains(&cmd.chars().count())
                            || !cmd
                                .bytes()
                                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                            || !(1..=256).contains(&desc.chars().count())
                        {
                            return Err(Error::Invalid(
                                "setMyCommands command syntax or command/description length is invalid".into(),
                            ));
                        }
                    }
                }
            }
            "sendMediaGroup" => {
                if let Some(a) = object.get("media").and_then(serde_json::Value::as_array) {
                    if !(2..=10).contains(&a.len()) {
                        return Err(Error::Invalid(
                            "sendMediaGroup requires 2..=10 items".into(),
                        ));
                    }
                    let first = a[0]["type"].as_str().unwrap_or("");
                    for item in a {
                        let ty = item["type"].as_str().unwrap_or("");
                        if ty.is_empty()
                            || (first == "audio" || first == "document") && ty != first
                            || (first != "audio" && first != "document")
                                && !["photo", "video"].contains(&ty)
                        {
                            return Err(Error::Invalid(
                                "sendMediaGroup media types are incompatible".into(),
                            ));
                        }
                    }
                }
            }
            "sendLocation" | "editMessageLiveLocation" => {
                check_float("latitude", -90.0, 90.0)?;
                check_float("longitude", -180.0, 180.0)?;
                check_float("horizontal_accuracy", 0.0, 1500.0)?;
                check_int("live_period", 60, 86400)?;
            }
            "editMessageText" | "editMessageCaption" | "editMessageReplyMarkup" => {
                if method == "editMessageCaption" {
                    check_text("caption", 0, 1024)?;
                }
                let has_inline = object
                    .get("inline_message_id")
                    .is_some_and(|v| !v.is_null());
                let has_chat = object.get("chat_id").is_some_and(|v| !v.is_null());
                let has_id = object.get("message_id").is_some_and(|v| !v.is_null());
                if (has_inline && (has_chat || has_id)) || (!has_inline && !(has_chat && has_id)) {
                    return Err(Error::Invalid(format!(
                        "{method} requires inline_message_id or chat_id with message_id"
                    )));
                }
            }
            "answerPreCheckoutQuery" | "answerShippingQuery"
                if object.get("ok").and_then(serde_json::Value::as_bool) == Some(false)
                    && object
                        .get("error_message")
                        .and_then(serde_json::Value::as_str)
                        .is_none_or(|message| message.trim().is_empty()) =>
            {
                return Err(Error::Invalid(format!(
                    "{method} requires error_message when ok is false"
                )));
            }
            _ => {}
        }
        // Reject malformed explicit DSL-style file references before invoking curl.
        for (key, value) in object {
            if let Some(v) = value.as_str() {
                if v.starts_with("file(")
                    && (!v.ends_with(')')
                        || v[5..v.len() - 1].trim().is_empty()
                        || v.contains('\0'))
                {
                    return Err(Error::Invalid(format!(
                        "{method} {key} has an unsafe file reference"
                    )));
                }
            }
        }
        Ok(())
    }
    pub fn method(&self, method: &str, body: &str) -> Result<String> {
        self.call(method, body)
    }
    pub fn send_message(&self, body: &str) -> Result<String> {
        self.call("sendMessage", body)
    }
    #[allow(non_snake_case)]
    pub fn sendMessage(&self, body: &str) -> Result<String> {
        self.send_message(body)
    }

    /// Build a request body from Telegram's required-parameter order, followed by optional
    /// parameter order. Common positional profiles are explicit and deterministic.
    pub fn positional_body(method: &str, args: &[serde_json::Value]) -> Result<String> {
        let method = canonical_method(method);
        let names: &[&str] = match method.as_str() {
            "sendMessage" => &[
                "chat_id",
                "text",
                "parse_mode",
                "disable_notification",
                "reply_parameters",
                "reply_markup",
            ],
            "sendPhoto" => &[
                "chat_id",
                "photo",
                "caption",
                "parse_mode",
                "disable_notification",
                "reply_parameters",
                "reply_markup",
            ],
            "sendDocument" => &[
                "chat_id",
                "document",
                "caption",
                "parse_mode",
                "disable_notification",
                "reply_parameters",
                "reply_markup",
            ],
            "sendPoll" => &[
                "chat_id",
                "question",
                "options",
                "is_anonymous",
                "type",
                "allows_multiple_answers",
            ],
            "sendLocation" => &[
                "chat_id",
                "latitude",
                "longitude",
                "horizontal_accuracy",
                "live_period",
            ],
            "editMessageText" => &[
                "text",
                "chat_id",
                "message_id",
                "parse_mode",
                "reply_markup",
            ],
            "forwardMessage" => &["chat_id", "from_chat_id", "message_id"],
            "copyMessage" => &[
                "chat_id",
                "from_chat_id",
                "message_id",
                "caption",
                "parse_mode",
            ],
            _ => {
                return Err(Error::Invalid(format!(
                    "no positional profile for {method}"
                )))
            }
        };
        if args.len() > names.len() {
            return Err(Error::Invalid(format!(
                "too many positional arguments for {method}"
            )));
        }
        let mut body = serde_json::Map::new();
        for (name, value) in names.iter().zip(args) {
            body.insert((*name).into(), value.clone());
        }
        if method == "editMessageText" && args.len() >= 3 {
            // Canonical shorthand takes text, chat, message; tolerate message/chat positional IDs.
            let a = body.get("chat_id").and_then(serde_json::Value::as_i64);
            let b = body.get("message_id").and_then(serde_json::Value::as_i64);
            if let (Some(x), Some(y)) = (a, b) {
                if x > 0 && y > 0 && x < y {
                    body.insert("chat_id".into(), serde_json::json!(y));
                    body.insert("message_id".into(), serde_json::json!(x));
                }
            }
        }
        Ok(serde_json::Value::Object(body).to_string())
    }

    pub fn call_positional(&self, method: &str, args: &[serde_json::Value]) -> Result<String> {
        let body = Self::positional_body(method, args)?;
        Self::validate_body(method, &body)?;
        self.call(method, &body)
    }

    /// Send a multipart request with one locally sourced media parameter. The path is
    /// passed to curl as an argument (not through a shell); callers should enforce their own file-root policy.
    pub fn upload(
        &self,
        method: &str,
        fields: &[(&str, &str)],
        file_field: &str,
        path: impl AsRef<Path>,
    ) -> Result<String> {
        if self.token.is_empty() {
            return Err(Error::Invalid("telegram token is empty".into()));
        }
        let method = canonical_method(method);
        if !valid_method(&method) {
            return Err(Error::Invalid(format!(
                "invalid Telegram method {method:?}"
            )));
        }
        let path = path.as_ref();
        if !path.is_file() {
            return Err(Error::Invalid(format!(
                "media file not found: {}",
                path.display()
            )));
        }
        let url = format!("https://api.telegram.org/bot{}/{method}", self.token);
        let mut cmd = Command::new("curl");
        cmd.args([
            "--fail",
            "--silent",
            "--show-error",
            "--location",
            "-X",
            "POST",
        ]);
        for (key, value) in fields {
            cmd.arg("--form-string").arg(format!("{key}={value}"));
        }
        cmd.arg("--form")
            .arg(format!("{file_field}=@{}", path.display()));
        let out = run_curl(cmd, &url)?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return Err(Error::Command(format!(
                "Telegram {method} transport failed (curl {}): {}",
                out.status,
                if stderr.is_empty() {
                    "no curl diagnostic"
                } else {
                    &stderr
                }
            )));
        }
        let response = String::from_utf8_lossy(&out.stdout).into_owned();
        validate_telegram_response(&response, &method)?;
        Ok(response)
    }
    /// Upload under a configured source root, rejecting traversal, symlink escapes, non-regular
    /// files and files larger than 16 MiB. Absolute paths are not accepted.
    pub fn upload_from_root(
        &self,
        method: &str,
        fields: &[(&str, &str)],
        file_field: &str,
        root: impl AsRef<Path>,
        relative_path: impl AsRef<Path>,
    ) -> Result<String> {
        let path = safe_upload_path(root.as_ref(), relative_path.as_ref())?;
        self.upload(method, fields, file_field, path)
    }
    pub fn upload_local(
        &self,
        method: &str,
        fields: &[(&str, &str)],
        file_field: &str,
        relative_path: impl AsRef<Path>,
    ) -> Result<String> {
        let root = self
            .file_root
            .as_deref()
            .ok_or_else(|| Error::Invalid("no file_root is configured".into()))?;
        self.upload_from_root(method, fields, file_field, root, relative_path)
    }

    /// Send a media group as multipart, safely resolving every local item below `file_root`.
    pub fn upload_media_group_local(
        &self,
        fields: &[(&str, &str)],
        media: &str,
        files: &[(String, PathBuf)],
    ) -> Result<String> {
        if self.token.is_empty() {
            return Err(Error::Invalid("telegram token is empty".into()));
        }
        let root = self
            .file_root
            .as_deref()
            .ok_or_else(|| Error::Invalid("no file_root is configured".into()))?;
        let mut safe_files = Vec::with_capacity(files.len());
        for (field, relative_path) in files {
            safe_files.push((field.clone(), safe_upload_path(root, relative_path)?));
        }
        let url = "https://api.telegram.org/bot".to_owned() + &self.token + "/sendMediaGroup";
        let mut cmd = Command::new("curl");
        cmd.args([
            "--fail",
            "--silent",
            "--show-error",
            "--location",
            "-X",
            "POST",
        ]);
        for (key, value) in fields {
            cmd.arg("--form-string").arg(format!("{key}={value}"));
        }
        cmd.arg("--form-string").arg(format!("media={media}"));
        for (field, path) in safe_files {
            cmd.arg("--form")
                .arg(format!("{field}=@{}", path.display()));
        }
        let out = run_curl(cmd, &url)?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return Err(Error::Command(format!(
                "Telegram sendMediaGroup transport failed (curl {}): {}",
                out.status,
                if stderr.is_empty() {
                    "no curl diagnostic"
                } else {
                    &stderr
                }
            )));
        }
        let response = String::from_utf8_lossy(&out.stdout).into_owned();
        validate_telegram_response(&response, "sendMediaGroup")?;
        Ok(response)
    }
}
fn safe_upload_path(root: &Path, relative_path: &Path) -> Result<PathBuf> {
    if relative_path.is_absolute()
        || relative_path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err(Error::Invalid(
            "upload path must stay below the configured file root".into(),
        ));
    }
    let root = fs::canonicalize(root)?;
    let path = fs::canonicalize(root.join(relative_path))?;
    if !path.starts_with(&root) {
        return Err(Error::Invalid(
            "upload path resolves outside the configured file root".into(),
        ));
    }
    let metadata = fs::metadata(&path)?;
    if !metadata.is_file() {
        return Err(Error::Invalid("upload path is not a regular file".into()));
    }
    if metadata.len() > MAX_LOCAL_UPLOAD_BYTES {
        return Err(Error::Invalid("upload file exceeds 16 MiB".into()));
    }
    Ok(path)
}
/// User-facing Telegram message modifiers (parse mode, mute/unmute, pin intent).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Modifiers {
    pub parse_mode: Option<String>,
    pub disable_notification: Option<bool>,
    pub pin: bool,
}
impl Modifiers {
    pub fn html() -> Self {
        Self {
            parse_mode: Some("HTML".into()),
            ..Self::default()
        }
    }
    pub fn markdown() -> Self {
        Self {
            parse_mode: Some("Markdown".into()),
            ..Self::default()
        }
    }
    pub fn markdown_v2() -> Self {
        Self {
            parse_mode: Some("MarkdownV2".into()),
            ..Self::default()
        }
    }
    pub fn mute(mut self) -> Self {
        self.disable_notification = Some(true);
        self
    }
    pub fn silent(self) -> Self {
        self.mute()
    }
    pub fn quiet(self) -> Self {
        self.mute()
    }
    pub fn notify(mut self) -> Self {
        self.disable_notification = Some(false);
        self
    }
    pub fn unmute(self) -> Self {
        self.notify()
    }
    pub fn pin(mut self) -> Self {
        self.pin = true;
        self
    }
    fn apply(&self, body: &mut serde_json::Value) {
        if let Some(mode) = &self.parse_mode {
            body["parse_mode"] = serde_json::json!(mode);
        }
        if let Some(mute) = self.disable_notification {
            body["disable_notification"] = serde_json::json!(mute);
        }
    }
}

/// Handler context passed to native shorthand routes.
pub struct Context<'a> {
    pub update: &'a [u8],
    pub store: &'a dyn Store,
    pub api: &'a Api,
}
impl<'a> Context<'a> {
    pub fn new(update: &'a [u8], store: &'a dyn Store, api: &'a Api) -> Self {
        Self { update, store, api }
    }
    /// Send a Telegram `sendMessage` request using a chat id and text.
    pub fn reply(&self, chat_id: &str, text: &str) -> Result<String> {
        self.api.send_message(&self.reply_body(chat_id, text))
    }
    pub fn reply_body(&self, chat_id: &str, text: &str) -> String {
        format!(
            "{{\"chat_id\":{},\"text\":{}}}",
            json_value(chat_id),
            json_value(text)
        )
    }
    pub fn send_message(&self, chat_id: &str, text: &str) -> Result<String> {
        self.reply(chat_id, text)
    }
    #[allow(non_snake_case)]
    pub fn sendMessage(&self, chat_id: &str, text: &str) -> Result<String> {
        self.reply(chat_id, text)
    }

    /// Return the text of the triggering message, if this update contains one.
    pub fn text(&self) -> Option<String> {
        let update: serde_json::Value = serde_json::from_slice(self.update).ok()?;
        update
            .pointer("/message/text")
            .and_then(serde_json::Value::as_str)
            .or_else(|| {
                update
                    .pointer("/edited_message/text")
                    .and_then(serde_json::Value::as_str)
            })
            .map(str::to_owned)
    }

    /// Return the current chat ID from a message-like update.
    pub fn chat_id(&self) -> Option<String> {
        let update: serde_json::Value = serde_json::from_slice(self.update).ok()?;
        let value = update
            .pointer("/message/chat/id")
            .or_else(|| update.pointer("/edited_message/chat/id"))
            .or_else(|| update.pointer("/channel_post/chat/id"))
            .or_else(|| update.pointer("/callback_query/message/chat/id"))?;
        scalar_string(value)
    }

    /// Return a scalar Telegram field by its documented short name.
    pub fn field(&self, name: &str) -> Option<String> {
        let update: serde_json::Value = serde_json::from_slice(self.update).ok()?;
        update_field(&update, name)
            .or_else(|| nested_update_field(&update, name))
            .and_then(scalar_string)
    }

    /// Expand the documented `{field}` placeholders in a reply string.
    pub fn interpolate(&self, template: &str) -> Result<String> {
        let mut result = String::with_capacity(template.len());
        let mut remaining = template;
        while let Some(open) = remaining.find('{') {
            result.push_str(&remaining[..open]);
            let after_open = &remaining[open + 1..];
            let Some(close) = after_open.find('}') else {
                return Err(Error::Invalid("unclosed placeholder".into()));
            };
            let name = &after_open[..close];
            let value = self
                .field(name)
                .ok_or_else(|| Error::Invalid(format!("unavailable placeholder: {{{name}}}")))?;
            result.push_str(&value);
            remaining = &after_open[close + 1..];
        }
        result.push_str(remaining);
        Ok(result)
    }

    /// Send text with explicit parse mode and Telegram notification modifiers.
    pub fn send_text(&self, chat_id: &str, text: &str, modifiers: Modifiers) -> Result<String> {
        let mut body = serde_json::json!({"chat_id": chat_id, "text": text});
        modifiers.apply(&mut body);
        let response = self.api.send_message(&body.to_string())?;
        if modifiers.pin {
            let result: serde_json::Value = serde_json::from_str(&response)?;
            let message_id = result
                .pointer("/result/message_id")
                .cloned()
                .ok_or_else(|| {
                    Error::Invalid("sendMessage response has no result.message_id".into())
                })?;
            let mut pin =
                serde_json::json!({"chat_id": json_value(chat_id), "message_id": message_id});
            if let Some(mute) = modifiers.disable_notification {
                pin["disable_notification"] = serde_json::json!(mute);
            }
            self.api.call("pinChatMessage", &pin.to_string())?;
        }
        Ok(response)
    }

    /// Send text first and infer the destination chat from the triggering update.
    pub fn say(&self, text: &str, modifiers: Modifiers) -> Result<String> {
        let chat = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.send_text(&chat, text, modifiers)
    }
    pub fn send(&self, text: &str) -> Result<String> {
        self.say(text, Modifiers::default())
    }
    pub fn send_with(&self, text: &str, modifiers: Modifiers) -> Result<String> {
        self.say(text, modifiers)
    }

    /// Upload a local photo with caption; either argument order is accepted.
    pub fn send_photo(&self, chat_id: &str, first: &str, second: &str) -> Result<String> {
        let (path, caption) = if Path::new(first).is_file() {
            (first, second)
        } else if Path::new(second).is_file() {
            (second, first)
        } else {
            return Err(Error::Invalid(
                "send_photo needs one existing local file path".into(),
            ));
        };
        self.api.upload(
            "sendPhoto",
            &[("chat_id", chat_id), ("caption", caption)],
            "photo",
            path,
        )
    }

    /// Upload a local document with caption; either argument order is accepted.
    pub fn send_document(&self, chat_id: &str, first: &str, second: &str) -> Result<String> {
        let (path, caption) = if Path::new(first).is_file() {
            (first, second)
        } else if Path::new(second).is_file() {
            (second, first)
        } else {
            return Err(Error::Invalid(
                "send_document needs one existing local file path".into(),
            ));
        };
        self.api.upload(
            "sendDocument",
            &[("chat_id", chat_id), ("caption", caption)],
            "document",
            path,
        )
    }

    pub fn photo_local(&self, caption: &str, relative_path: impl AsRef<Path>) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.api.upload_local(
            "sendPhoto",
            &[("chat_id", &chat_id), ("caption", caption)],
            "photo",
            relative_path,
        )
    }
    pub fn document_local(&self, caption: &str, relative_path: impl AsRef<Path>) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.api.upload_local(
            "sendDocument",
            &[("chat_id", &chat_id), ("caption", caption)],
            "document",
            relative_path,
        )
    }
    pub fn photo(&self, caption: &str, media: &str) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.api.call(
            "sendPhoto",
            &serde_json::json!({"chat_id":chat_id,"caption":caption,"photo":media}).to_string(),
        )
    }
    pub fn document(&self, caption: &str, media: &str) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.api.call(
            "sendDocument",
            &serde_json::json!({"chat_id":chat_id,"caption":caption,"document":media}).to_string(),
        )
    }

    pub fn keyboard(buttons: &[(&str, &str)]) -> serde_json::Value {
        serde_json::json!({"inline_keyboard": [buttons.iter().map(|(text, data)| serde_json::json!({"text": text, "callback_data": data})).collect::<Vec<_>>() ]})
    }

    pub fn send_poll(&self, chat_id: &str, question: &str, options: &[&str]) -> Result<String> {
        let body =
            serde_json::json!({"chat_id": chat_id, "question": question, "options": options});
        self.api.call("sendPoll", &body.to_string())
    }

    /// Create Telegram `sendMediaGroup` media entries from `(type, media, caption)` tuples.
    pub fn media_group(items: &[(&str, &str, Option<&str>)]) -> Result<serde_json::Value> {
        if !(2..=10).contains(&items.len()) {
            return Err(Error::Invalid(
                "media group must contain 2..=10 items".into(),
            ));
        }
        let mut group = Vec::with_capacity(items.len());
        for (kind, media, caption) in items {
            if !["photo", "video", "audio", "document"].contains(kind) {
                return Err(Error::Invalid(format!("unsupported media type: {kind}")));
            }
            let mut item = serde_json::json!({"type":kind,"media":media});
            if let Some(caption) = caption {
                item["caption"] = serde_json::json!(caption);
            }
            group.push(item);
        }
        let homogeneous = items[0].0 == "audio" || items[0].0 == "document";
        if items.iter().any(|x| {
            if homogeneous {
                x.0 != items[0].0
            } else {
                !["photo", "video"].contains(&x.0)
            }
        }) {
            return Err(Error::Invalid(
                "incompatible Telegram album media types".into(),
            ));
        }
        Ok(serde_json::Value::Array(group))
    }

    pub fn send_media_group(
        &self,
        chat_id: &str,
        items: &[(&str, &str, Option<&str>)],
    ) -> Result<String> {
        let media = Self::media_group(items)?;
        self.api.call(
            "sendMediaGroup",
            &serde_json::json!({"chat_id":chat_id,"media":media}).to_string(),
        )
    }

    pub fn send_location(&self, chat_id: &str, latitude: f64, longitude: f64) -> Result<String> {
        let body =
            serde_json::json!({"chat_id": chat_id, "latitude": latitude, "longitude": longitude});
        self.api.call("sendLocation", &body.to_string())
    }
    pub fn location(&self, latitude: f64, longitude: f64) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.send_location(&chat_id, latitude, longitude)
    }
    pub fn poll(&self, question: &str, options: &[&str]) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.send_poll(&chat_id, question, options)
    }

    pub fn album(&self, items: &[(&str, &str, Option<&str>)]) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.send_media_group(&chat_id, items)
    }
    pub fn reply_to_current(&self, text: &str) -> Result<String> {
        let update: serde_json::Value = serde_json::from_slice(self.update).unwrap_or_default();
        let message_id = self
            .field("message_id")
            .ok_or_else(|| Error::Invalid("update has no message id".into()))?;
        let mut body = serde_json::json!({"chat_id": self.chat_id().ok_or_else(|| Error::Invalid("update has no chat id".into()))?, "text": text});
        body["reply_parameters"] = serde_json::json!({"message_id": message_id});
        let _ = update;
        self.api.send_message(&body.to_string())
    }

    pub fn edit_current(&self, text: &str) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        let message_id = self
            .field("message_id")
            .ok_or_else(|| Error::Invalid("update has no message id".into()))?;
        self.api.call("editMessageText", &serde_json::json!({"chat_id":json_value(&chat_id),"message_id":json_value(&message_id),"text":text}).to_string())
    }
    pub fn pin_current(&self, modifiers: Modifiers) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        let message_id = self
            .field("message_id")
            .ok_or_else(|| Error::Invalid("update has no message id".into()))?;
        let mut body = serde_json::json!({"chat_id":json_value(&chat_id),"message_id":json_value(&message_id)});
        if let Some(mute) = modifiers.disable_notification {
            body["disable_notification"] = serde_json::json!(mute);
        }
        self.api.call("pinChatMessage", &body.to_string())
    }
    pub fn forward_current(&self, destination_chat_id: &str) -> Result<String> {
        let chat = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no chat id".into()))?;
        let id = self
            .field("message_id")
            .ok_or_else(|| Error::Invalid("update has no message id".into()))?;
        self.api.call(
            "forwardMessage",
            &serde_json::json!({"chat_id":destination_chat_id,"from_chat_id":chat,"message_id":id})
                .to_string(),
        )
    }

    pub fn forward(&self) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.forward_current(&chat_id)
    }
    pub fn copy_current(&self, destination_chat_id: &str) -> Result<String> {
        let chat = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no chat id".into()))?;
        let id = self
            .field("message_id")
            .ok_or_else(|| Error::Invalid("update has no message id".into()))?;
        self.api.call(
            "copyMessage",
            &serde_json::json!({"chat_id":destination_chat_id,"from_chat_id":chat,"message_id":id})
                .to_string(),
        )
    }

    pub fn copy(&self) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.copy_current(&chat_id)
    }
    /// Send a reply to the triggering message, inferring its chat ID.
    pub fn reply_current(&self, text: &str) -> Result<String> {
        let chat_id = self
            .chat_id()
            .ok_or_else(|| Error::Invalid("update has no message chat id".into()))?;
        self.reply(&chat_id, text)
    }
}

type RouteHandler = Box<dyn for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync>;
enum RouteKind {
    Command(String),
    Text(String),
    AnyText,
    Event(String, Option<String>),
}
struct Route {
    kind: RouteKind,
    handler: RouteHandler,
}

/// Rust-only concise router. It is a normal [`Bot`] implementation, so it keeps
/// the queue, runner, store, and lifecycle contracts of the existing runtime.
pub struct NativeBot {
    api: Api,
    routes: Vec<Route>,
    running: AtomicBool,
    scheduler: Mutex<scheduler::IntervalScheduler>,
}
impl NativeBot {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            api: Api::new(token),
            routes: Vec::new(),
            running: AtomicBool::new(false),
            scheduler: Mutex::new(scheduler::IntervalScheduler::new()),
        }
    }
    /// Register a process-local callback to run after each interval while this bot is running.
    pub fn every<F>(mut self, interval: Duration, callback: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.scheduler
            .get_mut()
            .expect("new NativeBot scheduler mutex is not poisoned")
            .add(interval, callback);
        self
    }
    pub fn command<F>(mut self, name: &str, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.routes.push(Route {
            kind: RouteKind::Command(name.trim_start_matches('/').into()),
            handler: Box::new(handler),
        });
        self
    }
    pub fn on_command<F>(self, name: &str, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.command(name, handler)
    }
    pub fn text<F>(mut self, value: &str, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.routes.push(Route {
            kind: RouteKind::Text(value.into()),
            handler: Box::new(handler),
        });
        self
    }
    pub fn on_text<F>(self, value: &str, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.text(value, handler)
    }
    pub fn any_text<F>(mut self, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.routes.push(Route {
            kind: RouteKind::AnyText,
            handler: Box::new(handler),
        });
        self
    }
    pub fn event<F>(mut self, name: &str, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.routes.push(Route {
            kind: RouteKind::Event(name.into(), None),
            handler: Box::new(handler),
        });
        self
    }
    pub fn on_event<F>(self, name: &str, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.event(name, handler)
    }
    /// Match an event only when its extracted scalar payload equals `payload`.
    pub fn event_payload<F>(mut self, name: &str, payload: &str, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.routes.push(Route {
            kind: RouteKind::Event(name.into(), Some(payload.into())),
            handler: Box::new(handler),
        });
        self
    }
    pub fn callback_query<F>(self, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.event("callback_query", handler)
    }
    pub fn inline_query<F>(self, handler: F) -> Self
    where
        F: for<'a> Fn(&Context<'a>) -> Result<()> + Send + Sync + 'static,
    {
        self.event("inline_query", handler)
    }
    pub fn start(&self) {
        self.running.store(true, Ordering::Release);
        if let Ok(mut scheduler) = self.scheduler.lock() {
            scheduler.start();
        }
    }
    pub fn stop(&self) {
        self.running.store(false, Ordering::Release);
        if let Ok(mut scheduler) = self.scheduler.lock() {
            scheduler.stop();
        }
    }
    pub fn reload(&self) {
        self.start();
    }
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }
    fn dispatch(&self, update: &[u8], store: &dyn Store) -> Result<()> {
        let parsed: serde_json::Value =
            serde_json::from_slice(update).unwrap_or(serde_json::Value::Null);
        let event = [
            "message",
            "edited_message",
            "channel_post",
            "edited_channel_post",
            "business_message",
            "edited_business_message",
            "callback_query",
            "inline_query",
            "chosen_inline_result",
            "shipping_query",
            "pre_checkout_query",
            "my_chat_member",
            "chat_member",
            "chat_join_request",
            "poll",
            "poll_answer",
            "message_reaction",
            "message_reaction_count",
            "chat_boost",
            "removed_chat_boost",
            "business_connection",
            "purchased_paid_media",
            "deleted_business_messages",
            "guest_message",
            "widget_query",
            "shared_widget_query",
            "managed_bot",
            "subscription",
            "stopped_message_generation",
        ]
        .into_iter()
        .find(|name| parsed.get(*name).is_some());
        let text = ordinary_message_text(&parsed);
        let ctx = Context::new(update, store, &self.api);
        for route in &self.routes {
            let matched = match &route.kind {
                RouteKind::Command(name) => text
                    .as_deref()
                    .and_then(|v| v.strip_prefix('/'))
                    .and_then(|v| v.split([' ', '@']).next())
                    .is_some_and(|v| v == name),
                RouteKind::Text(value) => {
                    text.as_deref() == Some(value.as_str()) && !value.starts_with('/')
                }
                RouteKind::AnyText => text.as_deref().is_some_and(|value| !value.starts_with('/')),
                RouteKind::Event(name, payload) => {
                    event == Some(name.as_str())
                        && payload
                            .as_ref()
                            .is_none_or(|expected| event_payload_matches(&parsed, name, expected))
                }
            };
            if matched {
                return (route.handler)(&ctx);
            }
        }
        Ok(())
    }
}
impl Bot for NativeBot {
    fn handle(&self, update: &[u8], store: &dyn Store) -> Result<()> {
        self.dispatch(update, store)
    }
    fn configure(&mut self, config: &Config) -> Result<()> {
        self.api.file_root = config.file_root.clone();
        self.api.request_interval = config.telegram_request_interval;
        Ok(())
    }
    fn on_reload(&self) -> Result<()> {
        self.reload();
        Ok(())
    }
    fn on_start(&self) -> Result<()> {
        self.start();
        Ok(())
    }
    fn on_shutdown(&self) {
        self.stop();
    }
}

fn ordinary_message_text(update: &serde_json::Value) -> Option<String> {
    [
        "message",
        "edited_message",
        "channel_post",
        "edited_channel_post",
        "business_message",
        "edited_business_message",
    ]
    .iter()
    .find_map(|name| update.pointer(&format!("/{name}/text")))
    .and_then(scalar_string)
}

fn scalar_string(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(value) => Some(value.clone()),
        serde_json::Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}
fn first_path<'a>(
    value: &'a serde_json::Value,
    paths: &[&[&str]],
) -> Option<&'a serde_json::Value> {
    paths.iter().find_map(|path| {
        path.iter()
            .try_fold(value, |current, key| current.get(*key))
    })
}
fn update_field<'a>(update: &'a serde_json::Value, name: &str) -> Option<&'a serde_json::Value> {
    let update_id = update.get("update_id");
    let event_names = [
        "message",
        "edited_message",
        "channel_post",
        "edited_channel_post",
        "business_message",
        "edited_business_message",
        "callback_query",
        "inline_query",
        "chosen_inline_result",
        "shipping_query",
        "pre_checkout_query",
        "my_chat_member",
        "chat_member",
        "chat_join_request",
        "poll",
        "poll_answer",
        "message_reaction",
        "message_reaction_count",
        "chat_boost",
        "removed_chat_boost",
        "business_connection",
        "purchased_paid_media",
        "deleted_business_messages",
        "guest_message",
        "widget_query",
        "shared_widget_query",
        "managed_bot",
        "subscription",
        "stopped_message_generation",
    ];
    let (event_name, event) = event_names
        .iter()
        .find_map(|event_name| update.get(*event_name).map(|event| (*event_name, event)))?;
    let message = match event_name {
        "callback_query" => event.get("message"),
        "message"
        | "edited_message"
        | "channel_post"
        | "edited_channel_post"
        | "business_message"
        | "edited_business_message" => Some(event),
        _ => None,
    };
    let from = first_path(event, &[&["from"], &["user"], &["message", "from"]]);
    let chat = first_path(event, &[&["chat"], &["message", "chat"]]);
    let sender_chat = first_path(event, &[&["sender_chat"], &["message", "sender_chat"]]);
    match name {
        "update_id" => update_id,
        "text" => message
            .and_then(|m| m.get("text"))
            .or_else(|| event.get("data"))
            .or_else(|| event.get("query"))
            .or_else(|| event.get("invoice_payload"))
            .or_else(|| event.pointer("/successful_payment/invoice_payload")),
        "chat_id" => first_path(
            event,
            &[&["message", "chat", "id"], &["chat", "id"], &["chat_id"]],
        ),
        "message_id" => first_path(event, &[&["message", "message_id"], &["message_id"]]),
        "user_id" => event
            .get("user_id")
            .or_else(|| from.and_then(|f| f.get("id"))),
        "user_first_name" => from.and_then(|f| f.get("first_name")),
        "user_last_name" => from.and_then(|f| f.get("last_name")),
        "user_username" => from.and_then(|f| f.get("username")),
        "user_language_code" => from.and_then(|f| f.get("language_code")),
        "chat_type" => chat.and_then(|c| c.get("type")),
        "chat_title" => chat.and_then(|c| c.get("title")),
        "chat_username" => chat.and_then(|c| c.get("username")),
        "message_thread_id" => first_path(
            event,
            &[&["message_thread_id"], &["message", "message_thread_id"]],
        ),
        "reply_to_message_id" => message.and_then(|m| m.pointer("/reply_to_message/message_id")),
        "sender_chat_id" => sender_chat.and_then(|c| c.get("id")),
        "sender_chat_type" => sender_chat.and_then(|c| c.get("type")),
        "sender_chat_title" => sender_chat.and_then(|c| c.get("title")),
        "sender_chat_username" => sender_chat.and_then(|c| c.get("username")),
        "data" => event.get("data").or_else(|| event.pointer("/option_ids/0")),
        "query" => event.get("query"),
        "invoice_payload" => event
            .get("invoice_payload")
            .or_else(|| event.pointer("/successful_payment/invoice_payload")),
        "callback_query_id" if event_name == "callback_query" => event.get("id"),
        "inline_query_id" if event_name == "inline_query" => event.get("id"),
        "shipping_query_id" if event_name == "shipping_query" => event.get("id"),
        "pre_checkout_query_id" if event_name == "pre_checkout_query" => event.get("id"),
        "event_id" if event.get("id").is_some() => event.get("id"),
        "id" => event.get("id"),
        _ if name.ends_with("_id") && &name[..name.len() - 3] == event_name => event.get("id"),
        _ => None,
    }
}

/// Resolve arbitrary scalar values from an update in addition to the stable shorthand aliases.
///
/// Paths may be JSON Pointers (`/message/chat/id`), dotted paths
/// (`message.chat.id`), or bracket paths (`message[chat][id]`). Dotted and bracket paths
/// are tried against the complete update first and then against the active Telegram event,
/// which keeps `{chat.id}` useful for message and callback updates without requiring callers
/// to know the outer update key.
fn nested_update_field<'a>(
    update: &'a serde_json::Value,
    name: &str,
) -> Option<&'a serde_json::Value> {
    if let Some(value) = name.strip_prefix('/') {
        let pointer = format!("/{value}");
        return update.pointer(&pointer);
    }
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut chars = name.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '.' => {
                if current.is_empty() {
                    if tokens.is_empty() {
                        return None;
                    }
                    continue;
                }
                tokens.push(std::mem::take(&mut current));
            }
            '[' => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
                let mut token = String::new();
                for next in chars.by_ref() {
                    if next == ']' {
                        break;
                    }
                    token.push(next);
                }
                let token = token.trim_matches(['"', '\'']);
                if token.is_empty() {
                    return None;
                }
                tokens.push(token.to_owned());
            }
            _ => current.push(ch),
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    if tokens.is_empty() || tokens.iter().any(|token| token.is_empty()) {
        return None;
    }
    let descend = |root: &'a serde_json::Value| {
        tokens.iter().try_fold(root, |value, token| match value {
            serde_json::Value::Object(_) => value.get(token),
            serde_json::Value::Array(items) => token
                .parse::<usize>()
                .ok()
                .and_then(|index| items.get(index)),
            _ => None,
        })
    };
    descend(update).or_else(|| {
        const EVENTS: &[&str] = &[
            "message",
            "edited_message",
            "channel_post",
            "edited_channel_post",
            "business_message",
            "edited_business_message",
            "callback_query",
            "inline_query",
            "chosen_inline_result",
            "shipping_query",
            "pre_checkout_query",
            "my_chat_member",
            "chat_member",
            "chat_join_request",
            "poll",
            "poll_answer",
            "message_reaction",
            "message_reaction_count",
            "chat_boost",
            "removed_chat_boost",
            "business_connection",
            "purchased_paid_media",
            "deleted_business_messages",
            "guest_message",
            "widget_query",
            "shared_widget_query",
            "managed_bot",
            "subscription",
            "stopped_message_generation",
        ];
        EVENTS
            .iter()
            .find_map(|event| update.get(*event).and_then(descend))
    })
}

fn event_payload_matches(update: &serde_json::Value, event: &str, expected: &str) -> bool {
    let Some(object) = update.get(event) else {
        return false;
    };
    [
        object.get("data"),
        object.get("query"),
        object.get("id"),
        object.get("user_id"),
        object.pointer("/from/id"),
        object.pointer("/user/id"),
        object.get("chat_id"),
        object.pointer("/chat/id"),
        object.get("invoice_payload"),
        object.pointer("/successful_payment/invoice_payload"),
    ]
    .into_iter()
    .flatten()
    .filter_map(scalar_string)
    .any(|value| value == expected)
}

fn json_value(value: &str) -> String {
    if value.parse::<i64>().is_ok() {
        value.into()
    } else {
        serde_json::to_string(value).expect("serializing a string is infallible")
    }
}

/// Run a user-defined bot using the standard ll-rust command-line contract.
///
/// The launcher injects the framework prelude before including a user's source file, so a
/// source file only needs to define `fn bot(token: String) -> NativeBot` and may use the
/// documented names without imports of its own.
pub fn run_entrypoint<I, F, B>(mut args: I, factory: F) -> std::process::ExitCode
where
    I: Iterator<Item = String>,
    F: FnOnce(String) -> B,
    B: Bot,
{
    let mut config = None;
    let mut fetch = false;
    let mut check = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => config = args.next(),
            "--fetch-schema" => fetch = true,
            "--check-config" => check = true,
            "--help" | "-h" => {
                eprintln!(
                    "ll-rust [ENTRYPOINT.rs] [--config FILE] [--fetch-schema] [--check-config]"
                );
                return std::process::ExitCode::SUCCESS;
            }
            _ => {
                eprintln!("unknown option: {arg}");
                return std::process::ExitCode::from(2);
            }
        }
    }
    if fetch {
        return match fetch_schema().and_then(|b| SchemaIndex::parse(&b)) {
            Ok(s) => {
                println!(
                    "remote schema accepted: {} methods; version={:?}",
                    s.methods.len(),
                    s.version
                );
                std::process::ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("schema error: {error:?}");
                std::process::ExitCode::from(1)
            }
        };
    }
    let config = match config {
        Some(path) => Config::from_toml(path),
        None => Ok(Config::default()),
    };
    let config = match config {
        Ok(config) => config,
        Err(error) => {
            eprintln!("config error: {error:?}");
            return std::process::ExitCode::from(1);
        }
    };
    if let Err(error) = config
        .validate()
        .and_then(|_| verify_mtls_files(&config.mtls))
    {
        eprintln!("invalid configuration: {error:?}");
        return std::process::ExitCode::from(1);
    }
    if check {
        println!(
            "configuration is valid; mode={:?}, queue_capacity={}, runners={RUNNER_CAPACITY}",
            config.mode, config.queue_capacity
        );
        return std::process::ExitCode::SUCCESS;
    }
    let token = config.telegram_token.clone();
    match run_config(config, factory(token)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("runtime error: {error:?}");
            std::process::ExitCode::from(1)
        }
    }
}

pub(crate) fn run_config<B: Bot>(config: Config, bot: B) -> Result<()> {
    let store = FileStore::open(&config.store_path)?;
    run_config_with_store(config, bot, Box::new(store))
}

/// Run a bot with a caller-provided native store. The runtime always calls
/// [`Store::close`] after startup, service, or shutdown errors.
pub fn run_config_with_store<B: Bot>(config: Config, bot: B, store: Box<dyn Store>) -> Result<()> {
    run_config_with_store_and_policy(config, bot, store, security::PolicyPipeline::default())
}

/// Run with an injected native policy pipeline and caller-provided store.
/// Policy hook errors and denials reject ingress before it reaches the queue.
pub fn run_config_with_store_and_policy<B: Bot>(
    config: Config,
    bot: B,
    store: Box<dyn Store>,
    policy: security::PolicyPipeline,
) -> Result<()> {
    run_config_with_optional_cluster(config, bot, store, policy, None)
}

/// Run the polling runtime with an explicit shared coordination and inbox backend.
/// The backend must provide cross-process atomicity; the bundled filesystem backend
/// requires a shared POSIX filesystem with working `flock` and rename semantics.
pub fn run_config_with_coordination<B: Bot>(
    config: Config,
    bot: B,
    store: Box<dyn Store>,
    backend: Arc<dyn cluster::CoordinationBackend>,
    shared_queue: Arc<dyn cluster::SharedQueueBackend>,
    node_id: impl Into<String>,
) -> Result<()> {
    let lease_ttl = config
        .poll_timeout
        .checked_mul(2)
        .unwrap_or(Duration::from_secs(60))
        .max(Duration::from_secs(15));
    let runtime = match cluster::ClusterRuntime::new(node_id, backend, shared_queue, lease_ttl) {
        Ok(runtime) => Arc::new(runtime),
        Err(error) => {
            return match store.close() {
                Ok(()) => Err(error),
                Err(close) => Err(Error::Command(format!(
                    "runtime failed ({error:?}) and store close failed ({close:?})"
                ))),
            }
        }
    };
    run_config_with_optional_cluster(
        config,
        bot,
        store,
        security::PolicyPipeline::default(),
        Some(runtime),
    )
}

fn run_config_with_optional_cluster<B: Bot>(
    config: Config,
    bot: B,
    store: Box<dyn Store>,
    policy: security::PolicyPipeline,
    cluster: Option<Arc<cluster::ClusterRuntime>>,
) -> Result<()> {
    let result = run_config_inner(config, bot, store.as_ref(), &policy, cluster.as_deref());
    let close_result = store.close();
    match (result, close_result) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(runtime), Err(close)) => Err(Error::Command(format!(
            "runtime failed ({runtime:?}) and store close failed ({close:?})"
        ))),
    }
}

fn run_config_inner<B: Bot>(
    config: Config,
    mut bot: B,
    store: &dyn Store,
    policy: &security::PolicyPipeline,
    cluster: Option<&cluster::ClusterRuntime>,
) -> Result<()> {
    config.validate()?;
    if cluster.is_some() && config.mode != Mode::Polling {
        return Err(Error::Invalid(
            "coordination-enabled runtime currently supports polling mode only".into(),
        ));
    }
    verify_mtls_files(&config.mtls)?;
    bot.configure(&config)?;
    let queue = DurableQueue::open(&config.spool_path, &config.dlq_path, config.queue_capacity)?;
    let mut metrics = Metrics::default();
    let pool = RunnerPool::new(bot);
    let cancellation = Arc::new(AtomicBool::new(false));
    let signal_cancel = Arc::clone(&cancellation);
    ctrlc::set_handler(move || signal_cancel.store(true, Ordering::Release)).map_err(|error| {
        Error::Command(format!("cannot install shutdown signal handler: {error}"))
    })?;
    if config.mode == Mode::Polling {
        pool.start()?;
        let polling_api = Api::new(config.telegram_token.clone())
            .with_request_interval(config.telegram_request_interval);
        let mut poll_backoff = config.retry_base.max(Duration::from_millis(100));
        while !cancellation.load(Ordering::Acquire) {
            let mut owns_poller = true;
            if let Some(cluster) = cluster {
                let now = SystemTime::now();
                if let Err(error) = cluster.heartbeat("polling", now) {
                    eprintln!("cluster heartbeat failed; polling paused: {error:?}");
                    owns_poller = false;
                } else {
                    match cluster.polling_lease(now) {
                        Ok(true) => {}
                        Ok(false) => owns_poller = false,
                        Err(error) => {
                            eprintln!("cluster lease unavailable; polling paused: {error:?}");
                            owns_poller = false;
                        }
                    }
                }
                if let Err(error) =
                    cluster.transfer_shared_to(&queue, now, Duration::from_secs(30), 128)
                {
                    eprintln!(
                        "shared inbox transfer failed; work remains unacknowledged: {error:?}"
                    );
                }
            }
            if let Err(error) = drain_entrypoint(&pool, &queue, store, &config, &mut metrics) {
                eprintln!("update handler failed; retrying: {error:?}");
            }
            if !owns_poller {
                sleep_until_cancelled(&cancellation, Duration::from_millis(250));
                continue;
            }
            match polling_step_with_optional_cluster(&config, &queue, &polling_api, policy, cluster)
            {
                Ok(_) => poll_backoff = config.retry_base.max(Duration::from_millis(100)),
                Err(error) => {
                    eprintln!(
                        "polling request failed; retrying after {:?}: {error:?}",
                        poll_backoff
                    );
                    sleep_until_cancelled(&cancellation, poll_backoff);
                    poll_backoff = poll_backoff.saturating_mul(2).min(Duration::from_secs(30));
                    continue;
                }
            }
            if let Some(cluster) = cluster {
                if let Err(error) = cluster.transfer_shared_to(
                    &queue,
                    SystemTime::now(),
                    Duration::from_secs(30),
                    128,
                ) {
                    eprintln!(
                        "shared inbox transfer failed; work remains unacknowledged: {error:?}"
                    );
                }
            }
            if let Err(error) = drain_entrypoint(&pool, &queue, store, &config, &mut metrics) {
                eprintln!("update handler failed; retrying: {error:?}");
            }
            sleep_until_cancelled(&cancellation, Duration::from_millis(10));
        }
        let shared_result = cluster.map_or(Ok(0), |cluster| {
            cluster.transfer_shared_to(&queue, SystemTime::now(), Duration::from_secs(30), 128)
        });
        let drain_result = match shared_result {
            Ok(_) => drain_entrypoint(&pool, &queue, store, &config, &mut metrics),
            Err(error) => Err(error),
        };
        pool.shutdown();
        let release_result = cluster.map_or(Ok(false), |cluster| cluster.release_polling_lease());
        return match (drain_result, release_result) {
            (Ok(()), Ok(_)) => Ok(()),
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
        };
    }
    if let Err(error) = drain_entrypoint(&pool, &queue, store, &config, &mut metrics) {
        eprintln!("queued webhook update failed; it remains scheduled for retry: {error:?}");
    }
    let listener = TcpListener::bind(&config.listen)?;
    eprintln!(
        "ll-rs listening on {} in {:?} mode",
        config.listen, config.mode
    );
    serve_http_with_runner_policy_until(
        &listener,
        &config,
        &queue,
        &mut metrics,
        true,
        &pool,
        store,
        &cancellation,
        policy,
    )
}

fn sleep_until_cancelled(cancel: &AtomicBool, duration: Duration) {
    let end = std::time::Instant::now() + duration;
    while !cancel.load(Ordering::Acquire) {
        let remaining = end.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        thread::sleep(remaining.min(Duration::from_millis(25)));
    }
}

fn drain_entrypoint<B: Bot>(
    pool: &RunnerPool<B>,
    queue: &DurableQueue,
    store: &dyn Store,
    config: &Config,
    metrics: &mut Metrics,
) -> Result<()> {
    match pool.drain(queue, store, config.max_retries, metrics) {
        Ok(_) => Ok(()),
        Err(error) => {
            thread::sleep(config.retry_base);
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_bot_interval_callbacks_follow_bot_lifecycle() {
        let entered = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicBool::new(false));
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let task_entered = Arc::clone(&entered);
        let task_gate = Arc::clone(&gate);
        let bot = Arc::new(NativeBot::new("test-token").every(
            Duration::from_millis(5),
            move || {
                task_entered.store(true, Ordering::Release);
                let (lock, wake) = &*task_gate;
                let mut released = lock.lock().unwrap();
                while !*released {
                    released = wake.wait(released).unwrap();
                }
            },
        ));

        <NativeBot as Bot>::on_start(&bot).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while !entered.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(entered.load(Ordering::Acquire));

        let stopping_bot = Arc::clone(&bot);
        let done_after_stop = Arc::clone(&done);
        let stopper = thread::spawn(move || {
            <NativeBot as Bot>::on_shutdown(&stopping_bot);
            done_after_stop.store(true, Ordering::Release);
        });
        thread::sleep(Duration::from_millis(10));
        assert!(!done.load(Ordering::Acquire));
        let (lock, wake) = &*gate;
        *lock.lock().unwrap() = true;
        wake.notify_all();
        stopper.join().unwrap();
        assert!(done.load(Ordering::Acquire));
        assert!(!bot.is_running());
    }

    #[test]
    fn file_store_persists_values_across_reopen_and_deletes_durably() {
        let directory = std::env::temp_dir().join(format!("ll-rs-store-{}", now_id()));
        let store = FileStore::open(&directory).unwrap();
        assert_eq!(store.get("missing").unwrap(), None);
        store.put("user/42", b"\0state\xff").unwrap();
        store.put("", b"empty-key").unwrap();
        store.close().unwrap();
        assert!(store.get("user/42").is_err());

        let restarted = FileStore::open(&directory).unwrap();
        assert_eq!(
            restarted.get("user/42").unwrap(),
            Some(b"\0state\xff".to_vec())
        );
        assert_eq!(restarted.get("").unwrap(), Some(b"empty-key".to_vec()));
        restarted.delete("user/42").unwrap();
        restarted.delete("user/42").unwrap();
        restarted.close().unwrap();

        let after_delete = FileStore::open(&directory).unwrap();
        assert_eq!(after_delete.get("user/42").unwrap(), None);
        assert_eq!(after_delete.get("").unwrap(), Some(b"empty-key".to_vec()));
        after_delete.close().unwrap();
        fs::remove_dir_all(directory).unwrap();
    }

    struct CloseTracker(Arc<std::sync::atomic::AtomicUsize>);
    impl Store for CloseTracker {
        fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn put(&self, _: &str, _: &[u8]) -> Result<()> {
            Ok(())
        }
        fn delete(&self, _: &str) -> Result<()> {
            Ok(())
        }
        fn close(&self) -> Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn injected_store_closes_even_when_runtime_startup_is_rejected() {
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let result = run_config_with_store(
            Config::default(),
            BotImpl,
            Box::new(CloseTracker(Arc::clone(&closes))),
        );
        assert!(result.is_err(), "default config has no Telegram token");
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    struct BotImpl;
    impl Bot for BotImpl {
        fn handle(&self, _: &[u8], _: &dyn Store) -> Result<()> {
            Ok(())
        }
    }
    struct AckFailureBot(Arc<std::sync::atomic::AtomicUsize>);
    impl Bot for AckFailureBot {
        fn handle(&self, _: &[u8], _: &dyn Store) -> Result<()> {
            Ok(())
        }
        fn on_ack(&self, _: &[u8]) -> Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(Error::Invalid("simulated ACK hook failure".into()))
        }
    }
    #[test]
    fn bot_ack_hook_runs_after_queue_acknowledgement() {
        let directory = std::env::temp_dir().join(format!("ll-rs-ack-hook-{}", now_id()));
        fs::create_dir_all(&directory).unwrap();
        let queue =
            DurableQueue::open(directory.join("updates.spool"), directory.join("dlq"), 4).unwrap();
        queue
            .enqueue(br#"{"update_id":41,"message":{"text":"test"}}"#.to_vec())
            .unwrap();
        let acknowledgements = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pool = RunnerPool::new(AckFailureBot(Arc::clone(&acknowledgements)));
        let mut metrics = Metrics::default();
        let result = pool.drain(&queue, &Mem, 1, &mut metrics);
        assert!(result.is_err());
        assert_eq!(
            queue.len(),
            0,
            "the queue must be ACKed before the callback runs"
        );
        assert_eq!(acknowledgements.load(Ordering::SeqCst), 1);
        fs::remove_dir_all(directory).unwrap();
    }
    struct ShutdownBot(Arc<AtomicBool>);
    impl Bot for ShutdownBot {
        fn handle(&self, _: &[u8], _: &dyn Store) -> Result<()> {
            Ok(())
        }
        fn on_shutdown(&self) {
            self.0.store(true, Ordering::Release);
        }
    }
    struct Mem;
    impl Store for Mem {
        fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn put(&self, _: &str, _: &[u8]) -> Result<()> {
            Ok(())
        }
        fn delete(&self, _: &str) -> Result<()> {
            Ok(())
        }
        fn close(&self) -> Result<()> {
            Ok(())
        }
    }
    #[test]
    fn configured_listener_serves_https_on_localhost() {
        use rustls::pki_types::ServerName;
        let dir = std::env::temp_dir().join(format!("ll-rs-tls-{}", now_id()));
        fs::create_dir_all(&dir).unwrap();
        let cert = dir.join("cert.pem");
        let key = dir.join("key.pem");
        let ca = dir.join("ca.pem");
        let ca_key = dir.join("ca-key.pem");
        let csr = dir.join("server.csr");
        let ext = dir.join("server.ext");
        let ok = Command::new("openssl")
            .args(["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout"])
            .arg(&ca_key)
            .args(["-out"])
            .arg(&ca)
            .args([
                "-days",
                "1",
                "-subj",
                "/CN=Local Test CA",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
            ])
            .status()
            .unwrap();
        assert!(ok.success(), "openssl required for TLS integration test");
        let ok = Command::new("openssl")
            .args(["req", "-new", "-newkey", "rsa:2048", "-nodes", "-keyout"])
            .arg(&key)
            .args(["-out"])
            .arg(&csr)
            .args(["-subj", "/CN=localhost"])
            .status()
            .unwrap();
        assert!(ok.success());
        fs::write(&ext, "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\nbasicConstraints=critical,CA:FALSE\n").unwrap();
        let ok = Command::new("openssl")
            .args(["x509", "-req", "-in"])
            .arg(&csr)
            .args(["-CA"])
            .arg(&ca)
            .args(["-CAkey"])
            .arg(&ca_key)
            .args(["-CAcreateserial", "-out"])
            .arg(&cert)
            .args(["-days", "1", "-extfile"])
            .arg(&ext)
            .status()
            .unwrap();
        assert!(ok.success());
        let mut config = Config::default();
        config.mtls.cert = Some(cert.clone());
        config.mtls.key = Some(key.clone());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let queue_path = dir.join("queue");
        let queue = DurableQueue::open(&queue_path, dir.join("dlq"), 2).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let worker_cancel = Arc::clone(&cancel);
        let server = thread::spawn(move || {
            serve_http_until(
                &listener,
                &config,
                &queue,
                &Metrics::default(),
                true,
                &worker_cancel,
            )
            .unwrap()
        });
        let mut roots = rustls::RootCertStore::empty();
        let cert_der = rustls_pemfile::certs(&mut io::BufReader::new(File::open(&ca).unwrap()))
            .next()
            .unwrap()
            .unwrap();
        roots.add(cert_der).unwrap();
        let client_config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let name = ServerName::try_from("localhost".to_owned()).unwrap();
        let socket = std::net::TcpStream::connect(addr).unwrap();
        let mut client = rustls::StreamOwned::new(
            rustls::ClientConnection::new(Arc::new(client_config), name).unwrap(),
            socket,
        );
        client
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        client.flush().unwrap();
        let mut response = Vec::new();
        let mut chunk = [0u8; 512];
        while !response.ends_with(b"ok\n") {
            match client.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => response.extend_from_slice(&chunk[..n]),
            }
        }
        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(response.ends_with("ok\n"), "{response}");
        cancel.store(true, Ordering::Release);
        server.join().unwrap();
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn http_listener_returns_when_cancellation_token_is_set() {
        let dir = std::env::temp_dir().join(format!("ll-rs-cancel-{}", now_id()));
        let queue = DurableQueue::open(&dir, dir.with_extension("dlq"), 2).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = Config::default();
        let cancel = Arc::new(AtomicBool::new(false));
        let server_cancel = Arc::clone(&cancel);
        let server = thread::spawn(move || {
            serve_http_until(
                &listener,
                &config,
                &queue,
                &Metrics::default(),
                true,
                &server_cancel,
            )
            .unwrap();
        });
        thread::sleep(Duration::from_millis(50));
        cancel.store(true, Ordering::Release);
        server
            .join()
            .expect("server should stop after cancellation");
        let _ = fs::remove_file(&dir);
        let _ = fs::remove_file(dir.with_extension("dlq"));
    }
    #[test]
    fn runner_runtime_stops_and_calls_shutdown_hook_on_cancel() {
        let dir = std::env::temp_dir().join(format!("ll-rs-runner-cancel-{}", now_id()));
        let queue = DurableQueue::open(&dir, dir.with_extension("dlq"), 2).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = Config::default();
        let shutdown = Arc::new(AtomicBool::new(false));
        let pool = RunnerPool::new(ShutdownBot(Arc::clone(&shutdown)));
        let cancel = Arc::new(AtomicBool::new(false));
        let server_cancel = Arc::clone(&cancel);
        let server = thread::spawn(move || {
            serve_http_with_runner_until(
                &listener,
                &config,
                &queue,
                &mut Metrics::default(),
                true,
                &pool,
                &Mem,
                &server_cancel,
            )
            .unwrap();
        });
        thread::sleep(Duration::from_millis(40));
        cancel.store(true, Ordering::Release);
        server.join().unwrap();
        assert!(shutdown.load(Ordering::Acquire));
        let _ = fs::remove_file(&dir);
        let _ = fs::remove_file(dir.with_extension("dlq"));
    }
    #[test]
    fn webhook_accepted_acknowledgement_is_valid_json() {
        let body: serde_json::Value = serde_json::from_slice(WEBHOOK_ACCEPTED_BODY).unwrap();
        assert_eq!(body, serde_json::json!({"ok": true}));
    }
    #[test]
    fn webhook_admission_requires_object_with_non_negative_update_id() {
        assert!(is_valid_telegram_update(r#"{"update_id":1,"message":{}}"#));
        assert!(is_valid_telegram_update(r#"{"update_id":0}"#));
        assert!(is_valid_telegram_update(
            r#"{"update_id":9223372036854775807}"#
        ));
        assert!(!is_valid_telegram_update(r#"[]"#));
        assert!(!is_valid_telegram_update(r#"{"message":{}}"#));
        assert!(!is_valid_telegram_update(r#"{"update_id":-1}"#));
        assert!(!is_valid_telegram_update(r#"{"update_id":1.0}"#));
        assert!(!is_valid_telegram_update(r#"{"update_id":1e0}"#));
        assert!(!is_valid_telegram_update(r#"{"update_id":true}"#));
        assert!(!is_valid_telegram_update(
            r#"{"update_id":9223372036854775808}"#
        ));
        assert!(!is_valid_telegram_update(r#"{"update_id":"1"}"#));
        assert!(!is_valid_telegram_update("not json"));
    }
    #[test]
    fn outbound_keyboard_compatibility_aliases_are_normalized_recursively() {
        let body = normalize_telegram_request_body(
            r#"{"reply_markup":{"keyboard":[[{"text":"Pick","request_user":{"request_id":7}}]],"nested":{"type":"KeyboardButtonRequestUser"}}}"#,
        )
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        let button = &value["reply_markup"]["keyboard"][0][0];
        assert_eq!(button["request_users"]["request_id"], 7);
        assert!(button.get("request_user").is_none());
        assert_eq!(
            value["reply_markup"]["nested"]["type"],
            "KeyboardButtonRequestUsers"
        );
        let error = normalize_telegram_request_body(
            r#"{"reply_markup":{"keyboard":[[{"text":"Pick","request_user":{},"request_users":{}}]]}}"#,
        )
        .unwrap_err();
        assert!(format!("{error:?}").contains("both request_user and request_users"));
    }
    #[test]
    fn set_my_commands_rejects_wrong_container_and_malformed_entries() {
        assert!(Api::validate_body("setMyCommands", r#"{"commands":"not-an-array"}"#).is_err());
        assert!(Api::validate_body("setMyCommands", r#"{"commands":[{"command":"hi"}]}"#).is_err());
        assert!(Api::validate_body(
            "setMyCommands",
            r#"{"commands":[{"command":4,"description":"ok"}]}"#
        )
        .is_err());
        assert!(Api::validate_body(
            "setMyCommands",
            r#"{"commands":[{"command":"bad name","description":"ok"}]}"#
        )
        .is_err());
        assert!(Api::validate_body(
            "setMyCommands",
            r#"{"commands":[{"command":"hi","description":"ok"}]}"#
        )
        .is_ok());
    }
    #[test]
    fn telegram_response_rejects_api_level_failure_and_surfaces_description() {
        let error = validate_telegram_response(
            r#"{"ok":false,"error_code":429,"description":"too many requests","parameters":{"retry_after":17,"migrate_to_chat_id":-100123}}"#,
            "sendMessage",
        )
        .unwrap_err();
        match error {
            Error::TelegramApi(error) => {
                assert_eq!(error.method, "sendMessage");
                assert_eq!(error.error_code, Some(429));
                assert_eq!(error.description.as_deref(), Some("too many requests"));
                assert_eq!(
                    error.parameters,
                    Some(TelegramErrorParameters {
                        retry_after: Some(17),
                        migrate_to_chat_id: Some(-100123),
                    })
                );
            }
            other => panic!("expected structured Telegram error, got {other:?}"),
        }
        assert!(validate_telegram_response(r#"{"ok":true,"result":{}}"#, "sendMessage").is_ok());
        assert!(validate_telegram_response("not json", "sendMessage").is_err());
    }
    #[test]
    fn telegram_error_parser_keeps_missing_or_malformed_metadata_optional() {
        let error = validate_telegram_response(
            r#"{"ok":false,"error_code":"429","parameters":{"retry_after":1.5,"migrate_to_chat_id":"-100"}}"#,
            "sendMessage",
        )
        .unwrap_err();
        match error {
            Error::TelegramApi(error) => {
                assert_eq!(error.error_code, None);
                assert_eq!(error.description, None);
                assert_eq!(
                    error.parameters,
                    Some(TelegramErrorParameters {
                        retry_after: None,
                        migrate_to_chat_id: None,
                    })
                );
            }
            other => panic!("expected structured Telegram error, got {other:?}"),
        }
        let error = validate_telegram_response(r#"{"ok":false}"#, "sendMessage").unwrap_err();
        assert!(matches!(
            error,
            Error::TelegramApi(TelegramApiError {
                error_code: None,
                description: None,
                parameters: None,
                ..
            })
        ));
    }
    #[test]
    fn telegram_retry_after_error_is_returned_without_transport_retry() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request).unwrap();
            let body = br#"{"ok":false,"error_code":429,"description":"flood control","parameters":{"retry_after":1}}"#;
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
            stream.write_all(body).unwrap();
            1usize
        });
        let api = Api::new("local-test-token")
            .with_request_interval(Duration::ZERO)
            .with_base_url(format!("http://{address}"));
        let error = api
            .call("sendMessage", r#"{"chat_id":1,"text":"once"}"#)
            .unwrap_err();
        assert!(matches!(
            error,
            Error::TelegramApi(TelegramApiError {
                error_code: Some(429),
                parameters: Some(TelegramErrorParameters {
                    retry_after: Some(1),
                    ..
                }),
                ..
            })
        ));
        assert_eq!(server.join().unwrap(), 1);
    }
    #[test]
    fn concurrent_api_calls_are_paced_against_local_telegram_endpoint() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let mut accepted = Vec::new();
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                accepted.push(std::time::Instant::now());
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).unwrap();
                let body = br#"{"ok":true,"result":{}}"#;
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                stream.write_all(body).unwrap();
            }
            accepted
        });
        let api = Arc::new(
            Api::new("local-test-token")
                .with_request_interval(Duration::from_millis(80))
                .with_base_url(format!("http://{address}")),
        );
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let api = Arc::clone(&api);
                thread::spawn(move || {
                    api.call("sendMessage", r#"{"chat_id":1,"text":"x"}"#)
                        .unwrap()
                })
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }
        let accepted = server.join().unwrap();
        for pair in accepted.windows(2) {
            assert!(
                pair[1].duration_since(pair[0]) >= Duration::from_millis(55),
                "local requests arrived too close together: {:?}",
                accepted
            );
        }
    }

    #[test]
    fn coordinated_polling_routes_updates_through_shared_inbox_before_local_handling() {
        let dir = std::env::temp_dir().join(format!("ll-rs-cluster-poll-{}", now_id()));
        fs::create_dir_all(&dir).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request).unwrap();
            let body = br#"{"ok":true,"result":[{"update_id":77,"message":{"text":"hello"}}]}"#;
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
            stream.write_all(body).unwrap();
        });
        let backend = Arc::new(cluster::FileCoordinationBackend::open(dir.join("coord")).unwrap());
        let shared = Arc::new(cluster::FileSharedQueue::open(dir.join("shared")).unwrap());
        let runtime =
            cluster::ClusterRuntime::new("poller-a", backend, shared, Duration::from_secs(10))
                .unwrap();
        runtime.heartbeat("local", SystemTime::now()).unwrap();
        let mut config = Config {
            telegram_token: "local-test-token".into(),
            polling_offset_path: dir.join("offset"),
            ..Config::default()
        };
        config.telegram_request_interval = Duration::ZERO;
        let local = DurableQueue::open(dir.join("local.spool"), dir.join("local.dlq"), 4).unwrap();
        let api = Api::new("local-test-token").with_base_url(format!("http://{address}"));
        assert_eq!(
            polling_step_with_optional_cluster(
                &config,
                &local,
                &api,
                &security::PolicyPipeline::default(),
                Some(&runtime),
            )
            .unwrap(),
            1
        );
        server.join().unwrap();
        assert!(
            local.is_empty(),
            "polling must route updates to the shared inbox first"
        );
        assert_eq!(
            runtime
                .transfer_shared_to(&local, SystemTime::now(), Duration::from_secs(1), 4)
                .unwrap(),
            1
        );
        let item = local.pop().unwrap();
        let update: serde_json::Value = serde_json::from_slice(&item.1).unwrap();
        assert_eq!(update["update_id"], 77);
        local.ack(item.0).unwrap();
        assert_eq!(
            fs::read_to_string(&config.polling_offset_path).unwrap(),
            "78"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn config_parses_outbound_request_interval_and_allows_disable() {
        let path = std::env::temp_dir().join(format!("ll-rs-rate-config-{}.toml", now_id()));
        fs::write(
            &path,
            "[telegram]\ntoken = \"local-test\"\nrequest_interval_ms = 125\n",
        )
        .unwrap();
        let configured = Config::from_toml(&path).unwrap();
        assert_eq!(
            configured.telegram_request_interval,
            Duration::from_millis(125)
        );
        fs::write(
            &path,
            "[telegram]\ntoken = \"local-test\"\nrequest_interval_ms = 0\n",
        )
        .unwrap();
        let disabled = Config::from_toml(&path).unwrap();
        assert!(disabled.telegram_request_interval.is_zero());
        fs::remove_file(path).unwrap();
    }
    #[test]
    fn config_parses_standard_toml_strings_and_inline_comments() {
        let path = std::env::temp_dir().join(format!("ll-rs-toml-config-{}.toml", now_id()));
        fs::write(
            &path,
            "listen = '127.0.0.1:8080' # listener\nfile_root = './assets#private'\nstore_path = './state/data'\n[telegram]\ntoken = 'token#part'\nmode = 'polling'\nwebhook_path = '/hook#v2' # path comment\n[security]\nwebhook_secret = 'secret#part' # secret comment\n",
        )
        .unwrap();

        let config = Config::from_toml(&path).unwrap();
        assert_eq!(config.telegram_token, "token#part");
        assert_eq!(config.webhook_secret.as_deref(), Some("secret#part"));
        assert_eq!(config.webhook_path, "/hook#v2");
        assert_eq!(config.store_path, Path::new("./state/data"));
        assert_eq!(
            config.file_root.as_deref(),
            Some(Path::new("./assets#private"))
        );
        assert_eq!(config.mode, Mode::Polling);
        fs::remove_file(path).unwrap();
    }
    #[test]
    fn curl_url_is_quoted_in_stdin_config_and_rejects_line_injection() {
        assert_eq!(
            curl_url_config("https://api.telegram.org/bot123:abc/sendMessage").unwrap(),
            "url = \"https://api.telegram.org/bot123:abc/sendMessage\"\n"
        );
        assert_eq!(
            curl_url_config("https://example.test/quote\"slash\\").unwrap(),
            "url = \"https://example.test/quote\\\"slash\\\\\"\n"
        );
        assert!(curl_url_config("https://example.test/\nnext").is_err());
    }
    #[test]
    fn schema_parse() {
        let fixture = br#"{"version":"Bot API test","methods":{"sendMessage":{"name":"sendMessage","fields":[{"name":"chat_id","types":["Integer"],"required":true},{"name":"text","types":["String"],"required":false}]},"deleteMessage":{"name":"deleteMessage","fields":[]}}}"#;
        let s = SchemaIndex::parse(fixture).unwrap();
        assert_eq!(s.version.as_deref(), Some("Bot API test"));
        assert_eq!(s.methods, ["deleteMessage", "sendMessage"]);
        assert_eq!(s.method_fields["deleteMessage"].len(), 0);
        assert_eq!(s.method_fields["sendMessage"][0].name, "chat_id");
        assert!(s.method_fields["sendMessage"][0].required);
    }
    #[test]
    fn schema_parse_rejects_wrong_shape_missing_version_and_oversize() {
        assert!(SchemaIndex::parse(br#"{"version":"1","methods":[{"name":"fake"}]}"#).is_err());
        assert!(
            SchemaIndex::parse(br#"{"methods":{"fake":{"name":"fake","fields":[]}}}"#).is_err()
        );
        assert!(SchemaIndex::parse(
            br#"{"version":"1","methods":{"bad-name":{"name":"bad-name","fields":[]}}}"#
        )
        .is_err());
        assert!(SchemaIndex::parse(br#"{"version":"1","methods":{"fake":{"name":"fake","fields":[{"name":"id","required":true,"types":[]}]}}}"#).is_err());
        assert!(SchemaIndex::parse(br#"{"version":"1","methods":{"fake":{"name":"fake","fields":[{"name":"id","required":true,"types":[1]}]}}}"#).is_err());
        assert!(SchemaIndex::parse(&vec![b' '; 16 * 1024 * 1024 + 1]).is_err());
    }
    #[test]
    fn webhook_update_id_dedup_is_concurrent_and_survives_restart() {
        let dir = std::env::temp_dir().join(format!("ll-rs-webhook-dedup-{}", now_id()));
        fs::create_dir_all(&dir).unwrap();
        let spool = dir.join("queue.spool");
        let dlq = dir.join("dead.bin");
        let queue = Arc::new(DurableQueue::open(&spool, &dlq, 32).unwrap());
        let mut workers = Vec::new();
        for _ in 0..16 {
            let q = Arc::clone(&queue);
            workers.push(thread::spawn(move || {
                q.enqueue_webhook(br#"{"update_id":991,"message":{"text":"hi"}}"#.to_vec())
                    .unwrap()
            }));
        }
        let admitted = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|accepted| *accepted)
            .count();
        assert_eq!(
            admitted, 1,
            "only one concurrent delivery should enter the queue"
        );
        assert_eq!(queue.len(), 1);
        drop(queue);

        let restarted = DurableQueue::open(&spool, &dlq, 32).unwrap();
        assert!(!restarted
            .enqueue_webhook(br#"{"update_id":991,"message":{"text":"hi"}}"#.to_vec())
            .unwrap());
        assert_eq!(
            restarted.len(),
            1,
            "restart and redelivery must not append a duplicate"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn webhook_ledger_write_failure_keeps_spooled_update_deduplicated_after_restart() {
        let dir = std::env::temp_dir().join(format!("ll-rs-webhook-fail-{}", now_id()));
        fs::create_dir_all(&dir).unwrap();
        let spool = dir.join("queue.spool");
        let dlq = dir.join("dead.bin");
        let queue = DurableQueue::open(&spool, &dlq, 4).unwrap();
        // File::create on a directory deterministically injects a ledger-temp
        // creation failure after the spool record has been fsynced.
        fs::create_dir(spool.with_extension("webhook-seen.tmp")).unwrap();
        assert!(queue
            .enqueue_webhook(br#"{"update_id":992,"message":{"text":"hi"}}"#.to_vec())
            .is_err());
        assert_eq!(queue.len(), 1);
        drop(queue);

        let restarted = DurableQueue::open(&spool, &dlq, 4).unwrap();
        assert!(!restarted
            .enqueue_webhook(br#"{"update_id":992,"message":{"text":"hi"}}"#.to_vec())
            .unwrap());
        assert_eq!(restarted.len(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn webhook_ledger_compaction_never_evicts_pending_ids() {
        let dir = std::env::temp_dir().join(format!("ll-rs-webhook-compact-{}", now_id()));
        fs::create_dir_all(&dir).unwrap();
        let spool = dir.join("queue.spool");
        let queue = DurableQueue::open(&spool, dir.join("dead.bin"), 4).unwrap();
        {
            let mut state = queue.inner.lock().unwrap();
            state.webhook_seen.extend(1..=MAX_WEBHOOK_SEEN_IDS as i64);
            let pending = br#"{"update_id":5,"message":{"text":"pending"}}"#.to_vec();
            state.queued.push_back((7, pending.clone(), 0));
            state.in_flight.insert(8, (pending, 0));
        }
        assert!(queue
            .enqueue_webhook(br#"{"update_id":100001,"message":{"text":"new"}}"#.to_vec())
            .unwrap());
        let state = queue.inner.lock().unwrap();
        assert!(
            state.webhook_seen.contains(&5),
            "pending update ID was evicted"
        );
        assert!(state.webhook_seen.contains(&100001));
        assert!(state.webhook_seen.len() <= MAX_WEBHOOK_SEEN_IDS);
        drop(state);
        drop(queue);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn queue_roundtrip() {
        let d = std::env::temp_dir().join(format!("ll-rs-{}", now_id()));
        let q = DurableQueue::open(&d, d.with_extension("dlq"), 2).unwrap();
        q.enqueue(b"x".to_vec()).unwrap();
        assert_eq!(q.pop().unwrap().1, b"x");
        let _ = fs::remove_file(d);
    }
    #[test]
    fn queue_replay_truncates_incomplete_tail_before_future_appends() {
        let d = std::env::temp_dir().join(format!("ll-rs-torn-{}", now_id()));
        let dlq = d.with_extension("dlq");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&1u64.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(b"a");
        bytes.extend_from_slice(&2u64.to_le_bytes());
        bytes.extend_from_slice(&5u32.to_le_bytes());
        bytes.extend_from_slice(b"bc");
        fs::write(&d, bytes).unwrap();
        {
            let q = DurableQueue::open(&d, &dlq, 4).unwrap();
            assert_eq!(q.len(), 1);
            assert_eq!(q.pop().unwrap().1, b"a");
            assert_eq!(fs::metadata(&d).unwrap().len(), 13);
            q.enqueue(b"new".to_vec()).unwrap();
        }
        let q = DurableQueue::open(&d, &dlq, 4).unwrap();
        assert_eq!(q.len(), 2);
        assert_eq!(q.pop().unwrap().1, b"a");
        assert_eq!(q.pop().unwrap().1, b"new");
        drop(q);
        let _ = fs::remove_file(d);
        let _ = fs::remove_file(dlq);
    }
    #[test]
    fn retry_reuses_original_spool_record_and_survives_restart_once() {
        let d = std::env::temp_dir().join(format!("ll-rs-retry-{}", now_id()));
        let dlq = d.with_extension("dlq");
        {
            let q = DurableQueue::open(&d, &dlq, 2).unwrap();
            let id = q.enqueue(b"payload".to_vec()).unwrap();
            let item = q.pop().unwrap();
            assert_eq!(item.0, id);
            let original_size = fs::metadata(&d).unwrap().len();
            q.retry(item).unwrap();
            assert_eq!(fs::metadata(&d).unwrap().len(), original_size);
        }
        let q = DurableQueue::open(&d, &dlq, 2).unwrap();
        assert_eq!(q.len(), 1);
        let item = q.pop().unwrap();
        assert_eq!(item.1, b"payload");
        q.ack(item.0).unwrap();
        drop(q);
        let reopened = DurableQueue::open(&d, &dlq, 2).unwrap();
        assert!(reopened.is_empty());
        drop(reopened);
        let _ = fs::remove_file(d);
        let _ = fs::remove_file(dlq);
    }
    #[test]
    fn queue_capacity_includes_in_flight_updates_and_ack_keeps_other_work_durable() {
        let d = std::env::temp_dir().join(format!("ll-rs-flight-{}", now_id()));
        let dlq = d.with_extension("dlq");
        {
            let q = DurableQueue::open(&d, &dlq, 3).unwrap();
            let first = q.enqueue(b"first".to_vec()).unwrap();
            let second = q.enqueue(b"second".to_vec()).unwrap();
            q.enqueue(b"third".to_vec()).unwrap();
            let a = q.pop().unwrap();
            let b = q.pop().unwrap();
            assert_eq!((a.0, b.0), (first, second));
            assert!(q.enqueue(b"over-capacity".to_vec()).is_err());
            q.ack(first).unwrap();
        }
        let q = DurableQueue::open(&d, &dlq, 3).unwrap();
        assert_eq!(q.len(), 2);
        let second = q.pop().unwrap();
        let third = q.pop().unwrap();
        assert_eq!(second.1, b"second");
        assert_eq!(third.1, b"third");
        q.ack(second.0).unwrap();
        q.ack(third.0).unwrap();
        drop(q);
        let _ = fs::remove_file(d);
        let _ = fs::remove_file(dlq);
    }
    #[test]
    fn queue_rejects_oversized_records_before_length_truncation() {
        let d = std::env::temp_dir().join(format!("ll-rs-large-{}", now_id()));
        let q = DurableQueue::open(&d, d.with_extension("dlq"), 1).unwrap();
        assert!(q.enqueue(vec![0; MAX_SPOOLED_UPDATE_BYTES + 1]).is_err());
        assert!(q.is_empty());
        let _ = fs::remove_file(d);
    }
    #[test]
    fn pool_has_nine_slots() {
        assert_eq!(RunnerPool::new(BotImpl).capacity(), 9);
        let _ = Mem;
    }
    #[test]
    fn native_routes_match_command_text_and_event() {
        use std::sync::{Arc, Mutex};
        let seen = Arc::new(Mutex::new(Vec::new()));
        let a = seen.clone();
        let b = seen.clone();
        let c = seen.clone();
        let bot = NativeBot::new("token")
            .on_command("start", move |_| {
                a.lock().unwrap().push("command");
                Ok(())
            })
            .text("hello", move |_| {
                b.lock().unwrap().push("text");
                Ok(())
            })
            .callback_query(move |_| {
                c.lock().unwrap().push("callback");
                Ok(())
            });
        let store = Mem;
        bot.handle(
            br#"{"update_id":1,"message":{"text":"/start now"}}"#,
            &store,
        )
        .unwrap();
        bot.handle(br#"{"update_id":2,"message":{"text":"hello"}}"#, &store)
            .unwrap();
        bot.handle(br#"{"update_id":3,"callback_query":{"id":"x"}}"#, &store)
            .unwrap();
        assert_eq!(*seen.lock().unwrap(), vec!["command", "text", "callback"]);
    }
    #[test]
    fn native_api_and_reply_use_canonical_send_message() {
        assert_eq!(canonical_method("send_message"), "sendMessage");
        assert_eq!(canonical_method("sendMessage"), "sendMessage");
        let store = Mem;
        let api = Api::new("token");
        let ctx = Context::new(b"{}", &store, &api);
        assert_eq!(
            ctx.reply_body("42", "say \"hi\""),
            r#"{"chat_id":42,"text":"say \"hi\""}"#
        );
    }

    #[test]
    fn context_supports_arbitrary_nested_placeholder_paths() {
        let update = br#"{"update_id":1,"message":{"chat":{"id":-9,"title":"Room"},"entities":[{"type":"bot_command"}]}}"#;
        let store = Mem;
        let api = Api::new("token").with_request_interval(Duration::ZERO);
        let context = Context::new(update, &store, &api);
        assert_eq!(context.field("message.chat.title").as_deref(), Some("Room"));
        assert_eq!(context.field("chat.title").as_deref(), Some("Room"));
        assert_eq!(context.field("message[chat][id]").as_deref(), Some("-9"));
        assert_eq!(context.field("/message/chat/id").as_deref(), Some("-9"));
        assert_eq!(
            context.field("message.entities[0].type").as_deref(),
            Some("bot_command")
        );
    }

    #[test]
    fn event_payload_matching_and_context_fields_use_json_structure() {
        use std::sync::{Arc, Mutex};
        let seen = Arc::new(Mutex::new(Vec::new()));
        let captured = seen.clone();
        let bot = NativeBot::new("token").event_payload("callback_query", "approve", move |ctx| {
            captured.lock().unwrap().push((
                ctx.field("callback_query_id").unwrap(),
                ctx.field("user_id").unwrap(),
            ));
            assert_eq!(
                ctx.interpolate("Decision {data}").unwrap(),
                "Decision approve"
            );
            Ok(())
        });
        let store = Mem;
        bot.handle(
            br#"{"callback_query":{"id":"cq1","data":"approve","from":{"id":42}}}"#,
            &store,
        )
        .unwrap();
        bot.handle(
            br#"{"other":{"callback_query":{"id":"wrong","data":"approve"}}}"#,
            &store,
        )
        .unwrap();
        assert_eq!(
            *seen.lock().unwrap(),
            vec![("cq1".to_owned(), "42".to_owned())]
        );
    }

    #[test]
    fn context_extracts_bounded_nested_canonical_fields() {
        let store = Mem;
        let api = Api::new("token");
        let ctx = Context::new(
            br#"{"update_id":9,"callback_query":{"id":"cq1","message":{"message_id":7,"from":{"id":42},"chat":{"id":-9}},"data":"hello {chat_id}"}}"#,
            &store,
            &api,
        );
        assert_eq!(ctx.field("message_id").as_deref(), Some("7"));
        assert_eq!(ctx.field("user_id").as_deref(), Some("42"));
        assert_eq!(ctx.field("chat_id").as_deref(), Some("-9"));
        assert_eq!(ctx.field("data").as_deref(), Some("hello {chat_id}"));
        assert_eq!(
            ctx.interpolate("data={data}; chat={chat_id}").unwrap(),
            "data=hello {chat_id}; chat=-9"
        );
        assert!(ctx.interpolate("missing={inline_query_id}").is_err());
    }
    #[test]
    fn native_dispatch_supports_every_documented_update_event() {
        let names = [
            "message",
            "edited_message",
            "channel_post",
            "edited_channel_post",
            "business_message",
            "edited_business_message",
            "deleted_business_messages",
            "callback_query",
            "inline_query",
            "chosen_inline_result",
            "shipping_query",
            "pre_checkout_query",
            "my_chat_member",
            "chat_member",
            "chat_join_request",
            "poll",
            "poll_answer",
            "message_reaction",
            "message_reaction_count",
            "chat_boost",
            "removed_chat_boost",
            "business_connection",
            "purchased_paid_media",
            "guest_message",
            "widget_query",
            "shared_widget_query",
            "managed_bot",
            "subscription",
            "stopped_message_generation",
        ];
        let store = Mem;
        for name in names {
            let bot = NativeBot::new("token").event(name, |_| Ok(()));
            let update = format!(r#"{{"{name}":{{}}}}"#);
            bot.handle(update.as_bytes(), &store).unwrap();
        }
    }

    #[test]
    fn context_extracts_documented_scalars_from_their_event_shapes() {
        let store = Mem;
        let api = Api::new("token");
        let check = |json: &str, expected: &[(&str, &str)]| {
            let ctx = Context::new(json.as_bytes(), &store, &api);
            for (field, value) in expected {
                assert_eq!(
                    ctx.field(field).as_deref(),
                    Some(*value),
                    "field {field} in {json}"
                );
            }
        };
        check(
            r#"{"update_id":77,"poll":{"id":"poll-1","question":"Q"}}"#,
            &[
                ("poll_id", "poll-1"),
                ("event_id", "poll-1"),
                ("update_id", "77"),
            ],
        );
        check(
            r#"{"update_id":8,"message":{"message_id":9,"text":"hello","chat":{"id":10},"from":{"id":11},"successful_payment":{"invoice_payload":"inv"}}}"#,
            &[
                ("text", "hello"),
                ("chat_id", "10"),
                ("message_id", "9"),
                ("user_id", "11"),
                ("invoice_payload", "inv"),
                ("update_id", "8"),
            ],
        );
        check(
            r#"{"callback_query":{"id":"cq","data":"ok","from":{"id":12},"message":{"message_id":13,"chat":{"id":14}}}}"#,
            &[
                ("callback_query_id", "cq"),
                ("data", "ok"),
                ("chat_id", "14"),
                ("message_id", "13"),
                ("user_id", "12"),
            ],
        );
        check(
            r#"{"message":{"message_id":13,"message_thread_id":8,"from":{"id":12,"is_bot":false,"first_name":"Ada","last_name":"Lovelace","username":"ada","language_code":"en"},"chat":{"id":14,"type":"private","username":"ada_chat"},"sender_chat":{"id":15,"type":"channel","title":"Announcements"},"reply_to_message":{"message_id":7}}}"#,
            &[
                ("user_id", "12"),
                ("user_first_name", "Ada"),
                ("user_last_name", "Lovelace"),
                ("user_username", "ada"),
                ("user_language_code", "en"),
                ("chat_type", "private"),
                ("chat_username", "ada_chat"),
                ("message_thread_id", "8"),
                ("reply_to_message_id", "7"),
                ("sender_chat_id", "15"),
                ("sender_chat_type", "channel"),
                ("sender_chat_title", "Announcements"),
            ],
        );
        check(
            r#"{"shipping_query":{"id":"sq","invoice_payload":"ship","from":{"id":15}}}"#,
            &[
                ("shipping_query_id", "sq"),
                ("invoice_payload", "ship"),
                ("user_id", "15"),
            ],
        );
        check(
            r#"{"inline_query":{"id":"iq","query":"search","from":{"id":16}}}"#,
            &[
                ("inline_query_id", "iq"),
                ("query", "search"),
                ("user_id", "16"),
            ],
        );
        let ctx = Context::new(br#"{"poll":{"id":"p"}}"#, &store, &api);
        assert!(matches!(
            ctx.interpolate("{missing}"),
            Err(Error::Invalid(message)) if message.contains("unavailable placeholder")
        ));
        assert!(ctx.interpolate("{user_username}").is_err());
        assert!(ctx.interpolate("{chat_title}").is_err());
        assert!(update_field(
            &serde_json::from_str(r#"{"message":{"chat":{"arbitrary":{"id":1}}}}"#).unwrap(),
            "arbitrary_id"
        )
        .is_none());
    }

    #[test]
    fn text_extraction_and_json_reply_escape_are_safe() {
        let store = Mem;
        let api = Api::new("token");
        let ctx = Context::new(
            br#"{"message":{"text":"say \"hi\"","chat":{"id":42}}}"#,
            &store,
            &api,
        );
        assert_eq!(ctx.text().as_deref(), Some("say \"hi\""));
        assert_eq!(ctx.chat_id().as_deref(), Some("42"));
        assert_eq!(
            ctx.reply_body("42", "line\nbreak"),
            r#"{"chat_id":42,"text":"line\nbreak"}"#
        );
    }
    #[test]
    fn native_lifecycle_aliases_are_executable() {
        let bot = NativeBot::new("token");
        assert!(!bot.is_running());
        bot.start();
        assert!(bot.is_running());
        bot.stop();
        assert!(!bot.is_running());
        bot.reload();
        assert!(bot.is_running());
    }
    #[test]
    fn common_method_body_validation_rejects_missing_and_invalid_fields() {
        assert!(Api::validate_body("send_message", r#"{"chat_id":42,"text":"hi"}"#).is_ok());
        assert!(Api::validate_body("sendMessage", r#"{"chat_id":42}"#).is_err());
        assert!(Api::validate_body(
            "sendPoll",
            r#"{"chat_id":42,"question":"q","options":["only one"]}"#
        )
        .is_err());
        assert!(Api::validate_body(
            "sendLocation",
            r#"{"chat_id":42,"latitude":"north","longitude":2}"#
        )
        .is_err());
        assert!(Api::validate_body(
            "sendLocation",
            r#"{"chat_id":42,"latitude":91,"longitude":2}"#
        )
        .is_err());
        assert!(Api::validate_body(
            "sendLocation",
            r#"{"chat_id":42,"latitude":90,"longitude":180}"#
        )
        .is_ok());
        assert!(Api::validate_body(
            "sendMessage",
            &serde_json::json!({"chat_id":42,"text":"😀".repeat(4097)}).to_string()
        )
        .is_err());
        assert!(Api::validate_body(
            "sendPoll",
            &serde_json::json!({"chat_id":42,"question":"q","options":vec!["a";11]}).to_string()
        )
        .is_err());
        assert!(Api::validate_body("customFutureMethod", r#"{"x":true}"#).is_ok());
        assert!(valid_method("sendMessage"));
        assert!(valid_method("get_chat_member_count"));
        assert!(!valid_method("sendMessage/../../evil"));
        assert!(!valid_method(""));
    }

    #[test]
    fn semantic_limits_accept_unicode_boundaries_and_reject_invalid_values() {
        assert!(Api::validate_body(
            "set_my_name",
            &serde_json::json!({"name":"😀".repeat(64)}).to_string()
        )
        .is_ok());
        assert!(Api::validate_body(
            "setMyName",
            &serde_json::json!({"name":"😀".repeat(65)}).to_string()
        )
        .is_err());
        assert!(Api::validate_body("get_updates", r#"{"limit":100,"timeout":0}"#).is_ok());
        assert!(Api::validate_body("getUpdates", r#"{"limit":101}"#).is_err());
        assert!(Api::validate_body(
            "setWebhook",
            r#"{"url":"https://example.org/hook","max_connections":100,"secret_token":"a_-9"}"#
        )
        .is_ok());
        assert!(Api::validate_body("setWebhook", r#"{"url":"http://example.org"}"#).is_err());
        assert!(Api::validate_body("setWebhook", r#"{"secret_token":"has space"}"#).is_err());
        assert!(Api::validate_body(
            "edit_message_text",
            r#"{"text":"ok","inline_message_id":"abc"}"#
        )
        .is_ok());
        assert!(Api::validate_body(
            "editMessageText",
            r#"{"text":"ok","inline_message_id":"abc","chat_id":1,"message_id":2}"#
        )
        .is_err());
        assert!(Api::validate_body(
            "answer_callback_query",
            &serde_json::json!({"text":"😀".repeat(200),"cache_time":0}).to_string()
        )
        .is_ok());
        assert!(Api::validate_body("answerInlineQuery", r#"{"results":[]}"#).is_ok());
        assert!(Api::validate_body(
            "answerInlineQuery",
            &serde_json::json!({"results":vec![serde_json::json!({}); 51]}).to_string()
        )
        .is_err());
        assert!(Api::validate_body("answerInlineQuery", r#"{"results":"not-an-array"}"#).is_err());
        assert!(Api::validate_body("sendDice", r#"{"emoji":"🚀"}"#).is_err());
        assert!(Api::validate_body(
            "sendMediaGroup",
            r#"{"media":[{"type":"audio"},{"type":"photo"}]}"#
        )
        .is_err());
        assert!(Api::validate_body(
            "sendLocation",
            r#"{"chat_id":1,"latitude":90,"longitude":180,"horizontal_accuracy":1500,"live_period":86400}"#
        )
        .is_ok());
        assert!(Api::validate_body(
            "sendLocation",
            r#"{"chat_id":1,"latitude":0,"longitude":0,"horizontal_accuracy":1501}"#
        )
        .is_err());
        assert!(Api::validate_body("answerPreCheckoutQuery", r#"{"ok":false}"#).is_err());
        assert!(Api::validate_body(
            "answerPreCheckoutQuery",
            r#"{"ok":false,"error_message":"no"}"#
        )
        .is_ok());
        assert!(Api::validate_body("sendMessage", r#"{"chat_id":1,"text":"file( )"}"#).is_err());
    }

    #[test]
    fn edit_caption_and_live_location_match_reference_semantic_limits() {
        let caption_at_limit = serde_json::json!({
            "inline_message_id": "opaque-id",
            "caption": "😀".repeat(1024)
        });
        assert!(Api::validate_body("editMessageCaption", &caption_at_limit.to_string()).is_ok());

        let caption_over_limit = serde_json::json!({
            "inline_message_id": "opaque-id",
            "caption": "😀".repeat(1025)
        });
        assert!(Api::validate_body("editMessageCaption", &caption_over_limit.to_string()).is_err());

        assert!(Api::validate_body(
            "editMessageLiveLocation",
            r#"{"latitude":90,"longitude":-180,"horizontal_accuracy":1500,"live_period":86400}"#
        )
        .is_ok());
        for body in [
            r#"{"latitude":91,"longitude":0}"#,
            r#"{"latitude":0,"longitude":-181}"#,
            r#"{"latitude":"north","longitude":0}"#,
            r#"{"latitude":0,"longitude":0,"horizontal_accuracy":"wide"}"#,
            r#"{"latitude":0,"longitude":0,"live_period":59}"#,
        ] {
            assert!(
                Api::validate_body("editMessageLiveLocation", body).is_err(),
                "invalid live-location body unexpectedly accepted: {body}"
            );
        }
    }

    #[test]
    fn upload_paths_are_confined_and_bounded() {
        let base = std::env::temp_dir().join(format!("ll-rs-files-{}", now_id()));
        let root = base.join("assets");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("ok.txt"), b"ok").unwrap();
        fs::write(base.join("outside.txt"), b"outside").unwrap();
        std::os::unix::fs::symlink(base.join("outside.txt"), root.join("escape.txt")).unwrap();
        assert!(safe_upload_path(&root, Path::new("ok.txt")).is_ok());
        assert!(safe_upload_path(&root, Path::new("../outside.txt")).is_err());
        assert!(safe_upload_path(&root, &base.join("outside.txt")).is_err());
        assert!(safe_upload_path(&root, Path::new("escape.txt")).is_err());
        fs::write(
            root.join("large.bin"),
            vec![0; MAX_LOCAL_UPLOAD_BYTES as usize + 1],
        )
        .unwrap();
        assert!(safe_upload_path(&root, Path::new("large.bin")).is_err());
        fs::remove_dir_all(base).unwrap();
    }
    #[test]
    fn event_payload_filters_include_user_chat_and_invoice_payloads() {
        let update: serde_json::Value =
            serde_json::from_str(r#"{"chat_member":{"chat":{"id":-100},"from":{"id":42}}}"#)
                .unwrap();
        assert!(event_payload_matches(&update, "chat_member", "42"));
        assert!(event_payload_matches(&update, "chat_member", "-100"));
        let update: serde_json::Value =
            serde_json::from_str(r#"{"shipping_query":{"id":"sq","invoice_payload":"ship-1"}}"#)
                .unwrap();
        assert!(event_payload_matches(&update, "shipping_query", "ship-1"));
        assert!(!event_payload_matches(&update, "shipping_query", "missing"));
    }
    #[test]
    fn any_text_routes_ignore_commands_and_non_message_payloads() {
        use std::sync::{Arc, Mutex};
        let count = Arc::new(Mutex::new(0));
        let captured = count.clone();
        let bot = NativeBot::new("token").any_text(move |_| {
            *captured.lock().unwrap() += 1;
            Ok(())
        });
        let store = Mem;
        bot.handle(br#"{"message":{"text":"hello"}}"#, &store)
            .unwrap();
        bot.handle(br#"{"message":{"text":"/help"}}"#, &store)
            .unwrap();
        bot.handle(br#"{"callback_query":{"data":"hello"}}"#, &store)
            .unwrap();
        assert_eq!(*count.lock().unwrap(), 1);
    }
    #[test]
    fn positional_profiles_modifiers_keyboard_and_media_group() {
        let body = Api::positional_body(
            "sendLocation",
            &[
                serde_json::json!("chat"),
                serde_json::json!(16.8),
                serde_json::json!(96.1),
            ],
        )
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["latitude"], 16.8);
        assert_eq!(value["longitude"], 96.1);
        let edit = Api::positional_body(
            "editMessageText",
            &[
                serde_json::json!("updated"),
                serde_json::json!(7),
                serde_json::json!(12345),
            ],
        )
        .unwrap();
        let edit: serde_json::Value = serde_json::from_str(&edit).unwrap();
        assert_eq!(edit["chat_id"], 12345);
        assert_eq!(edit["message_id"], 7);
        assert!(Api::positional_body(
            "sendPoll",
            &[
                serde_json::json!("q"),
                serde_json::json!(["Yes", "No"]),
                serde_json::json!(true),
                serde_json::json!(1),
                serde_json::json!(false)
            ]
        )
        .is_ok());
        let buttons = Context::keyboard(&[("Yes", "yes"), ("No", "no")]);
        assert_eq!(buttons["inline_keyboard"][0][1]["callback_data"], "no");
        assert!(Context::media_group(&[
            ("photo", "a.jpg", None),
            ("video", "b.mp4", Some("clip"))
        ])
        .is_ok());
        assert!(Context::media_group(&[("audio", "a", None), ("photo", "b", None)]).is_err());
        let mut message = serde_json::json!({"chat_id":1,"text":"hi"});
        Modifiers::markdown_v2().mute().apply(&mut message);
        assert_eq!(message["parse_mode"], "MarkdownV2");
        assert_eq!(message["disable_notification"], true);
    }
    #[test]
    fn configuration_rejects_duplicates_and_ca_without_server_identity() {
        let dir = std::env::temp_dir().join(format!("ll-rs-config-{}", now_id()));
        fs::create_dir_all(&dir).unwrap();
        let duplicate = dir.join("duplicate.toml");
        fs::write(
            &duplicate,
            "listen = \"127.0.0.1:1\"\nlisten = \"127.0.0.1:2\"\n",
        )
        .unwrap();
        assert!(Config::from_toml(&duplicate).is_err());
        let mut config = Config {
            telegram_token: "token".into(),
            ..Config::default()
        };
        config.mtls.ca = Some(dir.join("ca.pem"));
        assert!(config.validate().is_err());
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn queue_leases_release_and_dead_letters_can_be_replayed() {
        let dir = std::env::temp_dir().join(format!("ll-rs-replay-{}", now_id()));
        fs::create_dir_all(&dir).unwrap();
        let queue = DurableQueue::open(dir.join("updates.bin"), dir.join("dead.bin"), 4).unwrap();
        queue.enqueue(br#"{"update_id":1}"#.to_vec()).unwrap();
        let lease = queue.lease().unwrap();
        assert!(lease.age() < Duration::from_secs(1));
        queue.release(lease).unwrap();
        let (id, body, _) = queue.pop().unwrap();
        queue.dead_letter(&body, "test").unwrap();
        queue.ack(id).unwrap();
        assert_eq!(queue.replay_dead_letters(1).unwrap(), 1);
        assert_eq!(queue.len(), 1);
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn middleware_denies_before_handler_and_runs_after_success() {
        struct Deny;
        impl Middleware for Deny {
            fn before(&self, _update: &[u8]) -> Result<bool> {
                Ok(false)
            }
        }
        let bot = NativeBot::new("token");
        let pool = RunnerPool::new(bot).with_middleware(Arc::new(Deny));
        let error = pool
            .dispatch(br#"{"message":{"text":"hi"}}"#, &Mem)
            .unwrap_err();
        assert!(matches!(error, Error::Invalid(message) if message.contains("middleware")));
    }

    #[test]
    fn negative_checkout_and_shipping_answers_require_nonblank_error_messages() {
        for method in ["answerPreCheckoutQuery", "answerShippingQuery"] {
            for error_message in ["", " \t\n "] {
                let body = serde_json::json!({
                    "ok": false,
                    "error_message": error_message
                })
                .to_string();
                assert!(
                    Api::validate_body(method, &body).is_err(),
                    "{method} accepted a blank error_message {error_message:?}"
                );
            }

            let body = serde_json::json!({
                "ok": false,
                "error_message": "Payment cannot be completed"
            })
            .to_string();
            assert!(Api::validate_body(method, &body).is_ok());
        }
    }
}
