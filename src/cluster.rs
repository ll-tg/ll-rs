//! Opt-in multi-process coordination over a shared POSIX filesystem.
//!
//! `FileCoordinationBackend` is intended for nodes that genuinely share a filesystem
//! with working `flock` and atomic rename semantics. It is not a network protocol and
//! must not be treated as safe on arbitrary object stores or filesystems that do not
//! provide those semantics.
use crate::{Error, Result};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(1);

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}
fn millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
fn encode_hex(text: &str) -> String {
    let mut result = String::with_capacity(text.len() * 2);
    for byte in text.as_bytes() {
        use std::fmt::Write as _;
        write!(&mut result, "{byte:02x}").expect("String write");
    }
    result
}
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    static TEMP_ID: AtomicU64 = AtomicU64::new(1);
    let id = TEMP_ID.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("tmp-{}-{id}", std::process::id()));
    let result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, path)?;
        if let Some(parent) = path.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result?;
    Ok(())
}

struct FsLock(File);
impl FsLock {
    fn acquire(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(".coordination.lock"))?;
        // SAFETY: flock only borrows the valid descriptor owned by `file`.
        if unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&file), libc::LOCK_EX) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self(file))
    }
}
impl Drop for FsLock {
    fn drop(&mut self) {
        // SAFETY: the descriptor remains open for the lifetime of this guard.
        unsafe {
            libc::flock(std::os::fd::AsRawFd::as_raw_fd(&self.0), libc::LOCK_UN);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub id: String,
    pub address: String,
    pub last_seen: SystemTime,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseToken {
    pub key: String,
    pub owner: String,
    pub epoch: u64,
}

/// Pluggable shared coordination contract. Implementations must make each operation
/// atomic across all participating processes; the included filesystem backend does so
/// only where shared `flock` and atomic rename are supported.
pub trait CoordinationBackend: Send + Sync {
    fn heartbeat(&self, node: &Node) -> Result<()>;
    fn members(&self, now: SystemTime, stale_after: Duration) -> Result<Vec<Node>>;
    fn acquire_lease(
        &self,
        key: &str,
        owner: &str,
        now: SystemTime,
        ttl: Duration,
    ) -> Result<Option<LeaseToken>>;
    fn release_lease(&self, token: &LeaseToken) -> Result<bool>;
}

/// Durable, acknowledged queue contract for per-owner inboxes.
pub trait SharedQueueBackend: Send + Sync {
    fn enqueue(&self, owner: &str, routing_key: &str, body: &[u8]) -> Result<String>;
    fn failover(&self, dead_owner: &str, members: &[Node], now: SystemTime) -> Result<usize>;
    fn claim(
        &self,
        owner: &str,
        now: SystemTime,
        claim_ttl: Duration,
    ) -> Result<Option<QueueClaim>>;
    fn ack(&self, claim: &QueueClaim) -> Result<bool>;
    fn nack(&self, claim: &QueueClaim) -> Result<bool>;
}

/// Binary records and lock files written beneath this root are shared coordination
/// state, not JSON fixtures. Keep this directory on a durable filesystem shared by nodes.
pub struct FileCoordinationBackend {
    root: PathBuf,
}
impl FileCoordinationBackend {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        if !fs::metadata(&root)?.is_dir() {
            return Err(invalid("coordination root is not a directory"));
        }
        Ok(Self { root })
    }
    fn member_path(&self, id: &str) -> PathBuf {
        self.root.join(format!("member-{}.bin", encode_hex(id)))
    }
    fn lease_path(&self, key: &str) -> PathBuf {
        self.root.join(format!("lease-{}.bin", encode_hex(key)))
    }
}

fn put_string(out: &mut Vec<u8>, value: &str) -> Result<()> {
    let len = u32::try_from(value.len()).map_err(|_| invalid("string too long"))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    Ok(())
}
fn take_string(input: &[u8], cursor: &mut usize) -> Result<String> {
    let end = cursor
        .checked_add(4)
        .ok_or_else(|| invalid("record overflow"))?;
    let len_bytes = input
        .get(*cursor..end)
        .ok_or_else(|| invalid("truncated record"))?;
    let len = u32::from_be_bytes(len_bytes.try_into().unwrap()) as usize;
    *cursor = end;
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| invalid("record overflow"))?;
    let bytes = input
        .get(*cursor..end)
        .ok_or_else(|| invalid("truncated record"))?;
    *cursor = end;
    String::from_utf8(bytes.to_vec()).map_err(|_| invalid("record string is not UTF-8"))
}
fn encode_member(node: &Node) -> Result<Vec<u8>> {
    if node.id.is_empty() {
        return Err(invalid("node ID must not be empty"));
    }
    let mut bytes = b"LGM1".to_vec();
    bytes.extend_from_slice(&millis(node.last_seen).to_be_bytes());
    put_string(&mut bytes, &node.id)?;
    put_string(&mut bytes, &node.address)?;
    Ok(bytes)
}
fn decode_member(bytes: &[u8]) -> Result<Node> {
    if bytes.len() < 12 || &bytes[..4] != b"LGM1" {
        return Err(invalid("invalid member record"));
    }
    let timestamp = i64::from_be_bytes(bytes[4..12].try_into().unwrap());
    let mut cursor = 12;
    let id = take_string(bytes, &mut cursor)?;
    let address = take_string(bytes, &mut cursor)?;
    if cursor != bytes.len() || id.is_empty() {
        return Err(invalid("invalid member record length"));
    }
    Ok(Node {
        id,
        address,
        last_seen: UNIX_EPOCH + Duration::from_millis(timestamp.max(0) as u64),
    })
}
#[derive(Debug)]
struct LeaseRecord {
    expires_ms: i64,
    epoch: u64,
    owner: String,
}
fn decode_lease(bytes: &[u8]) -> Result<LeaseRecord> {
    if bytes.len() < 24 || &bytes[..4] != b"LGL1" {
        return Err(invalid("invalid lease record"));
    }
    let expires_ms = i64::from_be_bytes(bytes[4..12].try_into().unwrap());
    let epoch = u64::from_be_bytes(bytes[12..20].try_into().unwrap());
    let mut cursor = 20;
    let owner = take_string(bytes, &mut cursor)?;
    if cursor != bytes.len() || owner.is_empty() {
        return Err(invalid("invalid lease record length"));
    }
    Ok(LeaseRecord {
        expires_ms,
        epoch,
        owner,
    })
}
fn encode_lease(record: &LeaseRecord) -> Result<Vec<u8>> {
    let mut bytes = b"LGL1".to_vec();
    bytes.extend_from_slice(&record.expires_ms.to_be_bytes());
    bytes.extend_from_slice(&record.epoch.to_be_bytes());
    put_string(&mut bytes, &record.owner)?;
    Ok(bytes)
}

impl CoordinationBackend for FileCoordinationBackend {
    fn heartbeat(&self, node: &Node) -> Result<()> {
        let _lock = FsLock::acquire(&self.root)?;
        atomic_write(&self.member_path(&node.id), &encode_member(node)?)
    }
    fn members(&self, now: SystemTime, stale_after: Duration) -> Result<Vec<Node>> {
        let _lock = FsLock::acquire(&self.root)?;
        let threshold = now.checked_sub(stale_after).unwrap_or(UNIX_EPOCH);
        let mut output = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            if !name.to_string_lossy().starts_with("member-") {
                continue;
            }
            let bytes = fs::read(entry.path())?;
            let node = decode_member(&bytes)?;
            if node.last_seen >= threshold && node.last_seen <= now {
                output.push(node);
            }
        }
        output.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(output)
    }
    fn acquire_lease(
        &self,
        key: &str,
        owner: &str,
        now: SystemTime,
        ttl: Duration,
    ) -> Result<Option<LeaseToken>> {
        if key.is_empty() || owner.is_empty() || ttl.is_zero() {
            return Err(invalid("lease key, owner, and positive TTL are required"));
        }
        let _lock = FsLock::acquire(&self.root)?;
        let path = self.lease_path(key);
        let now_ms = millis(now);
        let old = match fs::read(&path) {
            Ok(bytes) => Some(decode_lease(&bytes)?),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        let epoch = match old {
            Some(record) if record.expires_ms > now_ms && record.owner != owner => return Ok(None),
            Some(record) if record.expires_ms > now_ms => record.epoch,
            Some(record) => record.epoch.saturating_add(1),
            None => 1,
        };
        let expiry = now
            .checked_add(ttl)
            .ok_or_else(|| invalid("lease TTL exceeds supported time range"))?;
        let record = LeaseRecord {
            expires_ms: millis(expiry),
            epoch,
            owner: owner.to_owned(),
        };
        atomic_write(&path, &encode_lease(&record)?)?;
        Ok(Some(LeaseToken {
            key: key.to_owned(),
            owner: owner.to_owned(),
            epoch,
        }))
    }
    fn release_lease(&self, token: &LeaseToken) -> Result<bool> {
        let _lock = FsLock::acquire(&self.root)?;
        let path = self.lease_path(&token.key);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let record = decode_lease(&bytes)?;
        if record.owner != token.owner || record.epoch != token.epoch {
            return Ok(false);
        }
        fs::remove_file(path)?;
        File::open(&self.root)?.sync_all()?;
        Ok(true)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueClaim {
    pub owner: String,
    pub id: String,
    pub token: String,
    pub routing_key: String,
    pub body: Vec<u8>,
}

/// File-backed, at-least-once per-owner inboxes. A claim becomes available again
/// after its TTL if the consumer crashes; callers must ack only after successful work.
pub struct FileSharedQueue {
    root: PathBuf,
}
impl FileSharedQueue {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(root.join("inboxes"))?;
        Ok(Self { root })
    }
    fn owner_dir(&self, owner: &str) -> PathBuf {
        self.root.join("inboxes").join(encode_hex(owner))
    }
}
fn decode_pending(bytes: &[u8]) -> Result<(String, Vec<u8>)> {
    if bytes.len() < 12 || &bytes[..4] != b"LGQ2" {
        return Err(invalid("invalid shared queue item"));
    }
    let mut cursor = 4;
    let routing_key = take_string(bytes, &mut cursor)?;
    let len_end = cursor
        .checked_add(4)
        .ok_or_else(|| invalid("record overflow"))?;
    let len = u32::from_be_bytes(
        bytes
            .get(cursor..len_end)
            .ok_or_else(|| invalid("truncated queue item"))?
            .try_into()
            .unwrap(),
    ) as usize;
    cursor = len_end;
    if len != bytes.len() - cursor {
        return Err(invalid("invalid shared queue item length"));
    }
    Ok((routing_key, bytes[cursor..].to_vec()))
}
fn encode_pending(routing_key: &str, body: &[u8]) -> Result<Vec<u8>> {
    let len = u32::try_from(body.len()).map_err(|_| invalid("shared queue item too large"))?;
    let mut bytes = b"LGQ2".to_vec();
    put_string(&mut bytes, routing_key)?;
    bytes.extend_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(body);
    Ok(bytes)
}
fn decode_claim(bytes: &[u8]) -> Result<(i64, String, String, Vec<u8>)> {
    if bytes.len() < 16 || &bytes[..4] != b"LGC1" {
        return Err(invalid("invalid shared queue claim"));
    }
    let expiry = i64::from_be_bytes(bytes[4..12].try_into().unwrap());
    let mut cursor = 12;
    let token = take_string(bytes, &mut cursor)?;
    let (routing_key, body) = decode_pending(
        bytes
            .get(cursor..)
            .ok_or_else(|| invalid("truncated claim"))?,
    )?;
    Ok((expiry, token, routing_key, body))
}
fn encode_claim(expiry: i64, token: &str, routing_key: &str, body: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = b"LGC1".to_vec();
    bytes.extend_from_slice(&expiry.to_be_bytes());
    put_string(&mut bytes, token)?;
    bytes.extend_from_slice(&encode_pending(routing_key, body)?);
    Ok(bytes)
}
impl SharedQueueBackend for FileSharedQueue {
    fn enqueue(&self, owner: &str, routing_key: &str, body: &[u8]) -> Result<String> {
        if owner.is_empty() {
            return Err(invalid("queue owner must not be empty"));
        }
        let _lock = FsLock::acquire(&self.root)?;
        let dir = self.owner_dir(owner);
        fs::create_dir_all(&dir)?;
        let serial = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let id = format!(
            "{:020}-{:020}-{}",
            millis(SystemTime::now()),
            serial,
            std::process::id()
        );
        let path = dir.join(format!("{id}.pending"));
        let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
        file.write_all(&encode_pending(routing_key, body)?)?;
        file.sync_all()?;
        File::open(dir)?.sync_all()?;
        Ok(id)
    }
    fn failover(&self, dead_owner: &str, members: &[Node], now: SystemTime) -> Result<usize> {
        let _lock = FsLock::acquire(&self.root)?;
        let dir = self.owner_dir(dead_owner);
        if !dir.exists() || members.is_empty() {
            return Ok(0);
        }
        let now_ms = millis(now);
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.ends_with(".claim") {
                continue;
            }
            let (expiry, _, routing_key, body) = decode_claim(&fs::read(entry.path())?)?;
            if expiry <= now_ms {
                let pending = dir.join(format!("{}.pending", name.trim_end_matches(".claim")));
                atomic_write(&pending, &encode_pending(&routing_key, &body)?)?;
                fs::remove_file(entry.path())?;
            }
        }
        let mut pending: Vec<PathBuf> = fs::read_dir(&dir)?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.extension().is_some_and(|ext| ext == "pending"))
            .collect();
        pending.sort();
        let mut moved = 0;
        for source in pending {
            let (routing_key, body) = decode_pending(&fs::read(&source)?)?;
            let Some(owner) = rendezvous_owner(&routing_key, members) else {
                continue;
            };
            if owner.id == dead_owner {
                continue;
            }
            let id = source.file_stem().unwrap().to_string_lossy().into_owned();
            let destination_dir = self.owner_dir(&owner.id);
            fs::create_dir_all(&destination_dir)?;
            atomic_write(
                &destination_dir.join(format!("{id}.pending")),
                &encode_pending(&routing_key, &body)?,
            )?;
            fs::remove_file(source)?;
            moved += 1;
        }
        File::open(&dir)?.sync_all()?;
        Ok(moved)
    }
    fn claim(
        &self,
        owner: &str,
        now: SystemTime,
        claim_ttl: Duration,
    ) -> Result<Option<QueueClaim>> {
        if claim_ttl.is_zero() {
            return Err(invalid("claim TTL must be positive"));
        }
        let _lock = FsLock::acquire(&self.root)?;
        let dir = self.owner_dir(owner);
        if !dir.exists() {
            return Ok(None);
        }
        let now_ms = millis(now);
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.ends_with(".claim") {
                continue;
            }
            let (expiry, _, routing_key, body) = decode_claim(&fs::read(entry.path())?)?;
            if expiry <= now_ms {
                let pending = dir.join(format!("{}.pending", name.trim_end_matches(".claim")));
                atomic_write(&pending, &encode_pending(&routing_key, &body)?)?;
                fs::remove_file(entry.path())?;
            }
        }
        let mut pending: Vec<PathBuf> = fs::read_dir(&dir)?
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .filter(|path| path.extension().is_some_and(|ext| ext == "pending"))
            .collect();
        pending.sort();
        let Some(path) = pending.into_iter().next() else {
            return Ok(None);
        };
        let (routing_key, body) = decode_pending(&fs::read(&path)?)?;
        let id = path.file_stem().unwrap().to_string_lossy().into_owned();
        let token = format!(
            "{}-{}",
            std::process::id(),
            NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed)
        );
        let expiry = millis(
            now.checked_add(claim_ttl)
                .ok_or_else(|| invalid("claim TTL exceeds supported time range"))?,
        );
        let claim_path = dir.join(format!("{id}.claim"));
        atomic_write(
            &claim_path,
            &encode_claim(expiry, &token, &routing_key, &body)?,
        )?;
        fs::remove_file(path)?;
        Ok(Some(QueueClaim {
            owner: owner.to_owned(),
            id,
            token,
            routing_key,
            body,
        }))
    }
    fn ack(&self, claim: &QueueClaim) -> Result<bool> {
        self.finish(claim, false)
    }
    fn nack(&self, claim: &QueueClaim) -> Result<bool> {
        self.finish(claim, true)
    }
}
impl FileSharedQueue {
    fn finish(&self, claim: &QueueClaim, retry: bool) -> Result<bool> {
        let _lock = FsLock::acquire(&self.root)?;
        let dir = self.owner_dir(&claim.owner);
        let path = dir.join(format!("{}.claim", claim.id));
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let (_, token, routing_key, body) = decode_claim(&bytes)?;
        if token != claim.token {
            return Ok(false);
        }
        if retry {
            atomic_write(
                &dir.join(format!("{}.pending", claim.id)),
                &encode_pending(&routing_key, &body)?,
            )?;
        }
        fs::remove_file(path)?;
        File::open(dir)?.sync_all()?;
        Ok(true)
    }
}

/// Small runtime facade joining member ownership, lease gating, and durable inbox routing.
pub struct ClusterRuntime {
    pub node_id: String,
    backend: Arc<dyn CoordinationBackend>,
    queue: Arc<dyn SharedQueueBackend>,
    lease_ttl: Duration,
    lease: Mutex<Option<LeaseToken>>,
}
impl ClusterRuntime {
    pub fn new(
        node_id: impl Into<String>,
        backend: Arc<dyn CoordinationBackend>,
        queue: Arc<dyn SharedQueueBackend>,
        lease_ttl: Duration,
    ) -> Result<Self> {
        let node_id = node_id.into();
        if node_id.is_empty() || lease_ttl.is_zero() {
            return Err(invalid("node ID and positive lease TTL are required"));
        }
        Ok(Self {
            node_id,
            backend,
            queue,
            lease_ttl,
            lease: Mutex::new(None),
        })
    }
    pub fn heartbeat(&self, address: impl Into<String>, now: SystemTime) -> Result<()> {
        self.backend.heartbeat(&Node {
            id: self.node_id.clone(),
            address: address.into(),
            last_seen: now,
        })
    }
    pub fn members(&self, now: SystemTime, stale_after: Duration) -> Result<Vec<Node>> {
        self.backend.members(now, stale_after)
    }
    pub fn polling_lease(&self, now: SystemTime) -> Result<bool> {
        let token =
            self.backend
                .acquire_lease("telegram-poller", &self.node_id, now, self.lease_ttl)?;
        let mut held = self
            .lease
            .lock()
            .map_err(|_| Error::Command("cluster lease mutex poisoned".into()))?;
        *held = token.clone();
        Ok(token.is_some())
    }
    pub fn release_polling_lease(&self) -> Result<bool> {
        let token = self
            .lease
            .lock()
            .map_err(|_| Error::Command("cluster lease mutex poisoned".into()))?
            .take();
        match token {
            Some(token) => self.backend.release_lease(&token),
            None => Ok(false),
        }
    }
    pub fn enqueue(
        &self,
        key: &str,
        body: &[u8],
        now: SystemTime,
        stale_after: Duration,
    ) -> Result<Option<String>> {
        let members = self.backend.members(now, stale_after)?;
        let Some(owner) = rendezvous_owner(key, &members) else {
            return Ok(None);
        };
        let id = self.queue.enqueue(&owner.id, key, body)?;
        Ok(Some(id))
    }
    pub fn failover(
        &self,
        dead_owner: &str,
        now: SystemTime,
        stale_after: Duration,
    ) -> Result<usize> {
        let members: Vec<Node> = self
            .backend
            .members(now, stale_after)?
            .into_iter()
            .filter(|node| node.id != dead_owner)
            .collect();
        self.queue.failover(dead_owner, &members, now)
    }
    pub fn claim_owned(&self, now: SystemTime, ttl: Duration) -> Result<Option<QueueClaim>> {
        self.queue.claim(&self.node_id, now, ttl)
    }
    /// Move at most `limit` owned shared-inbox records into a local durable queue.
    /// Shared work is acked only after the local spool has accepted the complete body.
    pub fn transfer_shared_to(
        &self,
        local: &crate::DurableQueue,
        now: SystemTime,
        claim_ttl: Duration,
        limit: usize,
    ) -> Result<usize> {
        let mut transferred = 0;
        while transferred < limit {
            let Some(claim) = self.claim_owned(now, claim_ttl)? else {
                break;
            };
            match local.enqueue(claim.body.clone()) {
                Ok(_) => {
                    if !self.ack(&claim)? {
                        return Err(invalid(
                            "shared queue claim was lost before acknowledgement",
                        ));
                    }
                    transferred += 1;
                }
                Err(error) => {
                    let _ = self.nack(&claim);
                    return Err(error);
                }
            }
        }
        Ok(transferred)
    }
    pub fn ack(&self, claim: &QueueClaim) -> Result<bool> {
        self.queue.ack(claim)
    }
    pub fn nack(&self, claim: &QueueClaim) -> Result<bool> {
        self.queue.nack(claim)
    }
}

/// Stable FNV-1a rendezvous owner selection matching the Go infra cluster hash.
pub fn rendezvous_owner<'a>(key: &str, members: &'a [Node]) -> Option<&'a Node> {
    let mut best: Option<(&Node, u32)> = None;
    for node in members.iter().filter(|node| !node.id.is_empty()) {
        let mut hash = 0x811c9dc5u32;
        for byte in key
            .as_bytes()
            .iter()
            .copied()
            .chain([0])
            .chain(node.id.as_bytes().iter().copied())
        {
            hash ^= u32::from(byte);
            hash = hash.wrapping_mul(0x01000193);
        }
        if best
            .is_none_or(|(current, score)| hash > score || (hash == score && node.id < current.id))
        {
            best = Some((node, hash));
        }
    }
    best.map(|(node, _)| node)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Barrier, thread};

    fn root(label: &str) -> PathBuf {
        let serial = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "ll-rs-cluster-{label}-{}-{serial}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        path
    }
    fn at(ms: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(ms)
    }

    #[test]
    fn rendezvous_owner_does_not_depend_on_membership_order() {
        let first = Node {
            id: "first".into(),
            address: String::new(),
            last_seen: at(1),
        };
        let second = Node {
            id: "second".into(),
            address: String::new(),
            last_seen: at(1),
        };
        let forward = [first.clone(), second.clone()];
        let reverse = [second, first];
        assert_eq!(
            rendezvous_owner("stable-key", &forward).unwrap().id,
            rendezvous_owner("stable-key", &reverse).unwrap().id
        );
    }

    #[test]
    fn concurrent_nodes_observe_single_lease_owner_and_fenced_expiry_recovery() {
        let dir = root("lease");
        let a = Arc::new(FileCoordinationBackend::open(&dir).unwrap());
        let b = Arc::new(FileCoordinationBackend::open(&dir).unwrap());
        let barrier = Arc::new(Barrier::new(3));
        let mut joins = Vec::new();
        for (backend, id) in [(a.clone(), "alpha"), (b.clone(), "beta")] {
            let barrier = barrier.clone();
            joins.push(thread::spawn(move || {
                barrier.wait();
                backend
                    .acquire_lease("poller", id, at(1000), Duration::from_millis(100))
                    .unwrap()
            }));
        }
        barrier.wait();
        let results: Vec<_> = joins.into_iter().map(|join| join.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|lease| lease.is_some()).count(), 1);
        let winner = if results[0].is_some() {
            "alpha"
        } else {
            "beta"
        };
        let old = results.into_iter().flatten().next().unwrap();
        assert_eq!(
            a.acquire_lease(
                "poller",
                if winner == "alpha" { "beta" } else { "alpha" },
                at(1050),
                Duration::from_millis(100)
            )
            .unwrap(),
            None
        );
        let renewal = a
            .acquire_lease("poller", winner, at(1050), Duration::from_millis(200))
            .unwrap()
            .unwrap();
        assert_eq!(renewal.epoch, old.epoch);
        assert!(a
            .acquire_lease("poller", "recovered", at(1300), Duration::from_millis(100))
            .unwrap()
            .is_some());
        assert!(
            !a.release_lease(&old).unwrap(),
            "stale fencing token must not release the successor"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn heartbeat_registry_expires_stale_nodes_and_recovers_after_reopen() {
        let dir = root("members");
        let backend = FileCoordinationBackend::open(&dir).unwrap();
        backend
            .heartbeat(&Node {
                id: "one".into(),
                address: "a".into(),
                last_seen: at(10),
            })
            .unwrap();
        backend
            .heartbeat(&Node {
                id: "two".into(),
                address: "b".into(),
                last_seen: at(50),
            })
            .unwrap();
        assert_eq!(
            backend
                .members(at(100), Duration::from_millis(60))
                .unwrap()
                .iter()
                .map(|n| n.id.as_str())
                .collect::<Vec<_>>(),
            vec!["two"]
        );
        let reopened = FileCoordinationBackend::open(&dir).unwrap();
        assert_eq!(
            reopened
                .members(at(100), Duration::from_millis(100))
                .unwrap()
                .len(),
            2
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn shared_queue_claims_are_exclusive_acknowledged_and_recover_after_expiry() {
        let dir = root("queue");
        let queue = Arc::new(FileSharedQueue::open(&dir).unwrap());
        queue
            .enqueue("node-a", "chat:durable", b"durable-work")
            .unwrap();
        let barrier = Arc::new(Barrier::new(3));
        let mut joins = Vec::new();
        for _ in 0..2 {
            let queue = queue.clone();
            let barrier = barrier.clone();
            joins.push(thread::spawn(move || {
                barrier.wait();
                queue
                    .claim("node-a", at(1000), Duration::from_millis(50))
                    .unwrap()
            }));
        }
        barrier.wait();
        let results: Vec<_> = joins.into_iter().map(|join| join.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|claim| claim.is_some()).count(), 1);
        let first = results.into_iter().flatten().next().unwrap();
        assert!(queue
            .claim("node-a", at(1020), Duration::from_millis(50))
            .unwrap()
            .is_none());
        let recovered = queue
            .claim("node-a", at(1051), Duration::from_millis(50))
            .unwrap()
            .unwrap();
        assert_eq!(recovered.body, b"durable-work");
        assert_eq!(recovered.routing_key, "chat:durable");
        assert!(
            !queue.ack(&first).unwrap(),
            "old claim cannot ack recovered work"
        );
        assert!(queue.nack(&recovered).unwrap());
        let retried = queue
            .claim("node-a", at(1052), Duration::from_millis(50))
            .unwrap()
            .unwrap();
        assert!(queue.ack(&retried).unwrap());
        assert!(queue
            .claim("node-a", at(1053), Duration::from_millis(50))
            .unwrap()
            .is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn dead_owner_failover_preserves_routing_key_and_recovers_pending_work() {
        let dir = root("failover");
        let queue = FileSharedQueue::open(&dir).unwrap();
        queue.enqueue("dead", "chat:original", b"pending").unwrap();
        let survivors = vec![Node {
            id: "live".into(),
            address: "live-address".into(),
            last_seen: at(1000),
        }];
        assert_eq!(queue.failover("dead", &survivors, at(1000)).unwrap(), 1);
        let claim = queue
            .claim("live", at(1000), Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert_eq!(claim.routing_key, "chat:original");
        assert_eq!(claim.body, b"pending");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn runtime_lease_and_routed_inbox_share_backend_contract() {
        let dir = root("runtime");
        let backend = Arc::new(FileCoordinationBackend::open(dir.join("coord")).unwrap());
        let queue = Arc::new(FileSharedQueue::open(dir.join("queue")).unwrap());
        let runtime_a =
            ClusterRuntime::new("a", backend.clone(), queue.clone(), Duration::from_secs(10))
                .unwrap();
        let runtime_b = ClusterRuntime::new("b", backend, queue, Duration::from_secs(10)).unwrap();
        runtime_a.heartbeat("127.0.0.1:1", at(1000)).unwrap();
        runtime_b.heartbeat("127.0.0.1:2", at(1000)).unwrap();
        assert!(runtime_a.polling_lease(at(1000)).unwrap());
        assert!(!runtime_b.polling_lease(at(1000)).unwrap());
        let id = runtime_a
            .enqueue("chat:42", b"update", at(1000), Duration::from_secs(30))
            .unwrap()
            .unwrap();
        assert!(!id.is_empty());
        // The queue belongs to the deterministic healthy member, not necessarily the sender.
        let members = runtime_a
            .members(at(1000), Duration::from_secs(30))
            .unwrap();
        let owner = rendezvous_owner("chat:42", &members).unwrap().id.clone();
        let consumer = if owner == "a" { &runtime_a } else { &runtime_b };
        let local_queue =
            crate::DurableQueue::open(dir.join("local.spool"), dir.join("local.dlq"), 4).unwrap();
        assert_eq!(
            consumer
                .transfer_shared_to(&local_queue, at(1000), Duration::from_secs(1), 4)
                .unwrap(),
            1
        );
        let local_item = local_queue.pop().unwrap();
        assert_eq!(local_item.1, b"update");
        local_queue.ack(local_item.0).unwrap();
        assert!(runtime_a.release_polling_lease().unwrap());
        assert!(runtime_b.polling_lease(at(1001)).unwrap());

        let failover_key = (0..10_000)
            .map(|n| format!("failover:{n}"))
            .find(|key| rendezvous_owner(key, &members).unwrap().id == "a")
            .unwrap();
        runtime_a
            .enqueue(
                &failover_key,
                b"recover-me",
                at(1000),
                Duration::from_secs(30),
            )
            .unwrap()
            .unwrap();
        runtime_b.heartbeat("127.0.0.1:2", at(50_000)).unwrap();
        assert_eq!(
            runtime_b
                .failover("a", at(50_000), Duration::from_secs(30))
                .unwrap(),
            1
        );
        let recovered = runtime_b
            .claim_owned(at(50_000), Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert_eq!(recovered.routing_key, failover_key);
        assert_eq!(recovered.body, b"recover-me");
        assert!(runtime_b.polling_lease(at(50_000)).unwrap());
        fs::remove_dir_all(dir).unwrap();
    }
}
