use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
};

const VERSION: u32 = 1;
const MAX_UPDATES: usize = 4096;
const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_FINGERPRINT_BYTES: usize = 64;
const MAX_MESSAGE_ID_BYTES: usize = 32;
static TEMPORARY_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProgressFile {
    version: u32,
    updates: BTreeMap<String, Progress>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Progress {
    fingerprint: String,
    next_action: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_message_id: Option<String>,
    #[serde(default)]
    complete: bool,
}

/// Durable checkpoints for ordered Telegram API action batches.
///
/// The process mutex protects threads; the sidecar file lock protects multiple
/// runtime processes sharing the same spool directory. The lock intentionally
/// spans network calls so one update cannot execute concurrently in two workers.
pub(crate) struct ActionProgressStore {
    path: PathBuf,
    mutex: Mutex<()>,
}

impl ActionProgressStore {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path,
            mutex: Mutex::new(()),
        }
    }

    pub(crate) fn run<F>(
        &self,
        update_id: i64,
        fingerprint: &str,
        actions: &[String],
        mut execute: F,
    ) -> Result<()>
    where
        F: FnMut(&str, Option<&str>) -> Result<Option<String>>,
    {
        if update_id < 0 {
            return Err(Error::Invalid(format!(
                "invalid update id {update_id} for action progress"
            )));
        }
        if fingerprint.len() != MAX_FINGERPRINT_BYTES
            || !fingerprint.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(Error::Invalid("invalid action batch fingerprint".into()));
        }
        if actions.is_empty() {
            return Ok(());
        }

        let _thread_guard = self
            .mutex
            .lock()
            .map_err(|_| Error::Command("action progress lock poisoned".into()))?;
        let _file_guard = FileLock::acquire(&self.lock_path())?;
        let mut state = self.load()?;
        let key = update_id.to_string();
        let existing = state.updates.get(&key).cloned();
        let mut progress = match existing {
            Some(progress) => {
                if progress.fingerprint != fingerprint {
                    return Err(Error::Invalid(format!(
                        "action batch fingerprint changed for update {update_id}; refusing to repeat or skip actions"
                    )));
                }
                if progress.complete {
                    return Ok(());
                }
                progress
            }
            None => {
                if state.updates.len() >= MAX_UPDATES {
                    return Err(Error::Invalid(format!(
                        "action progress capacity ({MAX_UPDATES} updates) is exhausted; refusing to execute a new batch"
                    )));
                }
                let progress = Progress {
                    fingerprint: fingerprint.to_owned(),
                    next_action: 0,
                    last_message_id: None,
                    complete: false,
                };
                state.updates.insert(key.clone(), progress.clone());
                self.save(&state)?;
                progress
            }
        };
        if progress.next_action > actions.len() {
            return Err(Error::Invalid(format!(
                "invalid saved action index {} for update {update_id} with {} actions",
                progress.next_action,
                actions.len()
            )));
        }
        if progress
            .last_message_id
            .as_ref()
            .is_some_and(|id| id.len() > MAX_MESSAGE_ID_BYTES)
        {
            return Err(Error::Invalid("saved last_message_id is too large".into()));
        }
        if progress.next_action == actions.len() {
            progress.complete = true;
            state.updates.insert(key, progress);
            return self.save(&state);
        }

        let mut last_message_id = progress.last_message_id.clone();
        for (index, action) in actions.iter().enumerate().skip(progress.next_action) {
            if let Some(message_id) = execute(action, last_message_id.as_deref())? {
                if message_id.len() > MAX_MESSAGE_ID_BYTES {
                    return Err(Error::Invalid(
                        "last_message_id is too large to checkpoint".into(),
                    ));
                }
                last_message_id = Some(message_id);
            }
            progress.next_action = index + 1;
            progress.last_message_id = last_message_id.clone();
            progress.complete = progress.next_action == actions.len();
            state.updates.insert(key.clone(), progress.clone());
            self.save(&state)?;
        }
        Ok(())
    }

    /// Remove action progress only after the durable queue has acknowledged the update.
    pub(crate) fn ack(&self, update_id: i64) -> Result<()> {
        if update_id < 0 {
            return Err(Error::Invalid(format!(
                "invalid update id {update_id} for action progress ACK"
            )));
        }
        let _thread_guard = self
            .mutex
            .lock()
            .map_err(|_| Error::Command("action progress lock poisoned".into()))?;
        let _file_guard = FileLock::acquire(&self.lock_path())?;
        let mut state = self.load()?;
        if state.updates.remove(&update_id.to_string()).is_some() {
            self.save(&state)?;
        }
        Ok(())
    }

    fn lock_path(&self) -> PathBuf {
        PathBuf::from(format!("{}.lock", self.path.display()))
    }

    fn load(&self) -> Result<ProgressFile> {
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(ProgressFile {
                    version: VERSION,
                    updates: BTreeMap::new(),
                });
            }
            Err(error) => return Err(Error::Invalid(format!("read action progress: {error}"))),
        };
        let size = file.metadata()?.len();
        if size > MAX_FILE_BYTES {
            return Err(Error::Invalid(format!(
                "action progress file exceeds {MAX_FILE_BYTES} bytes"
            )));
        }
        let mut bytes = Vec::with_capacity(size as usize);
        file.read_to_end(&mut bytes)?;
        let state: ProgressFile = serde_json::from_slice(&bytes)
            .map_err(|error| Error::Invalid(format!("decode action progress: {error}")))?;
        if state.version != VERSION {
            return Err(Error::Invalid(format!(
                "unsupported action progress file version {}",
                state.version
            )));
        }
        if state.updates.len() > MAX_UPDATES {
            return Err(Error::Invalid(format!(
                "action progress contains more than {MAX_UPDATES} updates"
            )));
        }
        for (key, progress) in &state.updates {
            if key.parse::<i64>().is_err()
                || progress.fingerprint.len() != MAX_FINGERPRINT_BYTES
                || !progress
                    .fingerprint
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
                || progress
                    .last_message_id
                    .as_ref()
                    .is_some_and(|id| id.len() > MAX_MESSAGE_ID_BYTES)
            {
                return Err(Error::Invalid(
                    "invalid saved action progress record".into(),
                ));
            }
        }
        Ok(state)
    }

    fn save(&self, state: &ProgressFile) -> Result<()> {
        let bytes = serde_json::to_vec(state)
            .map_err(|error| Error::Invalid(format!("encode action progress: {error}")))?;
        if bytes.len() as u64 > MAX_FILE_BYTES {
            return Err(Error::Invalid(format!(
                "action progress file exceeds {MAX_FILE_BYTES} bytes"
            )));
        }
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let mut temporary = None;
        for _ in 0..8 {
            let id = TEMPORARY_ID.fetch_add(1, Ordering::Relaxed);
            let candidate =
                parent.join(format!(".action-progress-{}-{id}.tmp", std::process::id()));
            match open_private_new(&candidate) {
                Ok(file) => {
                    temporary = Some((candidate, file));
                    break;
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(Error::Invalid(format!(
                        "create action progress temporary file: {error}"
                    )))
                }
            }
        }
        let (temporary_path, mut file) = temporary.ok_or_else(|| {
            Error::Invalid("cannot allocate action progress temporary file".into())
        })?;
        let result = (|| -> io::Result<()> {
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary_path, &self.path)?;
            File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary_path);
        }
        result.map_err(|error| Error::Invalid(format!("persist action progress: {error}")))
    }
}

fn open_private_new(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

struct FileLock(File);

impl FileLock {
    fn acquire(path: &Path) -> Result<Self> {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        #[cfg(unix)]
        loop {
            use std::os::fd::AsRawFd;
            let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
            if result == 0 {
                break;
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(Error::Invalid(format!("lock action progress: {error}")));
            }
        }
        #[cfg(not(unix))]
        {
            return Err(Error::Invalid(
                "cross-process action progress locks are unavailable on this platform".into(),
            ));
        }
        Ok(Self(file))
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            unsafe {
                libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::RefCell,
        env,
        time::{SystemTime, UNIX_EPOCH},
    };

    fn temp_path() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        env::temp_dir().join(format!(
            "ll-rs-action-progress-{}-{nonce}.json",
            std::process::id()
        ))
    }

    #[test]
    fn failed_batch_resumes_at_first_unfinished_action_and_ack_clears_progress() {
        let path = temp_path();
        let store = ActionProgressStore::new(path.clone());
        let actions = vec!["first".to_owned(), "second".to_owned(), "third".to_owned()];
        let calls = RefCell::new(Vec::new());
        let first = store.run(42, &"a".repeat(64), &actions, |action, last| {
            calls
                .borrow_mut()
                .push((action.to_owned(), last.map(str::to_owned)));
            if action == "second" {
                return Err(Error::Invalid("temporary API failure".into()));
            }
            Ok((action == "first").then(|| "123".to_owned()))
        });
        assert!(first.is_err());
        assert_eq!(calls.borrow().len(), 2);

        let calls = RefCell::new(Vec::new());
        store
            .run(42, &"a".repeat(64), &actions, |action, last| {
                calls
                    .borrow_mut()
                    .push((action.to_owned(), last.map(str::to_owned)));
                Ok(None)
            })
            .unwrap();
        assert_eq!(
            calls.borrow().as_slice(),
            &[
                ("second".into(), Some("123".into())),
                ("third".into(), Some("123".into()))
            ]
        );

        let mut replay_calls = 0;
        store
            .run(42, &"a".repeat(64), &actions, |_, _| {
                replay_calls += 1;
                Ok(None)
            })
            .unwrap();
        assert_eq!(
            replay_calls, 0,
            "completed progress must survive until queue ACK"
        );
        store.ack(42).unwrap();
        assert!(store.load().unwrap().updates.is_empty());
        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(format!("{}.lock", path.display()));
    }

    #[test]
    fn changed_batch_fingerprint_fails_closed() {
        let path = temp_path();
        let store = ActionProgressStore::new(path.clone());
        let actions = vec!["first".to_owned()];
        store
            .run(9, &"b".repeat(64), &actions, |_, _| Ok(None))
            .unwrap();
        let result = store.run(9, &"c".repeat(64), &actions, |_, _| Ok(None));
        assert!(
            matches!(result, Err(Error::Invalid(message)) if message.contains("fingerprint changed"))
        );
        store.ack(9).unwrap();
        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(format!("{}.lock", path.display()));
    }
}
