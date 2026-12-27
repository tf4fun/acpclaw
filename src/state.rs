use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use agent_client_protocol::schema::v1::SessionId;
use anyhow::{Context, Result, bail};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::types::TurnKey;

#[derive(Clone, Deserialize, Serialize)]
pub struct SessionRecord {
    /// Older versions did not track whether an established session was used.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub empty: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The selector on session/new, before applying any override. Some
    /// agents return the last selected model instead on session/load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<SessionPreview>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<PreviousSession>,
    pub key: TurnKey,
    pub session_id: SessionId,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct PreviousSession {
    pub session_id: SessionId,
    pub initial_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<SessionPreview>,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct SessionPreview {
    pub at: u64,
    pub title: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct WeixinCredentials {
    pub bot_token: String,
    pub account_id: String,
    #[serde(default)]
    pub ilink_user_id: String,
    pub base_url: Option<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct WeixinSync {
    pub sync_buf: String,
    pub context_tokens: BTreeMap<String, String>,
}

/// One shared writer per state directory. Rename commits a write.
pub trait StateStore: Send + Sync {
    /// An unreadable existing file must not be replaced by fresh state.
    fn sessions_read_only(&self) -> bool {
        false
    }
    fn sync_read_only(&self) -> bool {
        false
    }
    fn session_record(&self, key: &TurnKey) -> Result<Option<SessionRecord>>;
    fn session(&self, key: &TurnKey) -> Result<Option<SessionId>> {
        Ok(self.session_record(key)?.map(|record| record.session_id))
    }
    fn save_session(&self, record: SessionRecord) -> BoxFuture<'_, Result<()>>;
    fn credentials(&self) -> Result<Option<WeixinCredentials>>;
    fn save_credentials(&self, value: WeixinCredentials) -> BoxFuture<'_, Result<()>>;
    fn sync(&self, account_id: &str) -> Result<WeixinSync>;
    fn save_sync(&self, account_id: String, value: WeixinSync) -> BoxFuture<'_, Result<()>>;
}

const SESSIONS_FILE: &str = "sessions.json";
const CREDENTIALS_FILE: &str = "weixin-credentials.json";
const SYNC_FILE: &str = "weixin-sync.json";

#[derive(Default)]
struct Inner {
    sessions: Vec<SessionRecord>,
    credentials: Option<WeixinCredentials>,
    sync: BTreeMap<String, WeixinSync>,
}

/// JSON-file-backed store.
///
/// Read snapshots live in memory. Writes are serialized per file, prepared
/// from the current snapshot, written to a unique same-directory `0600`
/// temporary file on a blocking thread (never on the async executor),
/// synced and renamed over the target. A later directory sync warning
/// must not prevent publication in memory. Malformed files are reported
/// at open and are never overwritten with empty defaults.
struct JsonStore {
    sessions_read_only: bool,
    sync_read_only: bool,
    dir: PathBuf,
    inner: Arc<Mutex<Inner>>,
    sessions_write: Arc<tokio::sync::Mutex<()>>,
    credentials_write: Arc<tokio::sync::Mutex<()>>,
    sync_write: Arc<tokio::sync::Mutex<()>>,
}

impl JsonStore {
    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    // Keep the per-file writer lock through rename and in-memory publication,
    // even when the caller drops its future during shutdown.
    async fn commit<T: Serialize + Send + 'static>(
        &self,
        file: &'static str,
        guard: tokio::sync::OwnedMutexGuard<()>,
        value: T,
        publish: impl FnOnce(&mut Inner, T) + Send + 'static,
    ) -> Result<()> {
        let dir = self.dir.clone();
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let mut json = serde_json::to_string_pretty(&value)
                .with_context(|| format!("cannot serialize {file}"))?;
            json.push('\n');
            write_atomic_blocking(&dir, &dir.join(file), &json)?;
            publish(&mut inner.lock().unwrap_or_else(|e| e.into_inner()), value);
            Ok(())
        })
        .await
        .map_err(|e| anyhow::anyhow!("state write task failed: {e}"))?
    }
}

/// Hold the lock across all reads, writes and shutdown. The lock file stays
/// in place so concurrent openers always contend on the same inode.
pub fn lock_daemon(state_dir: &Path) -> Result<File> {
    use rustix::fs::{FlockOperation, Mode, OFlags, flock, open};
    fs::create_dir_all(state_dir)?;
    let fd = open(
        state_dir.join("daemon.lock"),
        OFlags::RDWR | OFlags::CREATE | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::RUSR | Mode::WUSR,
    )
    .context("cannot open state_dir lock")?;
    flock(&fd, FlockOperation::NonBlockingLockExclusive).context(
        "state_dir already in use or cannot be locked. Stop the other daemon before starting",
    )?;
    Ok(fd.into())
}

pub async fn open(state_dir: &Path) -> Result<Arc<dyn StateStore>> {
    open_store(state_dir, Purpose::Strict)
}

/// The daemon has already resolved its credentials with the access policy.
/// Do not read them again, including for disabled channels and explicit tokens.
pub async fn open_for_daemon(state_dir: &Path, weixin: bool) -> Result<Arc<dyn StateStore>> {
    open_store(state_dir, Purpose::Daemon { weixin })
}

/// A confirmed QR login must still be able to replace a damaged login file.
pub async fn open_for_login(state_dir: &Path) -> Result<Arc<dyn StateStore>> {
    open_store(state_dir, Purpose::Login)
}

enum Purpose {
    Strict,
    Daemon { weixin: bool },
    Login,
}

fn load_runtime<T: Default>(file: &str, result: Result<T>) -> (T, bool) {
    match result {
        Ok(snapshot) => (snapshot, false),
        Err(_) => {
            // A deserialization error may include private field values.
            eprintln!(
                "warning: {file} could not be read. Preserving it and using memory only. Repair the file and restart."
            );
            (T::default(), true)
        }
    }
}

fn open_store(state_dir: &Path, purpose: Purpose) -> Result<Arc<dyn StateStore>> {
    if state_dir.as_os_str().is_empty() {
        bail!("state_dir: must not be empty");
    }
    fs::create_dir_all(state_dir)
        .with_context(|| format!("cannot create state directory `{}`", state_dir.display()))?;
    fs::set_permissions(state_dir, fs::Permissions::from_mode(0o700)).with_context(|| {
        format!(
            "cannot set permissions on state directory `{}`",
            state_dir.display()
        )
    })?;

    let sessions_path = state_dir.join(SESSIONS_FILE);
    let sync_path = state_dir.join(SYNC_FILE);
    let (sessions, sessions_read_only) = match purpose {
        Purpose::Strict => (load_sessions(&sessions_path)?, false),
        Purpose::Daemon { .. } => load_runtime(SESSIONS_FILE, load_sessions(&sessions_path)),
        Purpose::Login => (Vec::new(), true),
    };
    let credentials = if matches!(purpose, Purpose::Strict) {
        read_json(&state_dir.join(CREDENTIALS_FILE))?
    } else {
        None
    };
    let (sync, sync_read_only) = match purpose {
        Purpose::Strict => (load_sync(&sync_path)?, false),
        Purpose::Daemon { weixin: true } => load_runtime(SYNC_FILE, load_sync(&sync_path)),
        _ => (BTreeMap::new(), true),
    };

    Ok(Arc::new(JsonStore {
        sessions_read_only,
        sync_read_only,
        dir: state_dir.into(),
        inner: Arc::new(Mutex::new(Inner {
            sessions,
            credentials,
            sync,
        })),
        sessions_write: Default::default(),
        credentials_write: Default::default(),
        sync_write: Default::default(),
    }))
}

/// Move aside only a known-invalid regular file. A read error or a
/// symlink must never be interpreted as an empty snapshot.
pub(crate) fn archive_invalid(path: &Path) -> Result<()> {
    anyhow::ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "expected a state file"
    );
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".corrupt-{}", uuid::Uuid::new_v4().simple()));
    let saved = PathBuf::from(name);
    fs::rename(path, &saved).context("cannot preserve corrupt state")?;
    tracing::error!(backup=%saved.display(),"invalid state file preserved, starting with empty state");
    Ok(())
}

pub(crate) fn read_state_file(path: &Path) -> Result<Option<String>> {
    use rustix::fs::{Mode, OFlags, open};
    let flags =
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let file = match open(path, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(e) => {
            return Err(e).with_context(|| format!("cannot open state file `{}`", path.display()));
        }
    };
    anyhow::ensure!(file.metadata()?.is_file(), "not a regular state file");
    io::read_to_string(file)
        .map(Some)
        .with_context(|| format!("cannot read state file `{}`", path.display()))
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    read_state_file(path)?
        .map(|content| {
            serde_json::from_str(&content).map_err(|e| {
                anyhow::anyhow!("malformed JSON in state file `{}`: {e}", path.display())
            })
        })
        .transpose()
}

fn upsert_session(records: &mut Vec<SessionRecord>, record: SessionRecord) {
    match records.iter_mut().find(|r| r.key == record.key) {
        Some(slot) => *slot = record,
        None => records.push(record),
    }
}

fn load_sessions(path: &Path) -> Result<Vec<SessionRecord>> {
    // In hand-edited files, the last record wins without reordering the keys.
    let mut sessions = Vec::new();
    for record in read_json::<Vec<SessionRecord>>(path)?.unwrap_or_default() {
        upsert_session(&mut sessions, record);
    }
    Ok(sessions)
}

fn load_sync(path: &Path) -> Result<BTreeMap<String, WeixinSync>> {
    Ok(read_json(path)?.unwrap_or_default())
}

/// Use the final destination to scope fault injection in libtest builds.
pub(crate) fn write_bytes(_path: &Path, file: &mut File, bytes: &[u8]) -> io::Result<()> {
    #[cfg(test)]
    crate::storage_faults::before_write(_path, file, bytes)?;
    file.write_all(bytes)
}

pub(crate) fn write_atomic_blocking(dir: &Path, path: &Path, content: &str) -> Result<()> {
    let name = path
        .file_name()
        .context("missing state file name")?
        .to_string_lossy();
    let temp_path = dir.join(format!(".{name}.tmp-{}", uuid::Uuid::new_v4()));
    let mut temp_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp_path)
        .with_context(|| format!("cannot create temporary state file in `{}`", dir.display()))?;

    let write_result = (|| -> io::Result<()> {
        write_bytes(path, &mut temp_file, content.as_bytes())?;
        temp_file.set_permissions(fs::Permissions::from_mode(0o600))?;
        temp_file.sync_all()
    })();
    drop(temp_file);
    if let Err(e) = write_result {
        let _ = fs::remove_file(&temp_path);
        return Err(e).with_context(|| {
            format!(
                "cannot write temporary state file `{}`",
                temp_path.display()
            )
        });
    }

    if let Err(e) = fs::rename(&temp_path, path) {
        let _ = fs::remove_file(&temp_path);
        return Err(e).with_context(|| format!("cannot replace state file `{}`", path.display()));
    }

    let sync_directory = || {
        #[cfg(test)]
        crate::storage_faults::before_dir_sync(path)?;
        File::open(dir)?.sync_all()
    };
    if let Err(error) = sync_directory() {
        tracing::warn!(%error, path = %path.display(),
            "state committed but directory sync failed; rename may not survive power loss");
    }
    Ok(())
}

impl StateStore for JsonStore {
    fn sessions_read_only(&self) -> bool {
        self.sessions_read_only
    }
    fn sync_read_only(&self) -> bool {
        self.sync_read_only
    }

    fn session_record(&self, key: &TurnKey) -> Result<Option<SessionRecord>> {
        let inner = self.lock_inner();
        Ok(inner
            .sessions
            .iter()
            .find(|record| &record.key == key)
            .cloned())
    }

    fn save_session(&self, record: SessionRecord) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            anyhow::ensure!(!self.sessions_read_only, "session snapshot is read-only");
            let guard = self.sessions_write.clone().lock_owned().await;
            let mut next = self.lock_inner().sessions.clone();
            upsert_session(&mut next, record);
            self.commit(SESSIONS_FILE, guard, next, |s, v| s.sessions = v)
                .await
        })
    }

    fn credentials(&self) -> Result<Option<WeixinCredentials>> {
        Ok(self.lock_inner().credentials.clone())
    }

    fn save_credentials(&self, value: WeixinCredentials) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let guard = self.credentials_write.clone().lock_owned().await;
            self.commit(CREDENTIALS_FILE, guard, value, |s, v| {
                s.credentials = Some(v)
            })
            .await
        })
    }

    fn sync(&self, account_id: &str) -> Result<WeixinSync> {
        let inner = self.lock_inner();
        Ok(inner.sync.get(account_id).cloned().unwrap_or_default())
    }

    fn save_sync(&self, account_id: String, value: WeixinSync) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if account_id.trim().is_empty() {
                bail!("sync: account_id must not be blank");
            }
            anyhow::ensure!(!self.sync_read_only, "Weixin sync snapshot is read-only");
            let guard = self.sync_write.clone().lock_owned().await;
            let mut next = self.lock_inner().sync.clone();
            next.insert(account_id, value);
            self.commit(SYNC_FILE, guard, next, |s, v| s.sync = v).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ChannelKind, ChatKey, ChatType};

    fn turn_key(agent: &str, chat_id: &str) -> TurnKey {
        TurnKey {
            agent: agent.to_string(),
            chat: ChatKey {
                channel: ChannelKind::Weixin,
                chat_type: ChatType::Dm,
                chat_id: chat_id.to_string(),
            },
        }
    }

    fn record(agent: &str, chat_id: &str, session: &str) -> SessionRecord {
        SessionRecord {
            initial_model: None,
            preview: None,
            previous: vec![],
            empty: false,
            model: None,
            key: turn_key(agent, chat_id),
            session_id: SessionId::new(session),
        }
    }

    fn credentials(account_id: &str) -> WeixinCredentials {
        WeixinCredentials {
            bot_token: "token-1".into(),
            account_id: account_id.into(),
            ilink_user_id: "user-1".into(),
            base_url: Some("https://ilinkai.weixin.qq.com".into()),
        }
    }

    fn sync_value(buf: &str, peer: &str, token: &str) -> WeixinSync {
        let mut context_tokens = BTreeMap::new();
        context_tokens.insert(peer.to_string(), token.to_string());
        WeixinSync {
            sync_buf: buf.into(),
            context_tokens,
        }
    }

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[tokio::test]
    async fn v04_sessions_with_and_without_model_survive_new_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sessions.json");
        fs::write(&path,r#"[
            {"key":{"agent":"a","chat":{"channel":"weixin","chat_type":"dm","chat_id":"old"}},"session_id":"saved"},
            {"key":{"agent":"a","chat":{"channel":"weixin","chat_type":"dm","chat_id":"second"}},"session_id":"other","model":"alt"}
        ]"#).unwrap();
        let store = open(dir.path()).await.unwrap();
        store
            .save_session(record("a", "new", "current"))
            .await
            .unwrap();
        let store = open(dir.path()).await.unwrap();
        assert_eq!(
            store.session(&turn_key("a", "old")).unwrap(),
            Some(SessionId::new("saved"))
        );
        assert_eq!(
            store
                .session_record(&turn_key("a", "second"))
                .unwrap()
                .unwrap()
                .model
                .as_deref(),
            Some("alt")
        );
        assert!(
            !store
                .session_record(&turn_key("a", "old"))
                .unwrap()
                .unwrap()
                .empty
        );
        assert!(!fs::read_to_string(path).unwrap().contains("token"));
    }

    #[tokio::test]
    async fn directory_sync_warning_publishes_renamed_session_before_the_next_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SESSIONS_FILE);
        let store = open(dir.path()).await.unwrap();
        store.save_session(record("a", "A", "old")).await.unwrap();
        let fault =
            crate::storage_faults::inject(&path, crate::storage_faults::Fault::DirectorySync);
        store.save_session(record("a", "A", "new")).await.unwrap();
        assert_eq!(fault.writes(), 1);
        assert_eq!(
            store.session(&turn_key("a", "A")).unwrap(),
            Some(SessionId::new("new"))
        );
        drop(fault);
        store.save_session(record("a", "B", "other")).await.unwrap();
        let reopened = open(dir.path()).await.unwrap();
        assert_eq!(
            reopened.session(&turn_key("a", "A")).unwrap(),
            Some(SessionId::new("new"))
        );
    }

    #[test]
    fn dropping_a_queued_save_does_not_let_the_next_writer_skip_its_commit() {
        use futures::FutureExt;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store = open(dir.path()).await.unwrap();
            // Hold the only blocking thread. Drop the first caller after its write
            // was queued but before it could rename or publish the new snapshot.
            let (release, wait) = tokio::sync::oneshot::channel();
            let held = tokio::task::spawn_blocking(move || wait.blocking_recv());
            let first = record("a", "A", "first");
            assert!(store.save_session(first.clone()).now_or_never().is_none());
            assert!(store.session(&first.key).unwrap().is_none());
            release.send(()).unwrap();
            held.await.unwrap().unwrap();
            store
                .save_session(record("a", "B", "second"))
                .await
                .unwrap();
            for snapshot in [store, open(dir.path()).await.unwrap()] {
                assert_eq!(
                    snapshot.session(&first.key).unwrap().as_ref(),
                    Some(&first.session_id)
                );
                assert_eq!(
                    snapshot.session(&turn_key("a", "B")).unwrap(),
                    Some(SessionId::new("second"))
                );
            }
        });
    }

    #[tokio::test]
    async fn open_missing_state_is_empty_and_creates_private_dir() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        let store = open(&state_dir).await.unwrap();
        assert!(store.session(&turn_key("a", "c1")).unwrap().is_none());
        assert!(store.credentials().unwrap().is_none());
        let sync = store.sync("acct-1").unwrap();
        assert_eq!(sync.sync_buf, "");
        assert!(sync.context_tokens.is_empty());
        #[cfg(unix)]
        assert_eq!(mode_of(&state_dir), 0o700);
        // Opening must not write any state files.
        assert!(!state_dir.join(SESSIONS_FILE).exists());
        assert!(!state_dir.join(CREDENTIALS_FILE).exists());
        assert!(!state_dir.join(SYNC_FILE).exists());
    }

    #[tokio::test]
    async fn roundtrip_all_three_files_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        let key = turn_key("personal", "peer-1");
        {
            let store = open(&state_dir).await.unwrap();
            store
                .save_session(SessionRecord {
                    initial_model: None,
                    preview: None,
                    previous: vec![],
                    empty: false,
                    model: None,
                    key: key.clone(),
                    session_id: SessionId::new("sess-1"),
                })
                .await
                .unwrap();
            store.save_credentials(credentials("acct-1")).await.unwrap();
            store
                .save_sync("acct-1".into(), sync_value("buf-1", "peer-1", "ctx-1"))
                .await
                .unwrap();
        }

        let store = open(&state_dir).await.unwrap();
        assert_eq!(store.session(&key).unwrap(), Some(SessionId::new("sess-1")));
        let saved = store.credentials().unwrap().unwrap();
        assert_eq!(saved.bot_token, "token-1");
        assert_eq!(saved.account_id, "acct-1");
        assert_eq!(saved.ilink_user_id, "user-1");
        assert_eq!(
            saved.base_url.as_deref(),
            Some("https://ilinkai.weixin.qq.com")
        );
        let sync = store.sync("acct-1").unwrap();
        assert_eq!(sync.sync_buf, "buf-1");
        assert_eq!(
            sync.context_tokens.get("peer-1").map(String::as_str),
            Some("ctx-1")
        );
        assert_eq!(store.sync("unknown").unwrap().sync_buf, "");

        // sessions.json is an array of records with structured keys.
        let raw: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(state_dir.join(SESSIONS_FILE)).unwrap())
                .unwrap();
        let array = raw.as_array().unwrap();
        assert_eq!(array.len(), 1);
        assert_eq!(array[0]["key"]["agent"], "personal");
        assert_eq!(array[0]["key"]["chat"]["channel"], "weixin");
        assert_eq!(array[0]["key"]["chat"]["chat_type"], "dm");
        assert_eq!(array[0]["key"]["chat"]["chat_id"], "peer-1");
        assert_eq!(array[0]["session_id"], "sess-1");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn state_files_are_0600() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        let store = open(&state_dir).await.unwrap();
        store.save_session(record("a", "c1", "s1")).await.unwrap();
        store.save_credentials(credentials("acct")).await.unwrap();
        store
            .save_sync("acct".into(), sync_value("b", "p", "t"))
            .await
            .unwrap();
        assert_eq!(mode_of(&state_dir.join(SESSIONS_FILE)), 0o600);
        assert_eq!(mode_of(&state_dir.join(CREDENTIALS_FILE)), 0o600);
        assert_eq!(mode_of(&state_dir.join(SYNC_FILE)), 0o600);
    }

    #[tokio::test]
    async fn duplicate_keys_keep_first_position_and_last_value_across_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(SESSIONS_FILE);
        let rows = [
            record("a", "A", "old"),
            record("a", "B", "second"),
            record("a", "A", "latest"),
        ];
        fs::write(&path, serde_json::to_vec(&rows).unwrap()).unwrap();
        let store = open(dir.path()).await.unwrap();
        assert_eq!(
            store.session(&rows[0].key).unwrap(),
            Some(SessionId::new("latest"))
        );
        store
            .save_session(record("a", "B", "replacement"))
            .await
            .unwrap();
        store
            .save_session(record("b", "A", "appended"))
            .await
            .unwrap();
        let saved: Vec<SessionRecord> = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(
            saved
                .iter()
                .map(|r| r.session_id.to_string())
                .collect::<Vec<_>>(),
            ["latest", "replacement", "appended"]
        );
    }

    #[tokio::test]
    async fn save_session_replaces_same_key() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        let store = open(&state_dir).await.unwrap();
        store.save_session(record("a", "c1", "s1")).await.unwrap();
        store.save_session(record("a", "c1", "s2")).await.unwrap();
        store.save_session(record("a", "c2", "s3")).await.unwrap();
        assert_eq!(
            store.session(&turn_key("a", "c1")).unwrap(),
            Some(SessionId::new("s2"))
        );
        let raw: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(state_dir.join(SESSIONS_FILE)).unwrap())
                .unwrap();
        assert_eq!(raw.as_array().unwrap().len(), 2);

        let reopened = open(&state_dir).await.unwrap();
        assert_eq!(
            reopened.session(&turn_key("a", "c1")).unwrap(),
            Some(SessionId::new("s2"))
        );
    }

    #[tokio::test]
    async fn concurrent_saves_do_not_lose_keys() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        let store = open(&state_dir).await.unwrap();
        let mut handles = Vec::new();
        for i in 0..16 {
            let store = Arc::clone(&store);
            handles.push(tokio::spawn(async move {
                store
                    .save_session(record("agent", &format!("chat-{i}"), &format!("sess-{i}")))
                    .await
                    .unwrap();
            }));
        }
        // Concurrent sync saves for distinct accounts must also survive.
        let mut sync_handles = Vec::new();
        for i in 0..8 {
            let store = Arc::clone(&store);
            sync_handles.push(tokio::spawn(async move {
                store
                    .save_sync(
                        format!("acct-{i}"),
                        sync_value(&format!("buf-{i}"), "peer", "tok"),
                    )
                    .await
                    .unwrap();
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        for handle in sync_handles {
            handle.await.unwrap();
        }

        let reopened = open(&state_dir).await.unwrap();
        for i in 0..16 {
            assert_eq!(
                reopened
                    .session(&turn_key("agent", &format!("chat-{i}")))
                    .unwrap(),
                Some(SessionId::new(format!("sess-{i}"))),
                "chat-{i} lost"
            );
        }
        for i in 0..8 {
            assert_eq!(
                reopened.sync(&format!("acct-{i}")).unwrap().sync_buf,
                format!("buf-{i}")
            );
        }
    }

    #[tokio::test]
    async fn sync_accounts_are_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        let store = open(&state_dir).await.unwrap();
        store
            .save_sync("acct-a".into(), sync_value("buf-a", "peer-1", "tok-a"))
            .await
            .unwrap();
        store
            .save_sync("acct-b".into(), sync_value("buf-b", "peer-2", "tok-b"))
            .await
            .unwrap();
        // Overwriting one account must not touch the other.
        store
            .save_sync("acct-a".into(), sync_value("buf-a2", "peer-9", "tok-a2"))
            .await
            .unwrap();

        assert_eq!(store.sync("acct-a").unwrap().sync_buf, "buf-a2");
        assert_eq!(
            store
                .sync("acct-a")
                .unwrap()
                .context_tokens
                .get("peer-9")
                .map(String::as_str),
            Some("tok-a2")
        );
        assert_eq!(store.sync("acct-b").unwrap().sync_buf, "buf-b");
        assert_eq!(
            store
                .sync("acct-b")
                .unwrap()
                .context_tokens
                .get("peer-2")
                .map(String::as_str),
            Some("tok-b")
        );

        let reopened = open(&state_dir).await.unwrap();
        assert_eq!(reopened.sync("acct-a").unwrap().sync_buf, "buf-a2");
        assert_eq!(reopened.sync("acct-b").unwrap().sync_buf, "buf-b");
    }

    #[tokio::test]
    async fn malformed_json_is_reported_and_never_overwritten() {
        for file in [SESSIONS_FILE, CREDENTIALS_FILE, SYNC_FILE] {
            let dir = tempfile::tempdir().unwrap();
            let state_dir = dir.path().join("state");
            fs::create_dir_all(&state_dir).unwrap();
            let target = state_dir.join(file);
            for invalid in ["{not json", ""] {
                fs::write(&target, invalid).unwrap();
                let err = open(&state_dir)
                    .await
                    .err()
                    .expect("malformed state must fail");
                let message = format!("{err:#}");
                assert!(message.contains("malformed"), "{file}: {message}");
                assert!(message.contains(file), "{file}: {message}");
                // The malformed file must be left exactly as found.
                assert_eq!(fs::read_to_string(&target).unwrap(), invalid);
            }
        }
    }

    #[tokio::test]
    async fn daemon_isolates_corrupt_components_and_login_only_replaces_confirmed_credentials() {
        use crate::storage_faults::{Fault, inject};
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        for name in [SYNC_FILE, SESSIONS_FILE, CREDENTIALS_FILE] {
            fs::write(dir.join(name), b"broken").unwrap();
        }
        let runtime = open_for_daemon(dir, true).await.unwrap();
        assert!(runtime.sessions_read_only() && runtime.sync_read_only());
        assert!(runtime.save_session(record("a", "c", "id")).await.is_err());
        assert!(
            runtime
                .save_sync("bot".into(), WeixinSync::default())
                .await
                .is_err()
        );
        let login = open_for_login(dir).await.unwrap();
        for fault in [Fault::Denied, Fault::DiskFull] {
            let _fault = inject(&dir.join(CREDENTIALS_FILE), fault);
            assert!(login.save_credentials(credentials("new")).await.is_err());
            assert_eq!(fs::read(dir.join(CREDENTIALS_FILE)).unwrap(), b"broken");
        }
        login.save_credentials(credentials("new")).await.unwrap();
        assert_eq!(
            read_json::<WeixinCredentials>(&dir.join(CREDENTIALS_FILE))
                .unwrap()
                .unwrap()
                .account_id,
            "new"
        );
        for name in [SYNC_FILE, SESSIONS_FILE] {
            assert_eq!(fs::read(dir.join(name)).unwrap(), b"broken");
        }
        fs::write(dir.join(SESSIONS_FILE), "[]").unwrap();
        let runtime = open_for_daemon(dir, true).await.unwrap();
        assert!(runtime.sync_read_only() && !runtime.sessions_read_only());
        runtime.save_session(record("a", "c", "id")).await.unwrap();
    }

    #[tokio::test]
    async fn failed_replacement_preserves_old_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        let store = open(&state_dir).await.unwrap();
        store.save_session(record("a", "c1", "old")).await.unwrap();

        // Force the rename to fail: the target path is now a non-empty
        // directory, which a regular-file rename cannot replace.
        let target = state_dir.join(SESSIONS_FILE);
        fs::remove_file(&target).unwrap();
        fs::create_dir_all(target.join("inner")).unwrap();

        let result = store.save_session(record("a", "c2", "new")).await;
        assert!(result.is_err(), "save over a directory must fail");

        // The in-memory snapshot was not published over the old one.
        assert_eq!(
            store.session(&turn_key("a", "c1")).unwrap(),
            Some(SessionId::new("old"))
        );
        assert!(store.session(&turn_key("a", "c2")).unwrap().is_none());
        // And the thing at the target path was not clobbered.
        assert!(target.join("inner").is_dir());
    }

    #[tokio::test]
    async fn save_sync_rejects_blank_account() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path()).await.unwrap();
        let err = store
            .save_sync("  ".into(), WeixinSync::default())
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("account_id"), "{err:#}");
        assert!(!dir.path().join(SYNC_FILE).exists());
    }
}
