use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use agent_client_protocol::schema::v1::SessionId;
use anyhow::{Context, Result, bail};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::types::TurnKey;

#[derive(Clone, Deserialize, Serialize)]
pub struct SessionRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub key: TurnKey,
    pub session_id: SessionId,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct WeixinCredentials {
    pub bot_token: String,
    pub account_id: String,
    pub ilink_user_id: String,
    pub base_url: Option<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct WeixinSync {
    pub sync_buf: String,
    pub context_tokens: BTreeMap<String, String>,
}

/// One shared writer per state directory. Successful writes are durable.
pub trait StateStore: Send + Sync {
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
/// synced, renamed over the target, and the directory is synced before the
/// new snapshot is published. A failed write therefore leaves both the old
/// file and the in-memory snapshot untouched. Malformed files are reported
/// at open and are never overwritten with empty defaults.
struct JsonStore {
    sessions_path: PathBuf,
    credentials_path: PathBuf,
    sync_path: PathBuf,
    inner: Arc<Mutex<Inner>>,
    sessions_write: Arc<tokio::sync::Mutex<()>>,
    credentials_write: Arc<tokio::sync::Mutex<()>>,
    sync_write: Arc<tokio::sync::Mutex<()>>,
}

impl JsonStore {
    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

pub async fn open(state_dir: &Path) -> Result<Arc<dyn StateStore>> {
    if state_dir.as_os_str().is_empty() {
        bail!("state_dir: must not be empty");
    }
    fs::create_dir_all(state_dir)
        .with_context(|| format!("cannot create state directory `{}`", state_dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(state_dir, fs::Permissions::from_mode(0o700)).with_context(|| {
            format!(
                "cannot set permissions on state directory `{}`",
                state_dir.display()
            )
        })?;
    }

    let sessions_path = state_dir.join(SESSIONS_FILE);
    let credentials_path = state_dir.join(CREDENTIALS_FILE);
    let sync_path = state_dir.join(SYNC_FILE);

    let sessions = load_sessions(&sessions_path)?;
    let credentials = load_credentials(&credentials_path)?;
    let sync = load_sync(&sync_path)?;

    Ok(Arc::new(JsonStore {
        sessions_path,
        credentials_path,
        sync_path,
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

fn read_state_file(path: &Path) -> Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(content) => Ok(Some(content)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("cannot read state file `{}`", path.display())),
    }
}

fn load_sessions(path: &Path) -> Result<Vec<SessionRecord>> {
    let Some(content) = read_state_file(path)? else {
        return Ok(Vec::new());
    };
    let records: Vec<SessionRecord> = serde_json::from_str(&content)
        .map_err(|e| anyhow::anyhow!("malformed JSON in state file `{}`: {e}", path.display()))?;
    // Normalize duplicate keys in a hand-edited file: last write wins.
    let mut deduped: Vec<SessionRecord> = Vec::new();
    for record in records {
        match deduped.iter_mut().find(|r| r.key == record.key) {
            Some(slot) => *slot = record,
            None => deduped.push(record),
        }
    }
    Ok(deduped)
}

fn load_credentials(path: &Path) -> Result<Option<WeixinCredentials>> {
    let Some(content) = read_state_file(path)? else {
        return Ok(None);
    };
    let credentials: WeixinCredentials = serde_json::from_str(&content)
        .map_err(|e| anyhow::anyhow!("malformed JSON in state file `{}`: {e}", path.display()))?;
    Ok(Some(credentials))
}

fn load_sync(path: &Path) -> Result<BTreeMap<String, WeixinSync>> {
    let Some(content) = read_state_file(path)? else {
        return Ok(BTreeMap::new());
    };
    let sync: BTreeMap<String, WeixinSync> = serde_json::from_str(&content)
        .map_err(|e| anyhow::anyhow!("malformed JSON in state file `{}`: {e}", path.display()))?;
    Ok(sync)
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Write `content` to `path` atomically: unique temp file in the same
/// directory, sync, rename, sync the directory. Runs on a blocking thread.
async fn write_atomic(
    path: PathBuf,
    content: String,
    guard: tokio::sync::OwnedMutexGuard<()>,
    inner: Arc<Mutex<Inner>>,
    publish: impl FnOnce(&mut Inner) + Send + 'static,
) -> Result<()> {
    let dir = path
        .parent()
        .map(Path::to_path_buf)
        .context("state file path has no parent directory")?;
    // Dropping a turn future cannot cancel a blocking write. Keep the file
    // lock through publication even if the caller goes away during shutdown.
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        write_atomic_blocking(&dir, &path, &content)?;
        publish(&mut inner.lock().unwrap_or_else(|e| e.into_inner()));
        Ok(())
    })
    .await
    .map_err(|e| anyhow::anyhow!("state write task failed: {e}"))?
}

pub(crate) fn write_atomic_blocking(dir: &Path, path: &Path, content: &str) -> Result<()> {
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "state".to_string());
    for _ in 0..16 {
        let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temp_path = dir.join(format!(
            ".{file_name}.tmp-{}-{counter}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut temp_file = match options.open(&temp_path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("cannot create temporary state file in `{}`", dir.display())
                });
            }
        };

        let write_result = (|| -> io::Result<()> {
            temp_file.write_all(content.as_bytes())?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                temp_file.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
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
            return Err(e)
                .with_context(|| format!("cannot replace state file `{}`", path.display()));
        }

        // Sync the directory so the rename itself is durable.
        let dir_file = File::open(dir)
            .with_context(|| format!("cannot open state directory `{}`", dir.display()))?;
        dir_file
            .sync_all()
            .with_context(|| format!("cannot sync state directory `{}`", dir.display()))?;
        return Ok(());
    }
    bail!(
        "cannot create a unique temporary state file in `{}`",
        dir.display()
    )
}

impl StateStore for JsonStore {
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
            let guard = self.sessions_write.clone().lock_owned().await;
            let mut next = self.lock_inner().sessions.clone();
            match next.iter_mut().find(|r| r.key == record.key) {
                Some(slot) => *slot = record,
                None => next.push(record),
            }
            let mut content =
                serde_json::to_string_pretty(&next).context("cannot serialize sessions")?;
            content.push('\n');
            write_atomic(
                self.sessions_path.clone(),
                content,
                guard,
                self.inner.clone(),
                move |s| s.sessions = next,
            )
            .await
        })
    }

    fn credentials(&self) -> Result<Option<WeixinCredentials>> {
        Ok(self.lock_inner().credentials.clone())
    }

    fn save_credentials(&self, value: WeixinCredentials) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let guard = self.credentials_write.clone().lock_owned().await;
            let mut content =
                serde_json::to_string_pretty(&value).context("cannot serialize credentials")?;
            content.push('\n');
            write_atomic(
                self.credentials_path.clone(),
                content,
                guard,
                self.inner.clone(),
                move |s| s.credentials = Some(value),
            )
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
            let guard = self.sync_write.clone().lock_owned().await;
            let mut next = self.lock_inner().sync.clone();
            next.insert(account_id.clone(), value);
            let mut content = serde_json::to_string_pretty(&next)
                .context("cannot serialize weixin sync state")?;
            content.push('\n');
            write_atomic(
                self.sync_path.clone(),
                content,
                guard,
                self.inner.clone(),
                move |s| s.sync = next,
            )
            .await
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
            fs::write(&target, "{not json").unwrap();
            let err = open(&state_dir)
                .await
                .err()
                .expect("malformed state must fail");
            let message = format!("{err:#}");
            assert!(message.contains("malformed"), "{file}: {message}");
            assert!(message.contains(file), "{file}: {message}");
            // The malformed file must be left exactly as found.
            assert_eq!(fs::read_to_string(&target).unwrap(), "{not json");
        }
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
