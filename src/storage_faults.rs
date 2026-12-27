//! Exercise the real writers with errors scoped to a unique test directory.
//! Only libtest builds contain the injection hook.
use crate::types::{ChannelKind, ChatKey, ChatType};
use std::{
    fs::{self, File},
    io::{self, Write},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    sync::Mutex,
};

#[derive(Clone, Copy)]
pub(crate) enum Fault {
    Denied,
    DiskFull,
    Killed,
    DirectorySync,
}

struct Target {
    path: PathBuf,
    fault: Fault,
    writes: usize,
}
static FAULTS: Mutex<Vec<Target>> = Mutex::new(Vec::new());

pub(crate) struct Injection(PathBuf);

pub(crate) fn inject(path: &Path, fault: Fault) -> Injection {
    FAULTS.lock().unwrap().push(Target {
        path: path.to_owned(),
        fault,
        writes: 0,
    });
    Injection(path.to_owned())
}

impl Injection {
    pub(crate) fn writes(&self) -> usize {
        FAULTS
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.path == self.0)
            .unwrap()
            .writes
    }
}

impl Drop for Injection {
    fn drop(&mut self) {
        FAULTS
            .lock()
            .unwrap()
            .retain(|target| target.path != self.0);
    }
}

pub(crate) fn before_dir_sync(path: &Path) -> io::Result<()> {
    for target in FAULTS.lock().unwrap().iter_mut() {
        if path.starts_with(&target.path) && matches!(target.fault, Fault::DirectorySync) {
            target.writes += 1;
            return Err(io::Error::from_raw_os_error(
                rustix::io::Errno::NOSPC.raw_os_error(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn before_write(path: &Path, file: &mut File, bytes: &[u8]) -> io::Result<()> {
    let fault = FAULTS
        .lock()
        .unwrap()
        .iter_mut()
        .find(|target| {
            path.starts_with(&target.path) && !matches!(target.fault, Fault::DirectorySync)
        })
        .map(|target| {
            target.writes += 1;
            target.fault
        });
    let Some(fault) = fault else { return Ok(()) };
    if matches!(fault, Fault::Denied) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    file.write_all(&bytes[..bytes.len() / 2])?;
    if matches!(fault, Fault::Killed) {
        // This branch is armed only in a subprocess running one exact test.
        use rustix::process::{Signal, getpid, kill_process};
        kill_process(getpid(), Signal::KILL).unwrap();
        unreachable!();
    }
    Err(io::Error::from_raw_os_error(
        rustix::io::Errno::NOSPC.raw_os_error(),
    ))
}

const JSON: &[(&str, &str)] = &[
    ("sessions.json", "[]"),
    ("reminders.json", r#"{"last":0,"items":[]}"#),
    ("schedules.json", "{}"),
    ("outbox.json", "[]"),
    (
        "weixin-credentials.json",
        r#"{"account_id":"test","bot_token":"mock"}"#,
    ),
    ("weixin-sync.json", "{}"),
];
const FILE: &str = "image.jpg";
const DATA: &[u8] = b"real mock file contents";

async fn log(home: &Path, text: &str) -> io::Result<()> {
    crate::memory::append_turn(
        home,
        &ChatKey {
            channel: ChannelKind::Weixin,
            chat_type: ChatType::Dm,
            chat_id: "mock".into(),
        },
        Some("sender"),
        text,
        "reply",
    )
    .await
}

fn history(home: &Path) -> Vec<u8> {
    let mut files = fs::read_dir(home.join("conversations"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect::<Vec<_>>();
    files.sort();
    files
        .into_iter()
        .flat_map(|p| fs::read(p).unwrap())
        .collect()
}

#[tokio::test]
async fn denied_and_full_disk_preserve_all_committed_json_snapshots_and_allow_retry() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    for (name, old) in JSON {
        let path = dir.join(name);
        fs::write(&path, old).unwrap();
        let next = format!("{old}\n  ");
        for fault in [Fault::Denied, Fault::DiskFull] {
            let _scope = inject(&path, fault);
            let result = crate::state::write_atomic_blocking(dir, &path, &next);
            assert!(result.is_err(), "unexpected write to {name}");
            assert_eq!(fs::read_to_string(&path).unwrap(), *old);
            assert!(
                !fs::read_dir(dir)
                    .unwrap()
                    .flatten()
                    .any(|f| f.file_name().to_string_lossy().contains(".tmp-"))
            );
        }
        crate::state::write_atomic_blocking(dir, &path, &next).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), next);
    }
    crate::state::open(dir).await.unwrap();
}

#[tokio::test]
async fn write_errors_keep_attachments_private_and_preserve_partial_history_for_next_append() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    crate::memory::ensure_memory_scaffold(dir).unwrap();
    log(dir, "first").await.unwrap();
    let original = history(dir);
    for fault in [Fault::Denied, Fault::DiskFull] {
        let _log = inject(&dir.join("conversations"), fault);
        let _inbox = inject(&dir.join(".inbox"), fault);
        assert!(crate::media::write_inbox(dir, FILE, DATA).is_err());
        assert_eq!(fs::read_dir(dir.join(".inbox")).unwrap().count(), 0);
        assert!(log(dir, "an incomplete entry").await.is_err());
        let data = history(dir);
        assert!(data.starts_with(&original));
        assert_eq!(
            data.len() > original.len(),
            matches!(fault, Fault::DiskFull)
        );
    }
    crate::media::write_inbox(dir, FILE, DATA).unwrap();
    assert_eq!(fs::read(dir.join(".inbox").join(FILE)).unwrap(), DATA);
    log(dir, "next").await.unwrap();
    assert!(
        String::from_utf8(history(dir))
            .unwrap()
            .contains("user: next")
    );
}

#[tokio::test]
async fn killing_a_writer_halfway_cannot_publish_partial_json_or_an_attachment() {
    const CHILD: &str = "ACPCLAW_TEST_CRASH_WRITER";
    if let Ok(name) = std::env::var(CHILD) {
        let dir = std::env::current_dir().unwrap();
        assert!(dir.join(".crash-test").is_file());
        let _inject = inject(&dir.join(&name), Fault::Killed);
        match name.as_str() {
            ".inbox" => crate::media::write_inbox(&dir, FILE, DATA).unwrap(),
            "conversations" => log(&dir, "unconfirmed".repeat(30).as_str()).await.unwrap(),
            name if JSON.iter().any(|(key, _)| key == &name) => {
                crate::state::write_atomic_blocking(
                    &dir,
                    &dir.join(name),
                    r#"{"pending":"replacement"}"#,
                )
                .unwrap();
            }
            _ => panic!("unexpected target"),
        }
        panic!("failed to inject SIGKILL");
    }
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().canonicalize().unwrap();
    fs::write(dir.join(".crash-test"), "").unwrap();
    crate::memory::ensure_memory_scaffold(&dir).unwrap();
    log(&dir, "original").await.unwrap();
    let original = history(&dir);
    for (name, old) in JSON
        .iter()
        .copied()
        .chain([("conversations", ""), (".inbox", "")])
    {
        if name.ends_with(".json") {
            fs::write(dir.join(name), old).unwrap();
        }
        let output=std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("storage_faults::killing_a_writer_halfway_cannot_publish_partial_json_or_an_attachment")
            .current_dir(&dir).env(CHILD,name).output().unwrap();
        assert_eq!(output.status.signal(), Some(9), "{name}: {output:?}");
        match name {
            ".inbox" => {
                assert!(
                    !dir.join(".inbox").join(FILE).exists(),
                    "a partial download was published"
                );
                crate::media::write_inbox(&dir, FILE, DATA).unwrap();
                assert_eq!(fs::read(dir.join(".inbox").join(FILE)).unwrap(), DATA);
            }
            "conversations" => {
                assert!(history(&dir).starts_with(&original));
                log(&dir, "after crash").await.unwrap();
                let text = String::from_utf8(history(&dir)).unwrap();
                assert!(
                    text.contains("user: after crash")
                        && text.rsplit_once("## ").unwrap().0.ends_with('\n'),
                    "new entry merged with an incomplete turn"
                );
            }
            _ => {
                let path = dir.join(name);
                assert_eq!(fs::read_to_string(&path).unwrap(), old);
                crate::state::write_atomic_blocking(&dir, &path, old).unwrap();
            }
        }
    }
    crate::state::open(&dir).await.unwrap();
}
