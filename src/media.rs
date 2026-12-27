mod crypto;
pub use crypto::{decrypt, encrypt, hex, md5};

use crate::types::InboundAttachment;
use anyhow::{Context, Result, ensure};
use std::path::{Path, PathBuf};
use tokio::io::AsyncReadExt;

const LIMIT: usize = 25 * 1024 * 1024;

/// A media directive stays bound to its configured workspace until opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaPath {
    root: PathBuf,
    pub(crate) path: PathBuf,
}

/// Traversal needs search permission only. Pin components without
/// following symlinks, then open the final object with its own flags.
pub(crate) fn directory_flags() -> rustix::fs::OFlags {
    use rustix::fs::OFlags;
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    let access = OFlags::PATH;
    // Darwin O_SEARCH = O_EXEC | O_DIRECTORY. rustix does not expose O_SEARCH.
    #[cfg(target_os = "macos")]
    let access = OFlags::from_bits_retain(0x4000_0000);
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_os = "macos"
    )))]
    let access = OFlags::RDONLY;
    access | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::DIRECTORY
}

pub(crate) fn workspace(home: &Path) -> Result<rustix::fd::OwnedFd> {
    use rustix::fs::{CWD, Mode, openat};
    use std::path::Component;
    let directory = directory_flags();
    let root = if home.is_absolute() { "/" } else { "." };
    let mut dir = openat(CWD, root, directory, Mode::empty())?;
    for part in home.components() {
        match part {
            Component::RootDir | Component::CurDir => continue,
            Component::Normal(name) => dir = openat(&dir, name, directory, Mode::empty())?,
            _ => anyhow::bail!("invalid workspace"),
        }
    }
    Ok(dir)
}

impl MediaPath {
    pub(crate) fn new(home: &Path, path: &str) -> Self {
        Self {
            root: home.to_owned(),
            path: home.join(path),
        }
    }

    // Pin each directory and the final file. Checking canonical paths before a
    // separate open would leave a race with a concurrently running agent.
    pub(crate) fn open(&self) -> Result<std::fs::File> {
        let file = self.open_regular()?;
        ensure!(file.metadata()?.len() <= LIMIT as u64, "media too large");
        Ok(file)
    }

    pub(crate) fn open_regular(&self) -> Result<std::fs::File> {
        use rustix::fs::{Mode, OFlags, openat};
        use std::os::unix::fs::MetadataExt;
        use std::path::Component;
        let relative = self
            .path
            .strip_prefix(&self.root)
            .context("media outside workspace")?;
        let flags =
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
        let directory = directory_flags();
        let mut dir = workspace(&self.root)?;
        let mut parts = relative.components().peekable();
        while let Some(part) = parts.next() {
            if part == Component::CurDir {
                continue;
            }
            let Component::Normal(name) = part else {
                anyhow::bail!("invalid media path")
            };
            if parts.peek().is_some() {
                dir = openat(&dir, name, directory, Mode::empty())?;
            } else {
                let file = std::fs::File::from(openat(&dir, name, flags, Mode::empty())?);
                let metadata = file.metadata()?;
                ensure!(
                    metadata.is_file() && metadata.nlink() == 1,
                    "media must be a regular file with a single link"
                );
                return Ok(file);
            }
        }
        anyhow::bail!("missing media filename")
    }
}

fn directive(line: &str) -> Option<&str> {
    line.trim()
        .strip_prefix("MEDIA:")
        .map(str::trim)
        .filter(|path| !path.is_empty())
}

pub(crate) fn body_len(text: &str) -> usize {
    if !text.contains("MEDIA:") {
        return text.trim().chars().count();
    }
    text.lines()
        .filter(|line| directive(line).is_none())
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .chars()
        .count()
}

pub fn extract(text: &str, home: &Path) -> (String, Vec<MediaPath>) {
    let mut paths = Vec::new();
    let mut lines = Vec::new();
    for line in text.lines() {
        if let Some(path) = directive(line) {
            paths.push(MediaPath::new(home, path));
        } else {
            lines.push(line);
        }
    }
    if paths.is_empty() {
        return (text.into(), paths);
    }
    (lines.join("\n").trim().into(), paths)
}

pub(crate) fn sanitize(filename: &str) -> String {
    let mut name = String::new();
    for c in filename
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim_matches('.')
        .chars()
    {
        if name.len() >= 180 {
            break;
        }
        name.push(if c.is_alphanumeric() || matches!(c, '.' | '-' | '_') {
            c
        } else {
            '_'
        });
    }
    if name.is_empty() {
        "attachment".into()
    } else {
        name
    }
}

// Only the flat directory created by the gateway is in scope. Pin it and
// inspect entries without following links. Never recurse into subdirectories.
fn prune_inbox(home: &Path, days: u32, now: std::time::SystemTime) -> Result<()> {
    use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, openat, statat, unlinkat};
    if days == 0 {
        return Ok(());
    }
    let Some(cutoff) = now
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        .checked_sub(u64::from(days) * 86400)
    else {
        return Ok(());
    };
    let root = workspace(home)?;
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::DIRECTORY;
    let dir = match openat(root, ".inbox", flags, Mode::empty()) {
        Ok(fd) => fd,
        Err(rustix::io::Errno::NOENT) => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let mut failed = false;
    for entry in Dir::read_from(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let info = match statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(info) => info,
            Err(rustix::io::Errno::NOENT) => continue,
            Err(_) => {
                failed = true;
                continue;
            }
        };
        if FileType::from_raw_mode(info.st_mode) == FileType::RegularFile
            && info.st_nlink == 1
            && u64::try_from(info.st_mtime).unwrap_or(0) < cutoff
            && let Err(error) = unlinkat(&dir, name, AtFlags::empty())
            && error != rustix::io::Errno::NOENT
        {
            failed = true;
        }
    }
    ensure!(
        !failed,
        "some old inbox files could not be checked or removed"
    );
    Ok(())
}

pub(crate) async fn maintain_inbox(
    home: PathBuf,
    days: u32,
    failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    stop: tokio_util::sync::CancellationToken,
) {
    let mut timer = tokio::time::interval(std::time::Duration::from_secs(86400));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    while stop.run_until_cancelled(timer.tick()).await.is_some() {
        let dir = home.clone();
        let result = tokio::task::spawn_blocking(move || {
            prune_inbox(&dir, days, std::time::SystemTime::now())
        })
        .await;
        let result = result.map_err(anyhow::Error::from).and_then(|r| r);
        failed.store(result.is_err(), std::sync::atomic::Ordering::Relaxed);
        if let Err(error) = result {
            tracing::warn!(%error,home=%home.display(),"inbox cleanup skipped");
        }
    }
}

pub(crate) struct PromptImage {
    pub mime: String,
    pub data: Vec<u8>,
}

pub(crate) fn write_inbox(home: &Path, name: &str, data: &[u8]) -> Result<()> {
    use rustix::fs::{AtFlags, Mode, OFlags, mkdirat, openat, unlinkat};
    let root = workspace(home)?;
    let mode = Mode::RUSR | Mode::WUSR;
    match mkdirat(&root, ".inbox", mode | Mode::XUSR) {
        Ok(()) | Err(rustix::io::Errno::EXIST) => {}
        Err(e) => return Err(e.into()),
    }
    let dir = openat(root, ".inbox", directory_flags(), Mode::empty())?;
    let flags = OFlags::WRONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::EXCL | OFlags::CREATE;
    // A killed writer may leave a private .part file. Never give an
    // incomplete attachment its final name, even briefly.
    let temp = format!(".{}.part", uuid::Uuid::new_v4().simple());
    let mut file = std::fs::File::from(openat(&dir, temp.as_str(), flags, mode)?);
    let result = (|| -> std::io::Result<()> {
        crate::state::write_bytes(&home.join(".inbox").join(name), &mut file, data)?;
        file.sync_data()?;
        // The final name already includes a UUID. Plain renameat also
        // works on filesystems without RENAME_NOREPLACE.
        rustix::fs::renameat(&dir, temp.as_str(), &dir, name)?;
        Ok(())
    })();
    if let Err(e) = result {
        let _ = unlinkat(&dir, temp.as_str(), AtFlags::empty());
        return Err(e.into());
    }
    Ok(())
}

impl InboundAttachment {
    // Retain a failed attachment through command dispatch. Dropping it
    // would turn a caption like /new into a bare, executable command.
    pub(crate) fn unavailable(client: &reqwest::Client) -> Self {
        Self {
            client: client.clone(),
            filename: String::new(),
            content_type: None,
            url: reqwest::Url::parse("about:invalid").expect("static non-network URL"),
            aes_key: None,
        }
    }

    pub async fn save(&self, home: &Path) -> Result<PathBuf> {
        self.save_for_prompt(home, false)
            .await
            .map(|(path, _)| path)
    }

    /// Keep the downloaded bytes themselves. Reopening the file after the
    /// agent starts would risk sending different data with the user's text.
    pub(crate) async fn save_for_prompt(
        &self,
        home: &Path,
        include_image: bool,
    ) -> Result<(PathBuf, Option<PromptImage>)> {
        ensure!(
            matches!(self.url.scheme(), "http" | "https"),
            "invalid attachment metadata"
        );
        let mut response = self
            .client
            .get(self.url.clone())
            .send()
            .await?
            .error_for_status()?;
        let max = LIMIT + if self.aes_key.is_some() { 16 } else { 0 };
        ensure!(
            response.content_length().is_none_or(|n| n <= max as u64),
            "attachment too large"
        );
        let mut data = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(data.len() + chunk.len() <= max, "attachment too large");
            data.extend_from_slice(&chunk);
        }
        if let Some(key) = self.aes_key {
            data = tokio::task::spawn_blocking(move || decrypt(data, key)).await??;
        }
        ensure!(data.len() <= LIMIT, "attachment too large");
        let home = std::path::absolute(home)?;
        let name = format!(
            "{}-{}",
            uuid::Uuid::new_v4().simple(),
            sanitize(&self.filename)
        );
        let path = home.join(".inbox").join(&name);
        // Pin the same directory for creation, writing and cleanup. If the
        // turn stops during disk I/O the write will still finish or roll back.
        let data = tokio::task::spawn_blocking(move || -> Result<_> {
            write_inbox(&home, &name, &data)?;
            Ok(data)
        })
        .await??;
        let image = if include_image && !data.is_empty() && data.len() <= 5 * 1024 * 1024 {
            self.image_mime(&data)
                .map(|mime| PromptImage { mime, data })
        } else {
            None
        };
        Ok((path, image))
    }

    fn image_mime(&self, data: &[u8]) -> Option<String> {
        let mime = self
            .content_type
            .as_deref()
            .unwrap_or_default()
            .split(';')
            .next()?
            .trim()
            .to_ascii_lowercase();
        if let Some(kind) = mime.strip_prefix("image/") {
            return (!kind.is_empty()
                && kind.len() <= 64
                && kind
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+')))
            .then_some(mime);
        }
        if !matches!(mime.as_str(), "" | "application/octet-stream") {
            return None;
        }
        let guessed = match data {
            [0xff, 0xd8, 0xff, ..] => "image/jpeg",
            _ if data.starts_with(b"\x89PNG\r\n\x1a\n") => "image/png",
            _ if data.starts_with(b"GIF89a") || data.starts_with(b"GIF87a") => "image/gif",
            _ if data.starts_with(b"RIFF") && data.get(8..12) == Some(b"WEBP") => "image/webp",
            _ => return None,
        };
        Some(guessed.to_owned())
    }
}

pub(crate) struct Upload {
    pub name: String,
    pub bytes: Vec<u8>,
    pub kind: MediaKind,
}

pub(crate) enum MediaKind {
    Image,
    Video,
    Voice,
    File,
}

/// Only this stage is known to precede any channel request.
#[derive(Debug)]
pub(crate) struct LocalRead;

impl std::fmt::Display for LocalRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cannot read local media")
    }
}

pub(crate) async fn read(request: &MediaPath) -> Result<Upload> {
    read_file(request).await.context(LocalRead)
}

async fn read_file(request: &MediaPath) -> Result<Upload> {
    let path = &request.path;
    let name = path
        .file_name()
        .context("missing filename")?
        .to_string_lossy()
        .into_owned();
    let kind = match path
        .extension()
        .unwrap_or_default()
        .to_ascii_lowercase()
        .to_str()
    {
        Some("jpg" | "jpeg" | "png" | "webp" | "gif") => MediaKind::Image,
        Some("mp4" | "mov" | "avi" | "mkv" | "webm" | "3gp") => MediaKind::Video,
        Some("silk" | "amr") => MediaKind::Voice,
        _ => MediaKind::File,
    };
    let request = request.clone();
    let file =
        tokio::fs::File::from_std(tokio::task::spawn_blocking(move || request.open()).await??);
    let mut bytes = Vec::new();
    file.take(LIMIT as u64 + 1).read_to_end(&mut bytes).await?;
    ensure!(bytes.len() <= LIMIT, "media too large");
    Ok(Upload { name, bytes, kind })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn randomized_media_extracts_only_nonempty_standalone_directives() {
        let mut cases = crate::test_inputs::Cases(0x34ed_1a00);
        let home = Path::new("/example-workspace");
        for _ in 0..2000 {
            let value = cases.text(&[
                "\nMEDIA:",
                "MEDIA:",
                "media:",
                "xMEDIA:",
                "\r\n  MEDIA: ",
                "../",
                "/",
                "\\",
                "📎.jpg",
            ]);
            let (body, paths) = extract(&value, home);
            let expected: Vec<_> = value
                .split('\n')
                .filter_map(|raw| {
                    let line = raw.trim();
                    let (key, file) = line.split_once(':')?;
                    (key == "MEDIA" && !file.trim().is_empty()).then(|| home.join(file.trim()))
                })
                .collect();
            assert_eq!(
                paths.iter().map(|p| p.path.clone()).collect::<Vec<_>>(),
                expected,
                "{value:?}"
            );
            if paths.is_empty() {
                assert_eq!(body, value);
            }
            for path in paths {
                assert_eq!(path.root, home);
            }
            let name = sanitize(&value);
            assert!(!name.is_empty() && !name.contains(['/', '\\', '\n', '\r', '\0']));
            assert_ne!(name, "..");
        }
    }

    #[test]
    fn inbox_publish_uses_plain_rename_and_never_writes_through_a_destination_link() {
        use std::{fs, os::unix::fs::symlink};
        let tmp = tempfile::tempdir().unwrap();
        let inbox = tmp.path().join(".inbox");
        fs::create_dir(&inbox).unwrap();
        let outside = tmp.path().join("unrelated");
        fs::write(&outside, "keep").unwrap();
        // A deterministic destination lets us distinguish ordinary renameat
        // from renameat2(NOREPLACE) without depending on the host filesystem.
        let name = format!("{}-mock.txt", uuid::Uuid::new_v4().simple());
        let dest = inbox.join(&name);
        symlink(&outside, &dest).unwrap();
        write_inbox(tmp.path(), &name, b"complete").unwrap();
        assert!(!dest.is_symlink());
        assert_eq!(fs::read_to_string(dest).unwrap(), "complete");
        assert_eq!(fs::read_to_string(outside).unwrap(), "keep");
        assert_eq!(fs::read_dir(inbox).unwrap().count(), 1);
    }

    #[test]
    fn inbox_retention_skips_links_directories_and_young_files() {
        use std::{
            fs,
            os::unix::fs::symlink,
            time::{Duration, SystemTime},
        };
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let inbox = home.join(".inbox");
        fs::create_dir_all(inbox.join("subdir")).unwrap();
        let now = SystemTime::now();
        for file in ["old", "fresh", "subdir/nested", "linked"] {
            let f = fs::File::create(inbox.join(file)).unwrap();
            if file != "fresh" {
                f.set_modified(now - Duration::from_secs(2 * 86400))
                    .unwrap();
            }
        }
        fs::hard_link(inbox.join("linked"), tmp.path().join("outside")).unwrap();
        symlink(tmp.path().join("outside"), inbox.join("link")).unwrap();
        symlink(tmp.path(), inbox.join("escape")).unwrap();
        prune_inbox(&home, 0, now).unwrap();
        assert!(inbox.join("old").exists());
        prune_inbox(&home, 1, now).unwrap();
        assert!(!inbox.join("old").exists());
        for file in ["fresh", "subdir/nested", "link", "escape", "linked"] {
            assert!(inbox.join(file).exists(), "{file}");
        }
        fs::rename(&inbox, tmp.path().join("elsewhere")).unwrap();
        symlink(tmp.path().join("elsewhere"), &inbox).unwrap();
        let _ = prune_inbox(&home, 1, now + Duration::from_secs(2 * 86400));
        assert!(inbox.join("fresh").exists());
        let _ = prune_inbox(&inbox, 1, now);
        prune_inbox(&home, 0, now).unwrap();
    }

    #[test]
    fn fips_197_and_pkcs7() {
        let key = std::array::from_fn(|i| i as u8);
        let plain = (0..16).map(|i| i * 17).collect();
        let ciphertext = encrypt(plain, key);
        assert_eq!(hex(&ciphertext[..16]), "69c4e0d86a7b0430d8cdb78070b4c55a");
        assert!(decrypt(ciphertext[..16].to_vec(), key).is_err());
        assert!(decrypt(vec![0; 15], key).is_err());
        for len in 0..=64 {
            let data = vec![42; len];
            let ciphertext = encrypt(data.clone(), key);
            assert_eq!(ciphertext.len(), (len / 16 + 1) * 16);
            assert_eq!(decrypt(ciphertext, key).unwrap(), data);
        }
    }

    #[test]
    fn rfc_1321() {
        for (input, digest) in [
            ("", "d41d8cd98f00b204e9800998ecf8427e"),
            ("a", "0cc175b9c0f1b6a831c399e269772661"),
            ("abc", "900150983cd24fb0d6963f7d28e17f72"),
            ("message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
            (
                "abcdefghijklmnopqrstuvwxyz",
                "c3fcd3d76192e4007dfb496cca67e13b",
            ),
            (
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
                "d174ab98d277d9f5a5611c2c9f419d9f",
            ),
            (
                "12345678901234567890123456789012345678901234567890123456789012345678901234567890",
                "57edf4a22be3c955ac49da2e2107b67a",
            ),
        ] {
            assert_eq!(md5(input.as_bytes()), digest);
        }
    }

    #[test]
    fn directives_and_filenames() {
        let home = Path::new("/agent");
        assert_eq!(
            extract("a MEDIA:x\r\nMEDIA:/tmp/a b.png\r\nb\n MEDIA:file\n", home),
            (
                "a MEDIA:x\nb".into(),
                vec![
                    MediaPath::new(home, "/tmp/a b.png"),
                    MediaPath::new(home, "file")
                ]
            )
        );
        assert_eq!(extract("MEDIA:\n", home), ("MEDIA:\n".into(), vec![]));
        assert_eq!(extract("MEDIA:x", home).0, "");
        assert_eq!(sanitize("../../..\\..\\a\nb.png"), "a_b.png");
        assert_eq!(sanitize(".."), "attachment");
        assert!(sanitize(&"图".repeat(200)).len() < 185);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn outbound_media_stays_below_home() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir_all(home.join("exports")).unwrap();
        let outside = dir.path().join("secret");
        std::fs::write(&outside, b"outside").unwrap();
        let good = home.join("exports/ok.txt");
        std::fs::write(&good, b"ok").unwrap();
        symlink(&outside, home.join("link")).unwrap();
        symlink(dir.path(), home.join("escape")).unwrap();
        std::fs::hard_link(&outside, home.join("alias")).unwrap();
        let file = |s: &str| extract(&format!("MEDIA:{s}"), &home).1.pop().unwrap();
        for s in [
            outside.to_str().unwrap(),
            "../secret",
            "link",
            "escape/secret",
            "alias",
        ] {
            assert!(read(&file(s)).await.is_err(), "unexpected upload: {s}");
        }
        for s in ["exports/ok.txt", good.to_str().unwrap()] {
            assert_eq!(read(&file(s)).await.unwrap().bytes, b"ok");
        }
        let request = file("exports/ok.txt");
        std::fs::remove_file(&good).unwrap();
        symlink(&outside, &good).unwrap();
        assert!(read(&request).await.is_err());
    }

    #[tokio::test]
    async fn upload_under_execute_only_directory() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("file"), "abc").unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o100)).unwrap();
        let result = read(&MediaPath::new(root.path(), "private/file")).await;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(result.unwrap().bytes, b"abc");
    }

    #[tokio::test]
    async fn reject_large_and_non_regular_uploads() {
        let dir = tempfile::tempdir().unwrap();
        assert!(read(&MediaPath::new(dir.path(), ".")).await.is_err());
        let path = dir.path().join("big");
        std::fs::File::create(&path)
            .unwrap()
            .set_len(LIMIT as u64 + 1)
            .unwrap();
        assert!(read(&MediaPath::new(dir.path(), "big")).await.is_err());
    }
}
