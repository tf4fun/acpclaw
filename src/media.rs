mod crypto;
pub use crypto::{decrypt, encrypt, hex, md5};

use crate::types::InboundAttachment;
use anyhow::{Context, Result, ensure};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const LIMIT: usize = 25 * 1024 * 1024;

/// A media directive stays bound to its configured workspace until opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaPath {
    root: PathBuf,
    pub(crate) path: PathBuf,
}

impl MediaPath {
    fn new(home: &Path, path: &str) -> Self {
        Self {
            root: home.to_owned(),
            path: home.join(path),
        }
    }

    // Pin each directory and the final file. Checking canonical paths before a
    // separate open would leave a race with a concurrently running agent.
    fn open(&self) -> Result<std::fs::File> {
        use rustix::fs::{CWD, Mode, OFlags, openat};
        use std::os::unix::fs::MetadataExt;
        use std::path::Component;
        let relative = self
            .path
            .strip_prefix(&self.root)
            .context("media outside workspace")?;
        let flags =
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
        let directory = flags | OFlags::DIRECTORY;
        let mut dir = openat(
            CWD,
            if self.root.is_absolute() { "/" } else { "." },
            directory,
            Mode::empty(),
        )?;
        for part in self.root.components() {
            match part {
                Component::RootDir | Component::CurDir => continue,
                Component::Normal(name) => dir = openat(&dir, name, directory, Mode::empty())?,
                _ => anyhow::bail!("invalid workspace"),
            }
        }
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
                ensure!(metadata.len() <= LIMIT as u64, "media too large");
                return Ok(file);
            }
        }
        anyhow::bail!("missing media filename")
    }
}

pub fn extract(text: &str, home: &Path) -> (String, Vec<MediaPath>) {
    let mut paths = Vec::new();
    let mut lines = Vec::new();
    for line in text.lines() {
        if let Some(path) = line
            .trim()
            .strip_prefix("MEDIA:")
            .map(str::trim)
            .filter(|p| !p.is_empty())
        {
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

fn sanitize(filename: &str) -> String {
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

impl InboundAttachment {
    pub async fn save(&self, home: &Path) -> Result<PathBuf> {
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
        let dir = std::path::absolute(home)?.join(".inbox");
        tokio::fs::create_dir_all(&dir).await?;
        ensure!(
            tokio::fs::symlink_metadata(&dir).await?.is_dir(),
            "invalid inbox directory"
        );
        let path = dir.join(format!(
            "{}-{}",
            uuid::Uuid::new_v4().simple(),
            sanitize(&self.filename)
        ));
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .await?;
        if let Err(e) = async {
            file.write_all(&data).await?;
            file.flush().await
        }
        .await
        {
            let _ = tokio::fs::remove_file(&path).await;
            return Err(e.into());
        }
        Ok(path)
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

pub(crate) async fn read(request: &MediaPath) -> Result<Upload> {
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
