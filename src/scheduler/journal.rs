//! Durable claims and notification cooldowns, shared by all configured jobs.
//! Writes are serialized on the blocking pool, including during shutdown.
use super::{Cron, ScheduleConfig};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

const FILE: &str = "schedules.json";

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Failures {
    busy: u8,
    last: BTreeMap<String, u64>,
}

impl Failures {
    pub(crate) fn busy_retry_delay(&self) -> Option<u64> {
        match self.busy {
            1 => Some(5),
            2 => Some(15),
            _ => None,
        }
    }

    pub(crate) fn notify(&mut self, reason: &str, at: u64) -> bool {
        if reason == "busy" {
            self.busy = self.busy.saturating_add(1);
            if self.busy < 3 {
                return false;
            }
        } else {
            self.busy = 0;
        }
        match reason {
            "silent" | "ok" => {
                self.last.clear();
                return false;
            }
            "failed" | "timeout" | "gate error" | "unavailable" | "busy" => {}
            _ => return false,
        }
        if self
            .last
            .iter()
            .any(|(key, last)| at.saturating_sub(*last) < if key == reason { 86400 } else { 3600 })
        {
            return false;
        }
        self.last.insert(reason.to_owned(), at);
        true
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Entry {
    cron: Option<String>,
    interval: Option<u64>,
    zone: String,
    pub(super) processed: u64,
    pub(super) last: Option<(u64, String)>,
    pub(super) failures: Failures,
}

impl Entry {
    pub(super) fn due(
        &self,
        job: &ScheduleConfig,
        cron: &Cron,
        tz: &jiff::tz::TimeZone,
        at: u64,
        startup: bool,
    ) -> Option<u64> {
        let window = job.catch_up_secs.unwrap_or(0);
        if startup && window == 0 {
            return None;
        }
        let mut earliest = at.saturating_sub(window);
        if !startup {
            earliest = earliest.min(at / 60 * 60);
        }
        cron.latest(tz, self.processed.max(earliest.saturating_sub(1)), at)
    }

    pub(super) fn claim(&mut self, at: u64) {
        self.processed = self.processed.max(at);
        self.last = Some((at, "running".into()));
    }
}

type Records = BTreeMap<String, Entry>;

#[derive(Clone)]
pub(super) struct Journal {
    pub(super) reset: bool,
    dir: PathBuf,
    entries: Arc<Mutex<Records>>,
}

impl Journal {
    pub(super) fn open(dir: &Path) -> Result<Self> {
        let path = dir.join(FILE);
        let mut reset = false;
        let entries = match fs::symlink_metadata(&path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Records::new(),
            meta => {
                let meta = meta?;
                ensure!(meta.is_file(), "not a regular schedule journal");
                let records = if meta.len() <= 4 * 1024 * 1024 {
                    serde_json::from_slice::<Records>(&fs::read(&path)?).ok()
                } else {
                    None
                };
                if let Some(records) = records {
                    records
                } else {
                    crate::state::archive_invalid(&path)?;
                    reset = true;
                    Records::new()
                }
            }
        };
        Ok(Self {
            reset,
            dir: dir.into(),
            entries: Arc::new(Mutex::new(entries)),
        })
    }

    pub(super) fn load(&self, job: &ScheduleConfig, zone: &str, at: u64) -> Entry {
        self.entries
            .lock()
            .unwrap()
            .get(&job.name)
            .filter(|e| e.cron == job.cron && e.zone == zone && e.interval == job.every_secs)
            .cloned()
            .unwrap_or_else(|| Entry {
                cron: job.cron.clone(),
                interval: job.every_secs,
                zone: zone.to_owned(),
                processed: at,
                last: None,
                failures: Failures::default(),
            })
    }

    pub(super) async fn save(&self, name: &str, entry: &Entry) -> Result<()> {
        let (db, name, entry) = (self.clone(), name.to_owned(), entry.clone());
        tokio::task::spawn_blocking(move || {
            let mut entries = db.entries.lock().unwrap();
            // Publish only a committed snapshot. Another job must not flush
            // an unsuccessful claim on the next successful write.
            let mut next = entries.clone();
            next.insert(name, entry);
            let json = serde_json::to_string(&next)?;
            ensure!(json.len() <= 4 * 1024 * 1024, "schedule journal full");
            crate::state::write_atomic_blocking(&db.dir, &db.dir.join(FILE), &json)?;
            *entries = next;
            Ok(())
        })
        .await?
    }
}
