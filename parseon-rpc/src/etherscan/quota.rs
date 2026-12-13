use std::fs::File;
use std::io::{ErrorKind, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::ensure;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

pub(super) struct Quota {
    pub(super) path: Option<PathBuf>,
    interval: Duration,
    limit: u32,
    daily: Daily,
    next: Instant,
    cooldown: Instant,
}

impl Quota {
    pub(super) fn new(per_second: u32, limit: u32) -> Self {
        Self {
            path: None,
            interval: Duration::from_nanos(1_000_000_000_u64.div_ceil(u64::from(per_second))),
            limit,
            daily: Daily::default(),
            next: Instant::now(),
            cooldown: Instant::now(),
        }
    }

    pub(super) fn pause(&mut self, delay: Duration) {
        let delay = delay.clamp(Duration::from_secs(1), Duration::from_hours(24));
        self.cooldown = self.cooldown.max(Instant::now() + delay);
    }

    pub(super) async fn reserve(&mut self) -> anyhow::Result<()> {
        ensure!(Instant::now() >= self.cooldown, "Etherscan is throttled");
        if self.next > Instant::now() {
            tokio::time::sleep_until(self.next).await;
        }
        let day = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs() / 86400;
        let limit = self.limit;
        if let Some(path) = self.path.clone() {
            tokio::task::spawn_blocking(move || Daily::persist(&path, day, limit)).await??;
        } else {
            self.daily.reserve(day, limit)?;
        }
        self.next = Instant::now() + self.interval;
        Ok(())
    }
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Daily {
    etherscan_utc_day: u64,
    calls: u32,
}

impl Daily {
    fn reserve(&mut self, day: u64, limit: u32) -> anyhow::Result<()> {
        ensure!(day >= self.etherscan_utc_day, "Etherscan quota clock moved backwards");
        if day > self.etherscan_utc_day {
            self.etherscan_utc_day = day;
            self.calls = 0;
        }
        ensure!(self.calls < limit, "Etherscan daily quota exhausted");
        self.calls += 1;
        Ok(())
    }

    fn persist(path: &Path, day: u64, limit: u32) -> anyhow::Result<()> {
        let (mut file, created) = match File::create_new(path) {
            Ok(file) => (file, true),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                (File::options().read(true).write(true).open(path)?, false)
            }
            Err(error) => return Err(error.into()),
        };
        file.try_lock()?;
        let mut daily = if created {
            Self::default()
        } else {
            let metadata = file.metadata()?;
            ensure!(metadata.is_file() && metadata.len() < 256, "invalid Etherscan quota file");
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            file.rewind()?;
            serde_json::from_slice(&bytes)
                .map_err(|_| anyhow::anyhow!("invalid Etherscan quota file"))?
        };
        daily.reserve(day, limit)?;
        let record = serde_json::to_vec(&daily)?;
        file.write_all(&record)?;
        file.set_len(record.len() as u64)?;
        file.sync_data()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserves_before_dispatch_and_reopens_without_resetting_usage() {
        let path =
            std::env::temp_dir().join(format!("parseon-etherscan-{}.json", std::process::id()));
        Daily::persist(&path, 12, 2).unwrap();
        Daily::persist(&path, 12, 2).unwrap();
        assert!(Daily::persist(&path, 12, 2).is_err());
        assert!(Daily::persist(&path, 11, 2).is_err());
        Daily::persist(&path, 13, 2).unwrap();
        std::fs::write(&path, b"broken").unwrap();
        assert!(Daily::persist(&path, 13, 2).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"broken");
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn throttling_and_shared_budgets_are_enforced() {
        let mut quota = Quota::new(100, 2);
        quota.reserve().await.unwrap();
        let deadline = quota.next;
        quota.reserve().await.unwrap();
        assert!(Instant::now() >= deadline);
        assert!(quota.reserve().await.is_err());
        let mut limited = Quota::new(100, 2);
        limited.pause(Duration::from_secs(2));
        assert!(limited.reserve().await.is_err());
        assert_eq!(limited.daily.calls, 0);
    }
}
