//! Keeps the agent from filling the disk its database lives on.
use crate::engine::DerbyConfig;
use anyhow::Result;
use std::path::Path;
use std::time::Duration;

/// Exit status that asks the parent process to start the agent again at once.
const DISK_LOW: i32 = 75;

fn mb(b: u64) -> u64 {
    b >> 20
}
fn size(d: &Path) -> u64 {
    std::fs::read_dir(d).map_or(0, |d| d.flatten().filter_map(|f| f.metadata().ok()).map(|m| m.len()).sum())
}
fn empty(d: &Path) {
    for f in std::fs::read_dir(d).into_iter().flatten().flatten() {
        let _ = std::fs::remove_file(f.path());
    }
}

/// Returns once there is room to work. Until then nothing is kept that costs disk space.
///
/// Dropping the queue loses nothing: Derby still has the rows, and the destination gets a new copy.
pub fn wait(cfg: &DerbyConfig) -> Result<()> {
    let min = cfg.min_free_mb << 20;
    if min == 0 {
        return Ok(());
    }
    std::fs::create_dir_all(&cfg.state_dir)?;
    let lock = std::fs::File::create(cfg.state_dir.join("lock"))?;
    if lock.try_lock().is_err() {
        return Ok(()); // the files belong to a running agent; opening them reports that
    }
    let shadow = cfg.state_dir.join("shadow.redb");
    let mut said = false;
    loop {
        // A first copy of the rows needs about the size of the tables, and its delivery some more.
        let need = min + if shadow.exists() { (min / 4).min(256 << 20) } else { 2 * size(&cfg.path.join("seg0")) };
        let free = crate::sys::free_space(&cfg.state_dir)?;
        if free >= need {
            if said {
                crate::log(&format!("{} MB free; continuing", mb(free)));
            }
            return Ok(());
        }
        if !said {
            crate::log(&format!("paused: the disk has {} MB free and {} MB are needed. Waiting changes were dropped and will be copied again; the database is not affected", mb(free), mb(need)));
            said = true;
        }
        empty(&cfg.state_dir.join("journal"));
        empty(&cfg.state_dir.join("wal"));
        if crate::sys::free_space(&cfg.state_dir)? < min {
            let _ = std::fs::remove_file(&shadow);
        }
        std::thread::sleep(Duration::from_secs(5));
    }
}

/// Stops the process when space runs low. Its state is consistent at every instant, and the next start waits for room.
pub fn watch(cfg: &DerbyConfig) {
    let (min, dir) = (cfg.min_free_mb << 20, cfg.state_dir.clone());
    if min > 0 {
        std::thread::spawn(move || loop {
            if let Ok(free) = crate::sys::free_space(&dir) {
                if free < min {
                    crate::log(&format!("only {} MB free on the disk; stopping", mb(free)));
                    std::process::exit(DISK_LOW);
                }
            }
            std::thread::sleep(Duration::from_secs(1));
        });
    }
}
