//! Built-in destinations. A sink stores rows and a position; `drive` handles snapshots, resuming and retries.
#[cfg(feature = "clickhouse")]
mod clickhouse;
#[cfg(feature = "gateway")]
mod gateway;
#[cfg(feature = "kafka")]
mod kafka;
#[cfg(feature = "postgres")]
mod postgres;

use crate::hub::{Feed, Hub, Msg, Row};
use crate::schema::{Img, Table};
use anyhow::{bail, Result};
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Deserialize, Clone)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum SinkConfig {
    #[cfg(feature = "postgres")]
    Postgres(postgres::Config),
    #[cfg(feature = "clickhouse")]
    Clickhouse(clickhouse::Config),
    #[cfg(feature = "kafka")]
    Kafka(kafka::Config),
    #[cfg(feature = "gateway")]
    Gateway(gateway::Config),
    Stdout {
        #[serde(default)]
        tables: Vec<String>,
    },
}

pub enum Change {
    Row(Row),
    /// The table is new or its definition changed; every version is announced, in order.
    Schema(Arc<Table>),
    /// Dropped or renamed in Derby.
    Drop(Arc<Table>),
}

pub enum At {
    Pos(u64),
    /// It has no usable copy: take a snapshot.
    Nothing,
    /// It cannot tell: trust the agent's own record.
    Unknown,
}

pub trait Sink {
    /// What the destination itself knows about how far it got.
    fn position(&mut self) -> Result<At>;
    fn snapshot_begin(&mut self) -> Result<()>;
    fn snapshot_table(&mut self, t: &Arc<Table>) -> Result<()>;
    fn snapshot_row(&mut self, t: &Arc<Table>, pos: u64, img: Img) -> Result<()>;
    fn snapshot_end(&mut self, pos: u64) -> Result<()>;
    /// Apply whole source transactions ending at `pos`.
    fn apply(&mut self, changes: Vec<Change>, pos: u64) -> Result<()>;
    /// Called about once a second while nothing changes.
    fn idle(&mut self) -> Result<()> {
        Ok(())
    }
}

pub fn start(c: SinkConfig, hub: Arc<Hub>) -> Result<()> {
    let (name, tables) = match &c {
        #[cfg(feature = "postgres")]
        SinkConfig::Postgres(c) => (c.name.clone().unwrap_or("postgres".into()), c.tables.clone()),
        #[cfg(feature = "clickhouse")]
        SinkConfig::Clickhouse(c) => (c.name.clone().unwrap_or("clickhouse".into()), c.tables.clone()),
        #[cfg(feature = "kafka")]
        SinkConfig::Kafka(c) => (c.name.clone().unwrap_or("kafka".into()), c.tables.clone()),
        #[cfg(feature = "gateway")]
        SinkConfig::Gateway(c) => ("gateway".into(), c.columns.keys().cloned().collect()),
        SinkConfig::Stdout { tables } => ("stdout".into(), tables.clone()),
    };
    static NAMES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(vec![]);
    if NAMES.lock().unwrap().contains(&name) {
        bail!("two sinks are named {name}; give one a different name");
    }
    NAMES.lock().unwrap().push(name.clone());
    std::thread::spawn(move || {
        let slot = format!("sink:{name}");
        let mut wait = 1;
        loop {
            let t = Instant::now();
            let r = make(&c, &name, &hub).and_then(|mut s| drive(&hub, &slot, &tables, &mut *s));
            if t.elapsed() > Duration::from_secs(60) {
                wait = 1;
            }
            crate::log(&format!("sink {name}: {:#}; retrying in {wait}s", r.unwrap_err()));
            std::thread::sleep(Duration::from_secs(wait));
            wait = (wait * 2).min(60);
        }
    });
    Ok(())
}
fn make(c: &SinkConfig, name: &str, hub: &Hub) -> Result<Box<dyn Sink>> {
    let _ = (name, hub);
    Ok(match c {
        #[cfg(feature = "postgres")]
        SinkConfig::Postgres(c) => Box::new(postgres::Pg::new(c.clone(), name)?),
        #[cfg(feature = "clickhouse")]
        SinkConfig::Clickhouse(c) => Box::new(clickhouse::Ch::new(c.clone())?),
        #[cfg(feature = "kafka")]
        SinkConfig::Kafka(c) => Box::new(kafka::Kafka::new(c.clone())?),
        #[cfg(feature = "gateway")]
        SinkConfig::Gateway(c) => Box::new(gateway::Gateway::new(c.clone(), hub.instance.clone())?),
        SinkConfig::Stdout { .. } => Box::new(Stdout(String::new(), Default::default())),
    })
}

const MAX_ROWS: usize = 20_000;
const MAX_BYTES: usize = 32 << 20;

fn drive(hub: &Arc<Hub>, slot: &str, want: &[String], s: &mut dyn Sink) -> Result<std::convert::Infallible> {
    while !hub.status.lock().unwrap().ready {
        std::thread::sleep(Duration::from_millis(50));
    }
    let at = s.position()?;
    let resume = match at {
        At::Pos(p) => Some(p),
        At::Nothing => None,
        At::Unknown => hub.slots.get(slot),
    };
    let resumed = match resume {
        Some(p) => Feed::resume(hub, p, want.to_vec())?,
        None => None,
    };
    let append_only = matches!(at, At::Unknown);
    let mut feed = match resumed {
        Some(f) => {
            hub.slots.ack(slot, f.pos())?;
            f
        }
        None => {
            let earlier = hub.slots.hold(slot, hub.journal.end())?;
            let (t, mut n) = (Instant::now(), 0u64);
            s.snapshot_begin()?;
            let f = Feed::snapshot(hub, want.to_vec(), |pos, t, img| match img {
                None => s.snapshot_table(t),
                Some(i) => {
                    n += 1;
                    s.snapshot_row(t, pos, i)
                }
            })?;
            s.snapshot_end(f.pos())?;
            // A destination that only appends still has the rows of a snapshot that was cut short: replay their deletes.
            let f = match earlier.filter(|_| append_only) {
                Some(p) => Feed::resume(hub, p, want.to_vec())?.unwrap_or(f),
                None => f,
            };
            hub.slots.ack(slot, f.pos())?;
            crate::log(&format!("{slot}: snapshot of {n} rows delivered in {:.1}s", t.elapsed().as_secs_f32()));
            f
        }
    };
    let (mut rows, mut bytes) = (vec![], 0);
    let mut ready = None;
    loop {
        // Once something is ready, take only what is already there; otherwise block.
        match feed.next(if ready.is_some() { Duration::ZERO } else { Duration::from_secs(1) })? {
            Msg::Row(r) => {
                bytes += r.before.as_ref().map_or(0, Vec::len) + r.after.as_ref().map_or(0, Vec::len);
                rows.push(Change::Row(r));
                continue;
            }
            Msg::Schema(t) => {
                rows.push(Change::Schema(t));
                continue;
            }
            Msg::Drop(t) => {
                rows.push(Change::Drop(t));
                continue;
            }
            Msg::Commit { pos, .. } => {
                ready = Some(pos);
                if rows.len() < MAX_ROWS && bytes < MAX_BYTES {
                    continue;
                }
            }
            Msg::Idle if ready.is_none() => s.idle()?,
            Msg::Idle => {}
        }
        if let Some(pos) = ready.take() {
            s.apply(std::mem::take(&mut rows), pos)?;
            bytes = 0;
            hub.slots.ack(slot, pos)?;
        }
    }
}

struct Stdout(String, std::collections::HashSet<u32>);
impl Stdout {
    fn flush(&mut self) -> Result<()> {
        use std::io::Write;
        let mut o = std::io::stdout().lock();
        o.write_all(self.0.as_bytes())?;
        self.0.clear();
        Ok(o.flush()?)
    }
}
impl Sink for Stdout {
    fn position(&mut self) -> Result<At> {
        Ok(At::Nothing)
    }
    fn snapshot_begin(&mut self) -> Result<()> {
        Ok(())
    }
    fn snapshot_table(&mut self, t: &Arc<Table>) -> Result<()> {
        self.1.insert(t.id);
        crate::server::table_line(t, &mut self.0)?;
        self.0.push('\n');
        Ok(())
    }
    fn snapshot_row(&mut self, t: &Arc<Table>, pos: u64, img: Img) -> Result<()> {
        let r = Row { pos, table: t.clone(), op: crate::journal::Op::Read, lsn: 0, xid: 0, ts: 0, before: None, after: Some(img) };
        crate::server::row_line(&r, &mut self.0)?;
        self.0.push('\n');
        if self.0.len() > 1 << 16 {
            self.flush()?;
        }
        Ok(())
    }
    fn snapshot_end(&mut self, _: u64) -> Result<()> {
        self.flush()
    }
    fn apply(&mut self, changes: Vec<Change>, _: u64) -> Result<()> {
        for c in changes {
            let r = match c {
                Change::Row(r) => r,
                Change::Schema(t) => {
                    self.snapshot_table(&t)?;
                    continue;
                }
                Change::Drop(t) => {
                    self.0.push_str(&format!("{{\"k\":\"drop\",\"table\":{}}}\n", serde_json::to_string(&*t)?));
                    continue;
                }
            };
            if self.1.insert(r.table.id) {
                self.snapshot_table(&r.table)?;
            }
            crate::server::row_line(&r, &mut self.0)?;
            self.0.push('\n');
        }
        self.flush()
    }
}
