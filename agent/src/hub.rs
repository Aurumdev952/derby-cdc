//! What consumers (built-in sinks and HTTP clients) share: a snapshot of the shadow, then the journal.
use crate::journal::{Entry, Journal, Op, Reader};
use crate::schema::{Img, Table};
use crate::store::Store;
use crate::wal::Lsn;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct State {
    /// Oldest log record still needed (start of the oldest open transaction).
    pub restart: Lsn,
    /// Next log record to read.
    pub pos: Lsn,
    pub last: (Lsn, u32),
    pub journal_end: u64,
    pub next_heap: u32,
    pub next_table: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tracked {
    pub table: Table,
    pub container: u64,
    pub heap: u32,
    /// Commits before this LSN are already in the image.
    pub gate: Lsn,
}
#[derive(Debug, Clone, Default, Serialize)]
pub struct Status {
    pub derby_path: String,
    pub tables: Vec<String>,
    pub skipped: Vec<(String, String)>,
    pub log_position: String,
    pub transactions: u64,
    pub rows: u64,
    pub open_transactions: usize,
    pub last_change_ms: u64,
    pub reimages: u64,
    pub caught_up: bool,
    pub ready: bool,
    pub log_retention: &'static str,
}

pub struct Hub {
    /// Names this state directory, so a destination can tell two computers apart.
    pub instance: String,
    pub store: Store,
    pub journal: Journal,
    pub status: Mutex<Status>,
    pub slots: Slots,
}

const HOLD: &str = " (taking a snapshot)";
pub struct Slots {
    path: PathBuf,
    m: Mutex<BTreeMap<String, u64>>,
}
impl Slots {
    pub fn open(path: PathBuf) -> Result<Slots> {
        let m = match std::fs::read(&path) {
            Ok(b) => serde_json::from_slice(&b).context("slots.json")?,
            Err(_) => BTreeMap::new(),
        };
        Ok(Slots { path, m: Mutex::new(m) })
    }
    fn save(&self, m: &BTreeMap<String, u64>) -> Result<()> {
        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec(m)?)?;
        Ok(crate::sys::replace(&tmp, &self.path)?)
    }
    pub fn get(&self, n: &str) -> Option<u64> {
        self.m.lock().unwrap().get(n).copied()
    }
    pub fn all(&self) -> BTreeMap<String, u64> {
        self.m.lock().unwrap().clone()
    }
    /// Keep the journal from `pos` for a consumer that is taking a snapshot. This is not a position to resume from:
    /// only `ack` creates that, so a snapshot that was cut short is taken again from the start.
    ///
    /// Returns where an earlier attempt began. Its consumer may already hold rows that were deleted since, and the new
    /// snapshot cannot say so; replaying the changes from there does.
    pub fn hold(&self, n: &str, pos: u64) -> Result<Option<u64>> {
        let mut m = self.m.lock().unwrap();
        let held = format!("{n}{HOLD}");
        let earlier = [m.remove(n), m.remove(&held)].into_iter().flatten().min().filter(|p| *p < pos);
        m.insert(held, earlier.unwrap_or(pos));
        self.save(&m)?;
        Ok(earlier)
    }
    /// Move a slot forward, or create it. Never moves backwards, so a late acknowledgement is harmless.
    pub fn ack(&self, n: &str, pos: u64) -> Result<()> {
        let mut m = self.m.lock().unwrap();
        let held = m.remove(&format!("{n}{HOLD}")).is_some();
        let e = m.entry(n.to_owned()).or_insert(0);
        if pos > *e || held {
            *e = pos.max(*e);
            self.save(&m)?;
        }
        Ok(())
    }
    pub fn drop(&self, n: &str) -> Result<bool> {
        let mut m = self.m.lock().unwrap();
        let had = m.remove(n).is_some() | m.remove(&format!("{n}{HOLD}")).is_some();
        self.save(&m)?;
        Ok(had)
    }
    /// Invalidate slots too far behind to keep, so an abandoned consumer cannot fill the disk.
    pub fn expire(&self, below: u64) -> Result<Vec<String>> {
        let mut m = self.m.lock().unwrap();
        let gone: Vec<String> = m.iter().filter(|(_, p)| **p < below).map(|(n, _)| n.clone()).collect();
        if !gone.is_empty() {
            gone.iter().for_each(|n| {
                m.remove(n);
            });
            self.save(&m)?;
        }
        Ok(gone)
    }
}

pub struct Row {
    /// Journal position just past this row: unique and increasing.
    pub pos: u64,
    pub table: Arc<Table>,
    pub op: Op,
    pub lsn: Lsn,
    pub xid: u64,
    pub ts: u64,
    pub before: Option<Img>,
    pub after: Option<Img>,
}
pub enum Msg {
    Row(Row),
    /// This definition applies from here on.
    Schema(Arc<Table>),
    Drop(Arc<Table>),
    /// End of a source transaction: everything before `pos` is a consistent state.
    Commit { pos: u64, lsn: Lsn, xid: u64, ts: u64 },
    /// Nothing new within the wait time.
    Idle,
}

pub struct Feed {
    hub: Arc<Hub>,
    reader: Reader,
    tables: HashMap<u32, Option<Arc<Table>>>,
    want: Vec<String>,
}
impl Feed {
    /// Continue from `pos`. `None` when that position is no longer available and a new snapshot is needed.
    pub fn resume(hub: &Arc<Hub>, pos: u64, want: Vec<String>) -> Result<Option<Feed>> {
        Ok(Reader::open(&hub.journal, pos)?.map(|reader| Feed { hub: hub.clone(), reader, tables: HashMap::new(), want }))
    }
    /// Read every current row, then continue from the exact point the rows were consistent at.
    /// `f` gets each table before its rows; the returned feed starts at the snapshot position.
    pub fn snapshot(hub: &Arc<Hub>, want: Vec<String>, mut f: impl FnMut(u64, &Arc<Table>, Option<Img>) -> Result<()>) -> Result<Feed> {
        let snap = hub.store.read()?;
        let r = &snap;
        let st: State = r.meta("state")?.context("the agent has not finished its first image yet")?;
        let feed = Feed::resume(hub, st.journal_end, want)?.context("snapshot position is not in the journal")?;
        for t in r.meta::<Vec<Tracked>>("tables")?.unwrap_or_default() {
            if !feed.wants(&t.table) {
                continue;
            }
            let table = Arc::new(t.table.clone());
            f(st.journal_end, &table, None)?;
            r.scan(t.heap, table.stored(), |rid, mut img| {
                if table.row_id {
                    row_id(&mut img, t.container, rid.page, rid.rec);
                }
                f(st.journal_end, &table, Some(img))
            })?;
        }
        Ok(feed)
    }
    fn wants(&self, t: &Table) -> bool {
        self.want.is_empty() || self.want.iter().any(|w| w.eq_ignore_ascii_case(&t.full()))
    }
    /// A table version by id, or `None` if this feed does not want the table.
    fn table(&mut self, id: u32) -> Result<Option<Arc<Table>>> {
        if !self.tables.contains_key(&id) {
            let t: Option<Table> = self.hub.store.read()?.meta(&format!("table:{id}"))?;
            let Some(t) = t else { bail!("journal refers to unknown table version {id}") };
            let keep = self.wants(&t).then(|| Arc::new(t));
            self.tables.insert(id, keep);
        }
        Ok(self.tables[&id].clone())
    }
    pub fn pos(&self) -> u64 {
        self.reader.pos
    }
    pub fn next(&mut self, wait: Duration) -> Result<Msg> {
        loop {
            let pos = self.reader.pos;
            let mut end = self.hub.journal.end();
            if end <= pos {
                end = self.hub.journal.wait(pos, wait);
            }
            match self.reader.next(&self.hub.journal, end)? {
                None => return Ok(Msg::Idle),
                Some(Entry::Commit { lsn, xid, ts, .. }) => return Ok(Msg::Commit { pos: self.reader.pos, lsn, xid, ts }),
                Some(Entry::Schema { table }) => {
                    if let Some(t) = self.table(table)? {
                        return Ok(Msg::Schema(t));
                    }
                }
                Some(Entry::Drop { table }) => {
                    if let Some(t) = self.table(table)? {
                        return Ok(Msg::Drop(t));
                    }
                }
                Some(Entry::Row { op, table, lsn, xid, ts, before, after, .. }) => {
                    if let Some(table) = self.table(table)? {
                        return Ok(Msg::Row(Row { pos: self.reader.pos, table, op, lsn, xid, ts, before, after }));
                    }
                }
            }
        }
    }
}

/// Append the synthetic key column, in Derby's VARCHAR encoding like any other value.
pub fn row_id(img: &mut Img, container: u64, page: u64, rec: u32) {
    let s = format!("{container}:{page}:{rec}");
    let mut b = (s.len() as u16).to_be_bytes().to_vec();
    b.extend_from_slice(s.as_bytes());
    crate::schema::push_col(img, Some(&b));
}
