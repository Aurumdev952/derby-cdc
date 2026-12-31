//! Turns Derby's log into committed row changes and keeps the shadow, journal and log position in step.
use crate::hub::{row_id, Hub, Slots, State, Status, Tracked};
use crate::image;
use crate::journal::{Entry, Journal, Op, Writer};
use crate::schema::*;
use crate::store::{Rid, Store, R as Before, W};
use crate::wal::*;
use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerbyConfig {
    /// Derby database directory (the one containing service.properties).
    pub path: PathBuf,
    /// Where the agent keeps its shadow, journal and retained log files. Best on the same filesystem as `path`.
    pub state_dir: PathBuf,
    #[serde(default = "all")]
    pub tables: Vec<String>,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default = "d64")]
    pub cache_mb: usize,
    /// A consumer that falls further behind than this is dropped and must take a new snapshot.
    #[serde(default = "d4096")]
    pub max_journal_mb: u64,
    /// Row data of open transactions to hold in memory; beyond this it is read from the log again at commit.
    #[serde(default = "d64")]
    pub max_transaction_memory_mb: usize,
    /// Delete Derby's archived log files once neither Derby nor the agent needs them.
    #[serde(default)]
    pub prune_archived_logs: bool,
    /// Pause and give back the queue's disk space while less than this is free, so the database never runs out. 0: off.
    #[serde(default)]
    pub min_free_mb: u64,
}
fn all() -> Vec<String> {
    vec!["*".into()]
}
fn d64() -> usize {
    64
}
fn d4096() -> u64 {
    4096
}

const BATCH_OPS: usize = 50_000;

struct Txn {
    xid: u64,
    lsn: Lsn,
    ops: Vec<Rec>,
}
impl Txn {
    fn large(&self) -> bool {
        self.ops.iter().any(|o| o.spilled)
    }
}

pub struct Engine {
    cfg: DerbyConfig,
    filter: Filter,
    db: Db,
    wal: WalDir,
    hub: Arc<Hub>,
    jdir: PathBuf,
    jw: Writer,
    st: State,
    tables: Vec<Tracked>,
    /// The system catalogs, in `CATALOGS` order; `table` is unused.
    cats: Vec<Tracked>,
    open: HashMap<u64, Vec<Rec>>,
    open_bytes: usize,
    _lock: std::fs::File,
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

impl Engine {
    pub fn open(cfg: DerbyConfig) -> Result<(Engine, Arc<Hub>)> {
        let db = Db::open(&cfg.path)?;
        std::fs::create_dir_all(&cfg.state_dir).with_context(|| format!("cannot create {}", cfg.state_dir.display()))?;
        let lock = std::fs::File::create(cfg.state_dir.join("lock"))?;
        if lock.try_lock().is_err() {
            bail!("another agent is already using {}", cfg.state_dir.display());
        }
        let keep = cfg.state_dir.join("wal");
        std::fs::create_dir_all(&keep)?;
        let mut wal = WalDir { live: db.log.clone(), keep: Some(keep), spill: cfg.max_transaction_memory_mb << 20 };
        let newest = WalDir::files(&wal.live)?.pop_last().ok_or_else(|| anyhow!("no log files in {}", wal.live.display()))?;
        let retention = if wal.retain(newest) {
            "hard links"
        } else if db.archive {
            wal.keep = None;
            "Derby log archive mode"
        } else {
            wal.keep = None;
            crate::log("warning: cannot hard-link Derby's log files into state_dir (different filesystem or owner). Changes made while the agent is down will be recovered as net differences, not individual transactions.");
            "none"
        };
        let store = Store::open(&cfg.state_dir.join("shadow.redb"), cfg.cache_mb << 20)?;
        let (st, tables, cats) = {
            let r = store.read()?;
            (r.meta::<State>("state")?, r.meta::<Vec<Tracked>>("tables")?.unwrap_or_default(), r.meta::<Vec<Tracked>>("catalogs")?.unwrap_or_default())
        };
        let st = st.unwrap_or_default();
        let fresh = if st.journal_end == 0 { (now() / 1000) << 30 } else { st.journal_end };
        let jdir = cfg.state_dir.join("journal");
        let (journal, jw) = Journal::open(&jdir, fresh)?;
        let status = Status { derby_path: cfg.path.display().to_string(), log_retention: retention, ..Default::default() };
        let named = cfg.state_dir.join("instance");
        let instance = match std::fs::read_to_string(&named) {
            Ok(s) if !s.is_empty() => s,
            _ => {
                let s = format!("{:x}-{:x}", SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos(), std::process::id());
                std::fs::write(&named, &s)?;
                s
            }
        };
        let hub = Arc::new(Hub { instance, store, journal, status: Mutex::new(status), slots: Slots::open(cfg.state_dir.join("slots.json"))? });
        let filter = Filter { include: cfg.tables.clone(), exclude: cfg.exclude.clone() };
        let e = Engine { cfg, filter, db, wal, hub: hub.clone(), jdir, jw, st, tables, cats, open: HashMap::new(), open_bytes: 0, _lock: lock };
        Ok((e, hub))
    }

    /// Runs until an unrecoverable error.
    pub fn run(mut self) -> Result<()> {
        self.keep_logs();
        let mut failures = 0;
        let mut reason = match self.st.journal_end {
            0 => Some("first start".to_string()),
            _ if !Tail::same_history(&self.wal, self.st.last) => Some("Derby's log no longer matches what was read before (files were removed, or the database was restored)".into()),
            _ => {
                // Finish any table change that was interrupted by a crash.
                self.sync_tables().err().map(|e| format!("{e:#}"))
            }
        };
        loop {
            if let Some(why) = reason.take() {
                crate::log(&format!("imaging all tables: {why}"));
                self.full()?;
            }
            let began = Instant::now();
            let Err(e) = self.follow() else { return Ok(()) };
            // Anything unexpected in the log is healed the same way: image the tables again and emit the differences.
            failures = if began.elapsed() > Duration::from_secs(60) { 1 } else { failures + 1 };
            if failures > 3 {
                return Err(e.context("giving up after repeated failures"));
            }
            reason = Some(format!("{e:#}"));
        }
    }

    /// Link new log files as they appear, independently of how busy decoding is.
    fn keep_logs(&self) {
        let wal = self.wal.clone();
        if wal.keep.is_some() {
            std::thread::spawn(move || {
                let mut from = 0;
                loop {
                    wal.retain(from);
                    from = WalDir::files(&wal.live).ok().and_then(|f| f.last().copied()).unwrap_or(from);
                    std::thread::sleep(Duration::from_millis(50));
                }
            });
        }
    }

    fn follow(&mut self) -> Result<()> {
        self.open.clear();
        self.open_bytes = 0;
        let mut tail = Tail::open(self.wal.clone(), self.st.restart)?;
        crate::log(&format!("streaming {} tables from log position {}", self.tables.len(), show(self.st.restart)));
        let mut map = self.containers();
        let (mut idle, mut saved) = (0u32, Instant::now());
        self.report(false);
        loop {
            let (mut ready, mut ops, mut caught_up) = (vec![], 0, false);
            while ops < BATCH_OPS {
                let Some(r) = tail.next()? else {
                    caught_up = true;
                    break;
                };
                match r.kind {
                    Kind::End { commit } => {
                        if let Some(o) = self.open.remove(&r.xid) {
                            self.open_bytes -= o.iter().map(|x| x.data.len()).sum::<usize>();
                            if commit && r.lsn >= self.st.pos {
                                ops += o.len();
                                ready.push(Txn { xid: r.xid, lsn: r.lsn, ops: o });
                            }
                        }
                    }
                    Kind::Undo(at) => {
                        if let Some(v) = self.open.get_mut(&r.xid) {
                            if let Ok(i) = v.binary_search_by_key(&at, |o| o.lsn) {
                                self.open_bytes -= v.remove(i).data.len();
                            }
                        }
                    }
                    Kind::Other | Kind::PageNoop | Kind::Checkpoint { .. } | Kind::Checksum { .. } => {}
                    _ if map.contains(&r.container) => {
                        self.open_bytes += r.data.len();
                        self.open.entry(r.xid).or_default().push(r);
                        if self.open_bytes > self.wal.spill && self.wal.keep.is_some() {
                            spill(&mut self.open);
                            self.open_bytes = 0;
                        }
                    }
                    _ => {}
                }
            }
            // Transactions can still be open from before `pos` after a restart, so compare by LSN, never assume.
            let pos = tail.lsn().max(self.st.pos);
            let advanced = pos != self.st.pos;
            self.st.restart = self.open.values().filter_map(|v| v.first()).map(|r| r.lsn).min().unwrap_or(pos).min(pos);
            if advanced {
                (self.st.pos, self.st.last) = (pos, tail.last);
            }
            if !ready.is_empty() {
                idle = 0;
                if self.apply(ready)? {
                    self.sync_tables()?;
                    map = self.containers();
                }
                saved = Instant::now();
            } else if advanced && saved.elapsed() > Duration::from_secs(5) {
                self.save()?; // keep the restart point moving when only untracked tables change
                saved = Instant::now();
            }
            if caught_up {
                if idle % 100 == 0 {
                    self.gc()?;
                    self.report(true);
                }
                idle += 1;
                std::thread::sleep(Duration::from_millis(if idle < 200 { 2 } else { 10 }));
            } else {
                self.report(false);
            }
        }
    }
    fn containers(&self) -> HashSet<u64> {
        self.cats.iter().chain(&self.tables).map(|t| t.container).collect()
    }
    fn report(&self, caught_up: bool) {
        let mut s = self.hub.status.lock().unwrap();
        s.tables = self.tables.iter().map(|t| t.table.full()).collect();
        (s.log_position, s.open_transactions, s.caught_up, s.ready) = (show(self.st.pos), self.open.len(), caught_up, true);
    }
    fn save(&mut self) -> Result<()> {
        let st = &self.st;
        self.hub.store.write(true, |w| w.set_meta("state", st))?;
        self.release()
    }
    fn release(&self) -> Result<()> {
        self.wal.release(self.st.restart >> 32);
        if self.cfg.prune_archived_logs {
            if let Ok((redo, undo)) = checkpoint(&self.wal) {
                let below = self.st.restart.min(redo).min(undo) >> 32;
                // Keep one spare file behind the oldest anyone needs.
                for n in WalDir::files(&self.wal.live)?.range(..below.saturating_sub(1)) {
                    let _ = std::fs::remove_file(self.wal.live.join(format!("log{n}.dat")));
                }
            }
        }
        Ok(())
    }
    /// Free journal space no consumer needs, and drop consumers that are too far behind.
    fn gc(&self) -> Result<()> {
        let end = self.hub.journal.end();
        for n in self.hub.slots.expire(end.saturating_sub(self.cfg.max_journal_mb << 20))? {
            crate::log(&format!("consumer {n} fell more than {} MB behind and was dropped; it will take a new snapshot", self.cfg.max_journal_mb));
        }
        self.hub.journal.release(self.hub.slots.all().values().copied().min().unwrap_or(end).min(end));
        Ok(())
    }

    /// Commit a batch of source transactions. Returns true if the set of tables needs attention.
    fn apply(&mut self, batch: Vec<Txn>) -> Result<bool> {
        let Engine { hub, wal, filter, jdir, jw, st, tables, cats, .. } = self;
        let (mut rows, mut txns, mut resync, ts) = (0u64, 0u64, false, now());
        let Some(first) = batch.first() else { return Ok(false) };
        let mut log = Tail::open(wal.clone(), first.ops.first().map_or(st.restart, |o| o.lsn))?;
        // A transaction too large to hold is applied alone: its old images are then read from the store as it was before.
        // Only the last step is durable, and it is the one that moves our position, so a crash repeats the whole batch.
        let groups: Vec<&[Txn]> = batch.chunk_by(|a, b| !a.large() && !b.large()).collect();
        for (i, group) in groups.iter().enumerate() {
            let last = i + 1 == groups.len();
            let old = if group[0].large() { Some(hub.store.read()?) } else { None };
            hub.store.write(last, |w| {
                for t in *group {
                    let mut c = Commit { w, old: old.as_ref(), log: &mut log, jw, jdir, st, tables, cats, filter, ts };
                    let (n, dirty) = c.run(t).with_context(|| format!("applying transaction {} committed at {}", t.xid, show(t.lsn)))?;
                    rows += n as u64;
                    txns += (n > 0) as u64;
                    resync |= dirty;
                }
                if last {
                    jw.sync()?;
                    st.journal_end = jw.end;
                    w.set_meta("state", st)?;
                }
                Ok(())
            })?;
        }
        hub.journal.publish(jw);
        if rows > 0 {
            let mut s = hub.status.lock().unwrap();
            s.rows += rows;
            s.transactions += txns;
            s.last_change_ms = ts;
        }
        self.release()?;
        Ok(resync)
    }

    /// Definitions Derby has now, for tables we are asked to follow.
    fn desired(&self) -> Result<Vec<(Table, u64)>> {
        let r = self.hub.store.read()?;
        let mut cat = vec![];
        for (c, n) in self.cats.iter().zip(CATALOG_COLS) {
            let mut v = vec![];
            r.scan(c.heap, n, |_, i| {
                v.push(i);
                Ok(())
            })?;
            cat.push(v);
        }
        let (t, bad) = user_tables(&cat)?;
        self.hub.status.lock().unwrap().skipped = bad.into_iter().filter(|b| self.filter.matches(&b.0)).collect();
        Ok(t.into_iter().filter(|t| self.filter.matches(&t.0.full())).collect())
    }

    /// Reconcile the tables we follow with the catalogs: dropped, created, rewritten or redefined tables.
    fn sync_tables(&mut self) -> Result<()> {
        for _ in 0..20 {
            let want = self.desired()?;
            let mut todo = vec![];
            for (t, c) in &want {
                match self.tables.iter().find(|x| x.table.full() == t.full()) {
                    Some(x) if x.container == *c && x.table.same_shape(t) => {}
                    old => todo.push((t.clone(), *c, old.cloned())),
                }
            }
            let gone: Vec<Tracked> = self.tables.iter().filter(|x| !want.iter().any(|(t, _)| t.full() == x.table.full())).cloned().collect();
            // Dropped or replaced again since: its catalog change is further along in the log, and handled when we get there.
            todo.retain(|t| self.db.container(t.1).exists());
            if todo.is_empty() && gone.is_empty() {
                return Ok(());
            }
            for g in &gone {
                crate::log(&format!("{} was dropped or renamed", g.table.full()));
            }
            match self.reimage(todo, gone, false) {
                Err(e) if e.downcast_ref::<image::ContainerGone>().is_some() => continue,
                r => return r,
            }
        }
        bail!("table definitions keep changing")
    }

    /// Image everything, catalogs included, and restart the log position from there.
    fn full(&mut self) -> Result<()> {
        let t0 = Instant::now();
        self.wal.reset();
        let used: HashSet<u32> = self.tables.iter().chain(&self.cats).map(|t| t.heap).collect();
        self.hub.store.write(false, |w| w.heaps()?.into_iter().filter(|h| !used.contains(h)).try_for_each(|h| w.drop_heap(h)))?;
        let blank = |name: &str, container, heap| Tracked { table: Table { id: 0, schema: "SYS".into(), name: name.into(), columns: vec![], key: vec![], row_id: false }, container, heap, gate: 0 };
        let old_cats = std::mem::take(&mut self.cats);
        // SYSCONGLOMERATES says where everything is, but by table id; the core catalogs' own rows carry fixed names in SYSTABLES.
        let h = self.heap_id();
        image::take(&self.db, &self.wal, &self.hub.store, &[(self.db.conglomerates, h)]).context("reading SYSCONGLOMERATES")?;
        let cong = self.scan(h, 8)?;
        self.hub.store.write(false, |w| w.drop_heap(h))?;
        let heaps = conglomerate_names(&cong)?;
        let find = |name: &str| -> Option<u64> {
            let id = cong.iter().find_map(|r| {
                let c: Vec<_> = cols(r).collect();
                // System indexes are named <TABLE>_INDEX1; use that to map a name to its table id.
                (text(c[3]) == format!("{name}_INDEX1") || text(c[3]) == format!("{name}_HEAP")).then(|| text(c[1]))
            })?;
            heaps.iter().find(|h| h.0 == id).map(|h| h.1)
        };
        for name in CATALOGS {
            let c = find(name).ok_or_else(|| anyhow!("cannot locate the system table {name}"))?;
            let h = self.heap_id();
            self.cats.push(blank(name, c, h));
        }
        for t in &old_cats {
            self.hub.store.write(false, |w| w.drop_heap(t.heap))?;
        }
        for _ in 0..10 {
            let all: Vec<_> = self.cats.iter().map(|c| (c.container, c.heap)).collect();
            self.hub.store.write(false, |w| all.iter().try_for_each(|c| w.drop_heap(c.1)))?;
            image::take(&self.db, &self.wal, &self.hub.store, &all).context("reading the system catalogs")?;
            let want = self.desired()?;
            let old = self.tables.clone();
            let todo: Vec<_> = want.iter().map(|(t, c)| (t.clone(), *c, old.iter().find(|x| x.table.full() == t.full()).cloned())).collect();
            let gone = old.iter().filter(|x| !want.iter().any(|(t, _)| t.full() == x.table.full())).cloned().collect();
            match self.reimage(todo, gone, true) {
                Ok(()) => {
                    crate::log(&format!("imaged {} tables in {:.1}s; position {}", self.tables.len(), t0.elapsed().as_secs_f32(), show(self.st.pos)));
                    return Ok(());
                }
                Err(e) if e.downcast_ref::<image::ContainerGone>().is_some() || e.downcast_ref::<Moved>().is_some() => crate::log(&format!("{e:#}; starting over")),
                Err(e) => return Err(e),
            }
            self.tables = old;
        }
        bail!("table definitions keep changing")
    }
    fn heap_id(&mut self) -> u32 {
        self.st.next_heap += 1;
        self.st.next_heap
    }
    fn scan(&self, heap: u32, n: usize) -> Result<Rows> {
        let mut v = vec![];
        self.hub.store.read()?.scan(heap, n, |_, i| {
            v.push(i);
            Ok(())
        })?;
        Ok(v)
    }

    /// Image `todo` (definition, container, what we had) and journal how each differs from what consumers last saw.
    fn reimage(&mut self, todo: Vec<(Table, u64, Option<Tracked>)>, gone: Vec<Tracked>, full: bool) -> Result<()> {
        let first = self.st.journal_end == 0;
        let mut new = vec![];
        for (mut t, container, old) in todo {
            t.id = match &old {
                Some(o) if o.table.same_shape(&t) => o.table.id,
                _ => {
                    self.st.next_table += 1;
                    self.st.next_table
                }
            };
            new.push((Tracked { table: t, container, heap: self.heap_id(), gate: 0 }, old));
        }
        let mut targets: Vec<_> = new.iter().map(|(t, _)| (t.container, t.heap)).collect();
        let mut fresh_cats = vec![];
        if full {
            // Image the catalogs together with the tables, so both describe the same instant.
            for c in self.cats.clone() {
                let h = self.heap_id();
                targets.push((c.container, h));
                fresh_cats.push(Tracked { heap: h, ..c });
            }
        }
        let img = if targets.is_empty() { None } else { Some(image::take(&self.db, &self.wal, &self.hub.store, &targets)?) };
        let end = img.as_ref().map_or(self.st.pos, |i| i.end);
        new.iter_mut().for_each(|(t, _)| t.gate = end);
        if full {
            fresh_cats.iter_mut().for_each(|c| c.gate = end);
            let before = std::mem::replace(&mut self.cats, fresh_cats);
            self.hub.store.write(false, |w| before.iter().try_for_each(|c| w.drop_heap(c.heap)))?;
            let now = self.desired()?;
            if now.len() != new.len() || !now.iter().zip(&new).all(|((t, c), (n, _))| *c == n.container && t.same_shape(&n.table)) {
                self.hub.store.write(false, |w| new.iter().try_for_each(|n| w.drop_heap(n.0.heap)))?;
                bail!(Moved);
            }
        }
        let ts = now();
        let mut tables: Vec<Tracked> = self.tables.iter().filter(|t| !new.iter().any(|n| n.0.table.full() == t.table.full()) && !gone.iter().any(|g| g.heap == t.heap)).cloned().collect();
        let Engine { hub, jdir, jw, st, cats, .. } = self;
        let (mut rows, mut entries) = (0u64, 0u32);
        hub.store.write(true, |w| {
            let mut out = |mut e: Entry| {
                if let Entry::Row { lsn, ts: t, seq, .. } = &mut e {
                    rows += 1;
                    (*lsn, *t, *seq) = (end, ts, rows as u32);
                }
                entries += 1;
                jw.push(jdir, &e)
            };
            if !first {
                gone.iter().try_for_each(|g| out(Entry::Drop { table: g.table.id }))?;
            }
            for (t, old) in &new {
                w.set_meta(&format!("table:{}", t.table.id), &t.table)?;
                if !first {
                    diff(w, old.as_ref(), t, &mut out)?;
                }
                tables.push(t.clone());
            }
            for o in new.iter().filter_map(|n| n.1.as_ref()).chain(&gone) {
                w.drop_heap(o.heap)?;
            }
            if entries > 0 {
                jw.push(jdir, &Entry::Commit { lsn: end, xid: 0, ts, rows: rows as u32 })?;
            }
            jw.sync()?;
            tables.sort_by_key(|t| t.table.full());
            st.journal_end = jw.end;
            if let (true, Some(i)) = (full, &img) {
                (st.pos, st.last, st.restart) = (i.end, i.last, i.end);
            }
            // Transactions open at the image have operations on these tables that a restart must read again.
            let oldest = img.iter().flat_map(|i| i.open.values()).filter_map(|v| v.first()).map(|r| r.lsn).min();
            st.restart = st.restart.min(oldest.unwrap_or(u64::MAX));
            w.set_meta("tables", &tables)?;
            w.set_meta("catalogs", cats)?;
            w.set_meta("state", st)
        })?;
        hub.journal.publish(jw);
        if !first {
            for t in new.iter().filter(|n| n.1.is_some() && !full) {
                crate::log(&format!("{} was rewritten or redefined; {rows} row differences emitted", t.0.table.full()));
            }
            let mut s = hub.status.lock().unwrap();
            s.reimages += 1;
            s.rows += rows;
        }
        self.tables = tables;
        // Operations of still-open transactions on containers we were not following when we read past them.
        if let (false, Some(i)) = (full, img) {
            let known: HashSet<u64> = new.iter().map(|n| n.0.container).collect();
            for (xid, ops) in i.open {
                let v = self.open.entry(xid).or_default();
                for o in ops.into_iter().filter(|o| o.lsn < self.st.pos && known.contains(&o.container)) {
                    if let Err(k) = v.binary_search_by_key(&o.lsn, |x| x.lsn) {
                        self.open_bytes += o.data.len();
                        v.insert(k, o);
                    }
                }
                if v.is_empty() {
                    self.open.remove(&xid);
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Moved;
impl std::fmt::Display for Moved {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("table definitions changed while imaging")
    }
}
impl std::error::Error for Moved {}

fn text(d: Option<&[u8]>) -> String {
    match (crate::types::Ty::Varchar { length: 0 }).decode(d) {
        Ok(crate::types::Val::Str(s)) => s,
        _ => String::new(),
    }
}

/// Complete a stored row with the row id column, if its table has one.
fn with_id(mut i: Option<Img>, t: &Tracked, at: Rid) -> Option<Img> {
    if let (true, Some(i)) = (t.table.row_id, &mut i) {
        row_id(i, t.container, at.page, at.rec);
    }
    i
}

/// Emit the changes that turn `old` into `new`, matching rows by key.
fn diff(w: &W, old: Option<&Tracked>, new: &Tracked, out: &mut impl FnMut(Entry) -> Result<()>) -> Result<()> {
    let row = |t: &Table, op, before, after| Entry::Row { op, table: t.id, lsn: 0, xid: 0, ts: 0, seq: 0, before, after };
    if old.is_some_and(|o| !new.table.same_key(&o.table)) {
        // Consumers know these rows by a key that no longer exists: remove them under it, then load afresh.
        let o = old.unwrap();
        w.scan(o.heap, o.table.stored(), |rid, i| out(row(&o.table, Op::Delete, with_id(Some(i), o, rid), None)))?;
    }
    if old.is_none_or(|o| o.table.id != new.table.id) {
        out(Entry::Schema { table: new.table.id })?;
    }
    let Some(old) = old.filter(|o| new.table.same_key(&o.table)) else {
        let op = if old.is_some() { Op::Create } else { Op::Read };
        return w.scan(new.heap, new.table.stored(), |rid, i| out(row(&new.table, op, None, with_id(Some(i), new, rid))));
    };
    let get = |t: &Tracked, at: Rid| -> Result<Option<Img>> { let at = Rid { heap: t.heap, ..at }; Ok(with_id(w.row(at, t.table.stored())?, t, at)) };
    let same = |o: &[u8], n: &[u8]| key_of(&old.table, o) == key_of(&new.table, n);
    // The old row as a consumer holds it after applying the schema change.
    let map = (old.table.columns != new.table.columns).then(|| new.table.mapping(&old.table));
    let held = |i: Img| match &map {
        Some(m) => {
            let c: Vec<_> = cols(&i).collect();
            let mut o = vec![];
            m.iter().for_each(|k| push_col(&mut o, k.and_then(|k| c[k])));
            o
        }
        None => i,
    };
    let change = |b: Img, a: Img| (b != a).then(|| row(&new.table, Op::Update, Some(b), Some(a)));
    // Most rows are still where they were; only the others are matched through a map.
    let mut moved = vec![];
    w.scan(new.heap, new.table.stored(), |rid, i| {
        let i = with_id(Some(i), new, rid).unwrap();
        let there = Rid { heap: old.heap, ..rid };
        let was = if w.head(there)? == Some(there) { get(old, rid)? } else { None };
        match was {
            Some(o) if same(&o, &i) => change(held(o), i).map_or(Ok(()), &mut *out),
            _ => {
                moved.push(rid);
                Ok(())
            }
        }
    })?;
    let mut had: HashMap<Vec<u8>, Rid> = HashMap::new();
    w.scan(old.heap, old.table.stored(), |rid, i| {
        let i = with_id(Some(i), old, rid).unwrap();
        let there = Rid { heap: new.heap, ..rid };
        let now = if w.head(there)? == Some(there) { get(new, rid)? } else { None };
        if !now.is_some_and(|n| same(&i, &n)) {
            had.insert(key_of(&old.table, &i), rid);
        }
        Ok(())
    })?;
    for rid in moved {
        let i = get(new, rid)?.ok_or_else(|| anyhow!("row {rid:?} vanished"))?;
        match had.remove(&key_of(&new.table, &i)) {
            None => out(row(&new.table, Op::Create, None, Some(i)))?,
            Some(o) => change(held(get(old, o)?.unwrap()), i).map_or(Ok(()), &mut *out)?,
        }
    }
    had.into_values().try_for_each(|rid| out(row(&new.table, Op::Delete, get(old, rid)?.map(held), None)))
}

/// One source transaction being applied.
struct Commit<'a, 't> {
    w: &'a mut W<'t>,
    /// The store before this transaction, when the transaction is too large to hold images of.
    old: Option<&'a Before>,
    log: &'a mut Tail,
    jw: &'a mut Writer,
    jdir: &'a Path,
    st: &'a mut State,
    tables: &'a mut Vec<Tracked>,
    cats: &'a Vec<Tracked>,
    filter: &'a Filter,
    ts: u64,
}
/// A logical row the transaction changed, with its images from before and after unless they are to be read when needed.
struct Row {
    at: Rid,
    held: Option<(Option<Img>, Option<Img>)>,
}

impl Commit<'_, '_> {
    fn before<'r>(&self, r: &'r Row, t: &Tracked) -> Result<Option<Cow<'r, Img>>> {
        match (&r.held, self.old) {
            (Some(h), _) => Ok(h.0.as_ref().map(Cow::Borrowed)),
            (None, Some(o)) if o.head(r.at)? == Some(r.at) => Ok(with_id(o.row(r.at, t.table.stored())?, t, r.at).map(Cow::Owned)),
            _ => Ok(None),
        }
    }
    fn after<'r>(&self, r: &'r Row, t: &Tracked) -> Result<Option<Cow<'r, Img>>> {
        match &r.held {
            Some(h) => Ok(h.1.as_ref().map(Cow::Borrowed)),
            None if self.w.head(r.at)? == Some(r.at) => Ok(with_id(self.w.row(r.at, t.table.stored())?, t, r.at).map(Cow::Owned)),
            None => Ok(None),
        }
    }
    /// Apply the operations on tables `which`; returns the rows they changed, in order of first touch.
    fn net(&mut self, lsn: Lsn, ops: &[Rec], which: &[Tracked]) -> Result<Vec<Row>> {
        let by: HashMap<u64, &Tracked> = which.iter().filter(|t| lsn >= t.gate).map(|t| (t.container, t)).collect();
        let by_heap: HashMap<u32, &Tracked> = by.values().map(|t| (t.heap, *t)).collect();
        let ops: Vec<(&Rec, u32)> = ops.iter().filter_map(|o| by.get(&o.container).map(|t| (o, t.heap))).collect();
        if ops.is_empty() {
            return Ok(vec![]);
        }
        let hold = self.old.is_none();
        let mut seen: HashSet<Rid> = HashSet::with_capacity(ops.len());
        let mut net: Vec<Row> = Vec::with_capacity(ops.len());
        let mut touched = vec![];
        for (o, heap) in &ops {
            for t in W::targets(*heap, o).into_iter().filter(|t| !t.is_control()) {
                touched.push(t);
                if let Some(h) = self.w.head(t)? {
                    if seen.insert(h) {
                        let t = by_heap[heap];
                        let held = if hold { Some((with_id(self.w.row(h, t.table.stored())?, t, h), None)) } else { None };
                        net.push(Row { at: h, held });
                    }
                }
            }
        }
        for (o, heap) in &ops {
            let r = o.load(self.log)?;
            self.w.apply(*heap, &r).with_context(|| format!("{:?} at {}", o.kind, show(o.lsn)))?;
        }
        // Pieces that were not part of any row before may be now.
        for t in touched {
            if let Some(h) = self.w.head(t)? {
                if seen.insert(h) {
                    net.push(Row { at: h, held: hold.then_some((None, None)) });
                }
            }
        }
        let mut out = Vec::with_capacity(net.len());
        for mut r in net {
            let t = by_heap[&r.at.heap];
            if let Some(h) = &mut r.held {
                if self.w.head(r.at)? == Some(r.at) {
                    h.1 = with_id(self.w.row(r.at, t.table.stored())?, t, r.at);
                }
            }
            if self.before(&r, t)? != self.after(&r, t)? {
                out.push(r);
            }
        }
        Ok(out)
    }

    fn run(&mut self, t: &Txn) -> Result<(u32, bool)> {
        let (mut resync, mut changed) = (false, false);
        let cats: Vec<Tracked> = self.cats.iter().zip(CATALOG_COLS).map(|(c, n)| Tracked { table: Table { columns: vec![Column { name: String::new(), ty: crate::types::Ty::Integer, nullable: true }; n], ..c.table.clone() }, ..c.clone() }).collect();
        if t.ops.iter().any(|o| cats.iter().any(|c| c.container == o.container)) && !self.net(t.lsn, &t.ops, &cats)?.is_empty() {
            // Column changes that keep the heap in place take effect before this transaction's row changes.
            let mut cat = vec![];
            for (c, n) in cats.iter().zip(CATALOG_COLS) {
                let mut v = vec![];
                self.w.scan(c.heap, n, |_, i| {
                    v.push(i);
                    Ok(())
                })?;
                cat.push(v);
            }
            let (want, _) = user_tables(&cat)?;
            for (mut def, container) in want.into_iter().filter(|x| self.filter.matches(&x.0.full())) {
                match self.tables.iter_mut().find(|x| x.table.full() == def.full()) {
                    Some(x) if x.container == container && x.table.same_shape(&def) => {}
                    Some(x) if x.container == container && def.same_key(&x.table) => {
                        self.st.next_table += 1;
                        def.id = self.st.next_table;
                        self.w.set_meta(&format!("table:{}", def.id), &def)?;
                        crate::log(&format!("{} was altered: now {} columns", def.full(), def.columns.len()));
                        self.jw.push(self.jdir, &Entry::Schema { table: def.id })?;
                        (x.table, changed) = (def, true);
                    }
                    _ => {}
                }
            }
            if changed {
                self.w.set_meta("tables", self.tables)?;
            }
            resync = true;
        }
        let tables = std::mem::take(self.tables);
        let net = self.net(t.lsn, &t.ops, &tables);
        let r = net.and_then(|n| self.emit(t, n, &tables, changed));
        *self.tables = tables;
        Ok((r?, resync))
    }

    /// Deletes first, so key moves and swaps are safe to replay in order; a delete and insert of one key become an update.
    fn emit(&mut self, t: &Txn, net: Vec<Row>, tables: &[Tracked], altered: bool) -> Result<u32> {
        if net.is_empty() && !altered {
            return Ok(0);
        }
        let by: HashMap<u32, &Tracked> = tables.iter().map(|t| (t.heap, t)).collect();
        // Rows whose old image is deleted, by key, and rows to write with the row that holds their old image.
        let (mut dels, mut rest): (Vec<(&Row, Vec<u8>)>, Vec<(&Row, Option<&Row>, Vec<u8>)>) = (vec![], vec![]);
        for r in &net {
            let t = by[&r.at.heap];
            let key = |i: Option<Cow<Img>>| i.map(|i| key_of(&t.table, &i));
            match (key(self.before(r, t)?), key(self.after(r, t)?)) {
                (Some(b), Some(a)) if a == b => rest.push((r, Some(r), vec![])),
                (b, a) => {
                    dels.extend(b.map(|b| (r, b)));
                    rest.extend(a.map(|a| (r, None, a)));
                }
            }
        }
        if !dels.is_empty() && rest.iter().any(|r| r.1.is_none()) {
            let mut gone: HashMap<(u32, Vec<u8>), &Row> = dels.drain(..).map(|(r, k)| ((r.at.heap, k), r)).collect();
            for r in rest.iter_mut().filter(|r| r.1.is_none()) {
                r.1 = gone.remove(&(r.0.at.heap, std::mem::take(&mut r.2)));
            }
            dels = gone.into_iter().map(|((_, k), r)| (r, k)).collect();
        }
        let mut seq = 0;
        let (lsn, xid, ts) = (t.lsn, t.xid, self.ts);
        let mut push = |jw: &mut Writer, op, t: &Tracked, before: Option<Cow<Img>>, after: Option<Cow<Img>>| -> Result<()> {
            let e = Entry::Row { op, table: t.table.id, lsn, xid, ts, seq, before: before.map(Cow::into_owned), after: after.map(Cow::into_owned) };
            seq += 1;
            jw.push(self.jdir, &e)
        };
        for (r, _) in dels {
            let t = by[&r.at.heap];
            let b = self.before(r, t)?;
            push(self.jw, Op::Delete, t, b, None)?;
        }
        for (r, old, _) in rest {
            let t = by[&r.at.heap];
            let a = self.after(r, t)?;
            let b = old.map(|o| self.before(o, t)).transpose()?.flatten();
            if a != b {
                push(self.jw, if b.is_some() { Op::Update } else { Op::Create }, t, b, a)?; // equal: moved, not changed
            }
        }
        if seq > 0 || altered {
            self.jw.push(self.jdir, &Entry::Commit { lsn, xid, ts, rows: seq })?;
        }
        Ok(seq)
    }
}

/// Read-only look at a database for `derbycdc check`: definitions, row counts and sizes.
pub fn inspect(db: &Db, wal: &WalDir, state: &Path) -> Result<(Vec<(Table, u64, u64)>, Vec<(String, String)>)> {
    let cfg = DerbyConfig { path: db.path.clone(), state_dir: state.to_owned(), tables: vec!["*".into()], exclude: vec![], cache_mb: 64, max_journal_mb: 1, max_transaction_memory_mb: 64, prune_archived_logs: false, min_free_mb: 0 };
    let (mut e, hub) = Engine::open(cfg)?;
    e.wal = wal.clone();
    e.full()?;
    let r = hub.store.read()?;
    let mut v = vec![];
    for t in &e.tables {
        let mut n = 0;
        r.scan(t.heap, t.table.stored(), |_, i| {
            // Decode every value, so an unreadable column shows up here and not in production.
            for (c, d) in t.table.columns.iter().zip(cols(&i)) {
                c.ty.decode(d).with_context(|| format!("{}.{}", t.table.full(), c.name))?;
            }
            n += 1;
            Ok(())
        })?;
        v.push((t.table.clone(), n, std::fs::metadata(db.container(t.container))?.len()));
    }
    let bad = hub.status.lock().unwrap().skipped.clone();
    Ok((v, bad))
}
