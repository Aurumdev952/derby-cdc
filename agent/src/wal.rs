//! Derby's transaction log (`log/logN.dat`), read from outside the JVM that owns it.
//! Frame: `[u32 len][u64 lsn][len bytes][u32 len]`; an LSN is `file << 32 | offset`.
use crate::cursor::In;
use anyhow::{anyhow, bail, Context, Result};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub type Lsn = u64;
pub const FILE_HEADER: u64 = 24;
pub fn show(l: Lsn) -> String {
    format!("{}:{}", l >> 32, l & 0x7fff_ffff)
}

#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    Insert,
    /// The deleted flag being set (or, for an undelete, cleared).
    Delete(bool),
    Update,
    UpdateField(u32),
    Purge(Vec<u32>),
    CopyRows(Vec<u32>),
    InitPage { overflow: bool },
    InvalidatePage,
    /// Touches the page version only.
    PageNoop,
    /// Compensation record: undoes the operation at this LSN.
    Undo(Lsn),
    End { commit: bool },
    Checkpoint { redo: Lsn, undo: Lsn },
    /// Precedes each group of records Derby writes at once.
    Checksum { len: u32, crc: u64 },
    Other,
}

#[derive(Debug, Clone)]
pub struct Rec {
    pub lsn: Lsn,
    pub xid: u64,
    pub kind: Kind,
    pub container: u64,
    pub page: u64,
    /// Version of the page before this operation; drives idempotent redo.
    pub page_version: u64,
    pub rec: u32,
    pub data: Vec<u8>,
    /// Payload dropped to bound memory; re-read from the log when the transaction commits.
    pub spilled: bool,
}

impl Rec {
    /// This record with its payload, from the log if it was dropped.
    pub fn load(&self, log: &mut Tail) -> Result<Cow<'_, Rec>> {
        Ok(if self.spilled { Cow::Owned(log.read_at(self.lsn).context("re-reading a large transaction")?) } else { Cow::Borrowed(self) })
    }
}
/// Drop payloads that can be read again from the log.
pub fn spill(open: &mut HashMap<u64, Vec<Rec>>) {
    for o in open.values_mut().flatten().filter(|o| !o.data.is_empty()) {
        (o.data, o.spilled) = (vec![], true);
    }
}

const COMPENSATION: u32 = 4;
const COMMIT: u32 = 0x10;

pub fn parse(lsn: Lsn, b: &[u8]) -> Result<Rec> {
    parse_inner(lsn, b).with_context(|| format!("log record at {}", show(lsn)))
}
fn parse_inner(lsn: Lsn, b: &[u8]) -> Result<Rec> {
    let i = &mut In::new(b);
    let fmt = i.u16()?;
    if fmt != 129 {
        bail!("unexpected format id {fmt} (is the database encrypted?)");
    }
    let group = i.cint()?;
    let xid = match i.u16()? {
        0 => 0,
        147 => i.clong()?,
        f => bail!("unexpected transaction id format {f}"),
    };
    let op = i.u16()?;
    let mut r = Rec { lsn, xid, kind: Kind::Other, container: 0, page: 0, page_version: 0, rec: 0, data: vec![], spilled: false };
    let clr = group & COMPENSATION != 0;
    match op {
        102 => {
            r.kind = Kind::End { commit: group & COMMIT != 0 };
            return Ok(r);
        }
        263 => {
            r.kind = Kind::Checkpoint { redo: i.clong()?, undo: i.clong()? };
            return Ok(r);
        }
        453 => {
            i.u8()?;
            r.kind = Kind::Checksum { len: i.u32()?, crc: i.u64()? };
            return Ok(r);
        }
        101 | 103 | 104 | 105 | 106 | 108 | 109 | 113 | 210 | 241 | 287 => {}
        // Container-level compensation still ends in an undo LSN; keep it so the pending list stays right.
        _ => {
            if clr && b.len() >= 8 {
                r.kind = Kind::Undo(u64::from_be_bytes(b[b.len() - 8..].try_into()?));
            }
            return Ok(r);
        }
    }
    i.clong()?; // segment
    r.container = i.clong()?;
    r.page = i.clong()?;
    r.page_version = i.clong()?;
    if clr {
        r.kind = Kind::Undo(u64::from_be_bytes(b[b.len() - 8..].try_into()?));
        return Ok(r);
    }
    let ids = |i: &mut In, n: usize, pairs: bool| -> Result<Vec<u32>> {
        let mut v = Vec::with_capacity(n.min(4096));
        for _ in 0..n {
            v.push(i.cint()?);
            if pairs {
                i.cint()?;
            }
        }
        Ok(v)
    };
    r.kind = match op {
        101 | 103 | 109 => {
            r.rec = i.cint()?;
            if i.u16()? != 0 {
                return Ok(r); // logical undo present: a B-tree operation, not a heap row
            }
            i.cint()?;
            match op {
                101 => Kind::Delete(i.bool()?),
                103 => {
                    i.u8()?;
                    Kind::Insert
                }
                _ => Kind::UpdateField(i.cint()?),
            }
        }
        108 => {
            i.cint()?;
            r.rec = i.cint()?;
            Kind::Update
        }
        106 => {
            i.cint()?;
            let n = i.cint()? as usize;
            Kind::Purge(ids(i, n, false)?)
        }
        210 => {
            let n = i.cint()? as usize;
            i.cint()?;
            Kind::CopyRows(ids(i, n, true)?)
        }
        241 => {
            i.cint()?;
            r.kind = Kind::InitPage { overflow: i.cint()? & 2 != 0 };
            return Ok(r);
        }
        113 => Kind::InvalidatePage,
        _ => Kind::PageNoop,
    };
    if !matches!(r.kind, Kind::InvalidatePage | Kind::PageNoop) {
        let n = i.u32()? as usize;
        if n != i.left() {
            bail!("optional data length {n}, {} bytes remain", i.left());
        }
        r.data = i.rest().to_vec();
    }
    Ok(r)
}

/// Where log files live. Hard links in `keep` stop Derby's checkpoints from destroying files we still need.
#[derive(Clone)]
pub struct WalDir {
    pub live: PathBuf,
    pub keep: Option<PathBuf>,
    /// Payload bytes of open transactions to hold before dropping them.
    pub spill: usize,
}
impl WalDir {
    fn name(n: u64) -> String {
        format!("log{n}.dat")
    }
    pub fn open(&self, n: u64) -> Result<File> {
        if let Some(k) = &self.keep {
            if let Ok(f) = File::open(k.join(Self::name(n))) {
                return Ok(f);
            }
        }
        File::open(self.live.join(Self::name(n))).with_context(|| format!("log file {n} is missing"))
    }
    pub fn files(dir: &Path) -> Result<BTreeSet<u64>> {
        let mut s = BTreeSet::new();
        for e in fs::read_dir(dir).with_context(|| format!("cannot list {}", dir.display()))? {
            if let Some(n) = e?.file_name().to_str().and_then(|n| n.strip_prefix("log")?.strip_suffix(".dat")?.parse().ok()) {
                s.insert(n);
            }
        }
        Ok(s)
    }
    /// Link every live file numbered `from` or later. Returns false when the filesystem will not allow it.
    pub fn retain(&self, from: u64) -> bool {
        let Some(k) = &self.keep else { return false };
        let Ok(files) = Self::files(&self.live) else { return false };
        for n in files.range(from..) {
            let to = k.join(Self::name(*n));
            let live = self.live.join(Self::name(*n));
            // Derby deletes and recreates a file it had only just started when it crashed; do not keep holding the dead one.
            if let Ok(old) = File::open(&to) {
                if !Self::has_records(&old) && fs::metadata(&live).is_ok_and(|m| old.metadata().is_ok_and(|o| o.ino() != m.ino())) {
                    let _ = fs::remove_file(&to);
                }
            }
            match fs::hard_link(live, &to) {
                Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists && e.kind() != std::io::ErrorKind::NotFound => return false,
                _ => {}
            }
        }
        true
    }
    pub fn release(&self, below: u64) {
        if let Some(k) = &self.keep {
            for n in Self::files(k).unwrap_or_default().range(..below) {
                let _ = fs::remove_file(k.join(Self::name(*n)));
            }
        }
    }
    /// Forget the files held for a history that no longer applies, and hold what Derby has now.
    pub fn reset(&self) {
        self.release(u64::MAX);
        self.retain(0);
    }
    /// Check a log file's header; returns the position where the previous file ends.
    fn header(f: &File, n: u64) -> Option<Lsn> {
        let mut h = [0u8; FILE_HEADER as usize];
        let u = |h: &[u8], o: usize| u64::from_be_bytes(h[o..o + 8].try_into().unwrap());
        (f.read_exact_at(&mut h, 0).is_ok() && h[..4] == [0, 0, 0, 128] && u(&h, 8) == n).then(|| u(&h, 16))
    }
    fn has_records(f: &File) -> bool {
        let mut b = [0u8; 4];
        f.read_exact_at(&mut b, FILE_HEADER).is_ok() && b != [0; 4]
    }
    /// Read one record at a known position.
    pub fn read_at(&self, lsn: Lsn) -> Result<Rec> {
        Tail::open(self.clone(), lsn)?.next()?.ok_or_else(|| anyhow!("no log record at {}", show(lsn)))
    }
}

/// The log no longer continues from where we were; the caller must re-image the tables.
#[derive(Debug)]
pub struct HistoryLost(pub String);
impl std::fmt::Display for HistoryLost {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "log history lost: {}", self.0)
    }
}
impl std::error::Error for HistoryLost {}

pub struct Tail {
    dir: WalDir,
    file: File,
    pub num: u64,
    pub pos: u64,
    buf: Vec<u8>,
    buf_at: u64,
    len: usize,
    checked: Instant,
    /// LSN and checksum of the last record consumed, used to prove on restart that this is still the same history.
    pub last: (Lsn, u32),
}
impl Tail {
    pub fn open(dir: WalDir, lsn: Lsn) -> Result<Tail> {
        let num = lsn >> 32;
        let file = dir.open(num).map_err(|e| HistoryLost(format!("{e:#}")))?;
        if WalDir::header(&file, num).is_none() {
            bail!(HistoryLost(format!("log{num}.dat has an invalid header")));
        }
        Ok(Tail { dir, file, num, pos: lsn & 0x7fff_ffff, buf: vec![0; 1 << 16], buf_at: 0, len: 0, checked: Instant::now(), last: (0, 0) })
    }
    pub fn lsn(&self) -> Lsn {
        self.num << 32 | self.pos
    }
    /// Read the record at a known position. Cheap when positions are visited in order.
    pub fn read_at(&mut self, lsn: Lsn) -> Result<Rec> {
        if lsn >> 32 != self.num {
            *self = Tail::open(self.dir.clone(), lsn)?;
        }
        self.pos = lsn & 0x7fff_ffff;
        self.next()?.ok_or_else(|| anyhow!("no log record at {}", show(lsn)))
    }
    fn have(&mut self, n: usize) -> Result<bool> {
        if self.pos >= self.buf_at && self.pos + n as u64 <= self.buf_at + self.len as u64 {
            return Ok(true);
        }
        // Grow while reading a backlog, stay small when tailing.
        let want = n.max(if self.len == self.buf.len() { (self.buf.len() * 2).min(1 << 21) } else { 1 << 16 });
        if self.buf.len() < want {
            self.buf.resize(want, 0);
        }
        self.buf_at = self.pos;
        self.len = 0;
        while self.len < self.buf.len() {
            match self.file.read_at(&mut self.buf[self.len..], self.buf_at + self.len as u64)? {
                0 => break,
                r => self.len += r,
            }
        }
        Ok(self.len >= n)
    }
    fn try_read(&mut self) -> Result<Option<Rec>> {
        let u32at = |b: &[u8], o: usize| u32::from_be_bytes(b[o..o + 4].try_into().unwrap());
        if !self.have(16)? {
            return Ok(None);
        }
        let o = (self.pos - self.buf_at) as usize;
        let n = u32at(&self.buf, o) as usize;
        if n == 0 || n > 0x0fff_ffff || u64::from_be_bytes(self.buf[o + 4..o + 12].try_into()?) != self.lsn() || !self.have(n + 16)? {
            return Ok(None);
        }
        let o = (self.pos - self.buf_at) as usize;
        if u32at(&self.buf, o + 12 + n) as usize != n {
            return Ok(None); // the writer is mid-append
        }
        let body = &self.buf[o + 12..o + 12 + n];
        let r = parse(self.lsn(), body)?;
        if let Kind::Checksum { len, crc } = r.kind {
            // After a crash Derby discards a half-written group as a whole and reuses its space, so wait until all of it is there.
            let (head, len) = (n + 16, len as usize);
            if !self.have(head + len)? {
                return Ok(None);
            }
            let o = (self.pos - self.buf_at) as usize;
            if crc32fast::hash(&self.buf[o + head..o + head + len]) as u64 != crc {
                return Ok(None);
            }
        }
        let o = (self.pos - self.buf_at) as usize;
        let body = &self.buf[o + 12..o + 12 + n];
        self.last = (self.lsn(), crc32fast::hash(body));
        self.pos += n as u64 + 16;
        Ok(Some(r))
    }
    /// Next complete record, or `None` when caught up with Derby.
    pub fn next(&mut self) -> Result<Option<Rec>> {
        loop {
            if let Some(r) = self.try_read()? {
                return Ok(Some(r));
            }
            // Derby creates the next file before it has flushed the end of this one. The new header says where this file
            // ends, and records in the new file prove that everything before them has been written.
            let next = self.dir.open(self.num + 1).ok().and_then(|f| Some((WalDir::header(&f, self.num + 1)?, WalDir::has_records(&f), f)));
            self.len = 0;
            let mut peek = [0u8; 4];
            let fresh = self.file.read_at(&mut peek, self.pos)? == 4 && peek != [0; 4];
            if fresh {
                if let Some(r) = self.try_read()? {
                    return Ok(Some(r));
                }
            }
            match next {
                Some((end, _, f)) if end == self.lsn() => {
                    self.file = f;
                    self.num += 1;
                    self.pos = FILE_HEADER;
                }
                Some((end, true, _)) => bail!(HistoryLost(format!("log{}.dat ends at {} but could only be read up to {}", self.num, show(end), show(self.lsn())))),
                _ => {
                    if self.checked.elapsed() > Duration::from_millis(500) {
                        self.checked = Instant::now();
                        self.verify()?;
                    }
                    return Ok(None);
                }
            }
        }
    }
    /// Detect a skipped file, or a database directory replaced underneath us.
    fn verify(&self) -> Result<()> {
        let live = WalDir::files(&self.dir.live)?;
        if live.range(self.num + 1..).next().is_some() && !live.contains(&(self.num + 1)) {
            bail!(HistoryLost(format!("log{}.dat was deleted before it was read", self.num + 1)));
        }
        // Files copied over the old ones keep their inode, so look at the content too.
        let (at, crc) = self.last;
        if at >> 32 == self.num {
            let (from, to) = (at & 0x7fff_ffff, if self.pos > FILE_HEADER { self.pos } else { 0 });
            let mut b = vec![0; to.saturating_sub(from + 16) as usize];
            if !b.is_empty() && (self.file.read_exact_at(&mut b, from + 12).is_err() || crc32fast::hash(&b) != crc) {
                bail!(HistoryLost(format!("log{}.dat was overwritten", self.num)));
            }
        }
        match fs::metadata(self.dir.live.join(WalDir::name(self.num))) {
            Ok(m) if m.ino() != self.file.metadata()?.ino() => bail!(HistoryLost(format!("log{}.dat was replaced", self.num))),
            Err(_) if live.iter().next_back().is_some_and(|l| *l < self.num) => bail!(HistoryLost("the log moved backwards".into())),
            _ => Ok(()),
        }
    }
    /// True if the record we last consumed is still there, unchanged, in the live directory.
    pub fn same_history(dir: &WalDir, last: (Lsn, u32)) -> bool {
        let n = last.0 >> 32;
        if let Some(k) = &dir.keep {
            if let (Ok(a), Ok(b)) = (fs::metadata(k.join(WalDir::name(n))), fs::metadata(dir.live.join(WalDir::name(n)))) {
                if a.ino() != b.ino() {
                    return false;
                }
            }
        }
        if !WalDir::files(&dir.live).is_ok_and(|f| f.iter().next_back().is_some_and(|m| *m >= n)) {
            return false;
        }
        let Ok(mut t) = Tail::open(dir.clone(), last.0) else { return false };
        matches!(t.next(), Ok(Some(_))) && t.last == last
    }
}

/// Redo and undo starting points of the latest checkpoint.
pub fn checkpoint(dir: &WalDir) -> Result<(Lsn, Lsn)> {
    let mut err = anyhow!("log.ctrl is missing");
    for name in ["log.ctrl", "logmirror.ctrl"] {
        match fs::read(dir.live.join(name)) {
            Ok(b) if b.len() >= 48 && u64::from_be_bytes(b[40..48].try_into()?) == crc32fast::hash(&b[..40]) as u64 => {
                let at = u64::from_be_bytes(b[8..16].try_into()?);
                if at == 0 {
                    // Never checkpointed: like Derby's own recovery, start from the beginning of the log.
                    let first = WalDir::files(&dir.live)?.pop_first().ok_or_else(|| anyhow!("no log files"))?;
                    return Ok((first << 32 | FILE_HEADER, first << 32 | FILE_HEADER));
                }
                return match dir.read_at(at)?.kind {
                    Kind::Checkpoint { redo, undo } => Ok((redo, undo)),
                    k => bail!("expected a checkpoint at {}, found {k:?}", show(at)),
                };
            }
            Ok(_) => err = anyhow!("{name} failed its checksum"),
            Err(e) => err = e.into(),
        }
    }
    Err(err)
}
