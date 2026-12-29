//! Append-only local change log that every consumer reads from, so Derby's own log can be released immediately.
//! A position is a byte offset that starts at a time-derived base, so positions never repeat if the state is rebuilt.
use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

const SEGMENT: u64 = 64 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Read,
    Create,
    Update,
    Delete,
}
impl Op {
    pub fn code(self) -> &'static str {
        ["r", "c", "u", "d"][self as usize]
    }
}
#[derive(Debug, Clone)]
pub enum Entry {
    Row { op: Op, table: u32, lsn: u64, xid: u64, ts: u64, seq: u32, before: Option<Vec<u8>>, after: Option<Vec<u8>> },
    /// This table version applies from here on: the table is new, or its definition changed.
    Schema { table: u32 },
    /// The table was dropped or renamed away.
    Drop { table: u32 },
    /// End of a source transaction with `rows` entries.
    Commit { lsn: u64, xid: u64, ts: u64, rows: u32 },
}
impl Entry {
    pub fn encode(&self, o: &mut Vec<u8>) {
        let at = o.len();
        o.extend_from_slice(&[0; 8]);
        match self {
            Entry::Row { op, table, lsn, xid, ts, seq, before, after } => {
                o.push(*op as u8);
                o.extend_from_slice(&table.to_be_bytes());
                for v in [lsn, xid, ts] {
                    o.extend_from_slice(&v.to_be_bytes());
                }
                o.extend_from_slice(&seq.to_be_bytes());
                for i in [before, after] {
                    crate::schema::push_col(o, i.as_deref());
                }
            }
            Entry::Schema { table } | Entry::Drop { table } => {
                o.push(if matches!(self, Entry::Schema { .. }) { 10 } else { 11 });
                o.extend_from_slice(&table.to_be_bytes());
            }
            Entry::Commit { lsn, xid, ts, rows } => {
                o.push(9);
                for v in [lsn, xid, ts] {
                    o.extend_from_slice(&v.to_be_bytes());
                }
                o.extend_from_slice(&rows.to_be_bytes());
            }
        }
        let n = (o.len() - at - 8) as u32;
        let crc = crc32fast::hash(&o[at + 8..]);
        o[at..at + 4].copy_from_slice(&n.to_be_bytes());
        o[at + 4..at + 8].copy_from_slice(&crc.to_be_bytes());
    }
    fn decode(b: &[u8]) -> Result<Entry> {
        let i = &mut crate::cursor::In::new(b);
        let op = match i.u8()? {
            0 => Op::Read,
            1 => Op::Create,
            2 => Op::Update,
            3 => Op::Delete,
            9 => return Ok(Entry::Commit { lsn: i.u64()?, xid: i.u64()?, ts: i.u64()?, rows: i.u32()? }),
            10 => return Ok(Entry::Schema { table: i.u32()? }),
            11 => return Ok(Entry::Drop { table: i.u32()? }),
            k => bail!("unknown journal entry {k}"),
        };
        let (table, lsn, xid, ts, seq) = (i.u32()?, i.u64()?, i.u64()?, i.u64()?, i.u32()?);
        let mut img = || -> Result<Option<Vec<u8>>> {
            let n = i.u32()?;
            Ok(if n == crate::schema::NULL { None } else { Some(i.take(n as usize)?.to_vec()) })
        };
        Ok(Entry::Row { op, table, lsn, xid, ts, seq, before: img()?, after: img()? })
    }
}

struct Inner {
    /// start position -> path; the last one is being written
    segs: BTreeMap<u64, PathBuf>,
    end: u64,
}
pub struct Journal {
    dir: PathBuf,
    inner: Mutex<Inner>,
    grew: Condvar,
}
impl Journal {
    fn path(dir: &Path, at: u64) -> PathBuf {
        dir.join(format!("{at:020}.journal"))
    }
    /// `end` is the length committed by the state store; anything after it is from an interrupted batch and is cut off.
    pub fn open(dir: &Path, end: u64) -> Result<(Journal, Writer)> {
        fs::create_dir_all(dir)?;
        let mut segs = BTreeMap::new();
        for e in fs::read_dir(dir)? {
            let p = e?.path();
            if let Some(at) = p.file_name().and_then(|n| n.to_str()?.strip_suffix(".journal")?.parse::<u64>().ok()) {
                if at > end || (at == end && at != 0) {
                    fs::remove_file(&p)?;
                } else {
                    segs.insert(at, p);
                }
            }
        }
        let (at, path) = match segs.iter().next_back() {
            Some((a, p)) => (*a, p.clone()),
            None => (end, Self::path(dir, end)),
        };
        let file = OpenOptions::new().create(true).truncate(false).write(true).open(&path)?;
        let have = file.metadata()?.len();
        let (at, path, file) = if at + have < end {
            // The tail is gone; consumers below `end` will be told to re-snapshot.
            segs.clear();
            let p = Self::path(dir, end);
            (end, p.clone(), File::create(p)?)
        } else {
            file.set_len(end - at)?;
            (at, path, file)
        };
        segs.insert(at, path);
        Ok((Journal { dir: dir.to_owned(), inner: Mutex::new(Inner { segs, end }), grew: Condvar::new() }, Writer { file, at, end, buf: vec![], sealed: vec![] }))
    }
    pub fn start(&self) -> u64 {
        *self.inner.lock().unwrap().segs.keys().next().unwrap()
    }
    pub fn end(&self) -> u64 {
        self.inner.lock().unwrap().end
    }
    /// Make a committed batch visible to readers.
    pub fn publish(&self, w: &mut Writer) {
        let mut i = self.inner.lock().unwrap();
        for at in w.sealed.drain(..) {
            i.segs.insert(at, Self::path(&self.dir, at));
        }
        i.end = w.end;
        self.grew.notify_all();
    }
    /// Wait for data past `pos`; returns the current end.
    pub fn wait(&self, pos: u64, t: Duration) -> u64 {
        let g = self.inner.lock().unwrap();
        self.grew.wait_timeout_while(g, t, |i| i.end <= pos).unwrap().0.end
    }
    pub fn bytes(&self) -> u64 {
        let i = self.inner.lock().unwrap();
        i.end - *i.segs.keys().next().unwrap()
    }
    /// Delete whole segments that end at or before `pos`.
    pub fn release(&self, pos: u64) {
        let mut i = self.inner.lock().unwrap();
        while i.segs.len() > 1 && *i.segs.keys().nth(1).unwrap() <= pos {
            let (_, p) = i.segs.pop_first().unwrap();
            let _ = fs::remove_file(p);
        }
    }
    fn segment(&self, pos: u64) -> Result<(u64, File)> {
        let i = self.inner.lock().unwrap();
        let (at, p) = i.segs.range(..=pos).next_back().context("position is no longer in the journal")?;
        Ok((*at, File::open(p)?))
    }
}

pub struct Writer {
    file: File,
    at: u64,
    pub end: u64,
    buf: Vec<u8>,
    sealed: Vec<u64>,
}
impl Writer {
    pub fn push(&mut self, dir: &Path, e: &Entry) -> Result<()> {
        let n = self.buf.len();
        e.encode(&mut self.buf);
        self.end += (self.buf.len() - n) as u64;
        if self.buf.len() > 1 << 20 {
            self.flush()?;
            if self.end - self.at >= SEGMENT {
                self.file.sync_data()?;
                self.file = File::create(Journal::path(dir, self.end))?;
                File::open(dir)?.sync_all()?;
                self.at = self.end;
                self.sealed.push(self.end);
            }
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        let from = self.end - self.at - self.buf.len() as u64;
        self.file.write_all_at(&self.buf, from)?;
        self.buf.clear();
        Ok(())
    }
    pub fn sync(&mut self) -> Result<()> {
        self.flush()?;
        self.file.flush()?;
        self.file.sync_data()?;
        Ok(())
    }
}

pub struct Reader {
    pub pos: u64,
    at: u64,
    file: File,
    buf: Vec<u8>,
    buf_at: u64,
}
impl Reader {
    pub fn open(j: &Journal, pos: u64) -> Result<Option<Reader>> {
        if pos < j.start() || pos > j.end() {
            return Ok(None);
        }
        let (at, file) = j.segment(pos)?;
        Ok(Some(Reader { pos, at, file, buf: vec![], buf_at: pos }))
    }
    fn fill(&mut self, n: usize, end: u64) -> Result<bool> {
        let have = (self.buf_at + self.buf.len() as u64).saturating_sub(self.pos) as usize;
        if self.pos >= self.buf_at && have >= n {
            return Ok(true);
        }
        let want = (end - self.pos).min(n.max(1 << 18) as u64) as usize;
        self.buf.resize(want, 0);
        self.buf_at = self.pos;
        let mut got = 0;
        while got < want {
            match self.file.read_at(&mut self.buf[got..], self.pos - self.at + got as u64)? {
                0 => break,
                r => got += r,
            }
        }
        self.buf.truncate(got);
        Ok(got >= n)
    }
    /// Next entry before `end`, or `None` at the end.
    pub fn next(&mut self, j: &Journal, end: u64) -> Result<Option<Entry>> {
        if self.pos >= end {
            return Ok(None);
        }
        if !self.fill(8, end)? {
            let (at, f) = j.segment(self.pos)?;
            if at == self.at {
                bail!("journal is truncated at {}", self.pos);
            }
            (self.at, self.file) = (at, f);
            if !self.fill(8, end)? {
                bail!("journal is truncated at {}", self.pos);
            }
        }
        let o = (self.pos - self.buf_at) as usize;
        let n = u32::from_be_bytes(self.buf[o..o + 4].try_into()?) as usize;
        let crc = u32::from_be_bytes(self.buf[o + 4..o + 8].try_into()?);
        if !self.fill(n + 8, end)? {
            bail!("journal is truncated at {}", self.pos);
        }
        let o = (self.pos - self.buf_at) as usize;
        let b = &self.buf[o + 8..o + 8 + n];
        if crc32fast::hash(b) != crc {
            bail!("journal entry at {} failed its checksum", self.pos);
        }
        let e = Entry::decode(b)?;
        self.pos += n as u64 + 8;
        Ok(Some(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip_truncate_and_roll() {
        let d = std::env::temp_dir().join(format!("derbycdc-journal-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let base = 5_000_000_000;
        let (j, mut w) = Journal::open(&d, base).unwrap();
        let row = |i: u32| Entry::Row { op: Op::Update, table: 1, lsn: 2, xid: 3, ts: 4, seq: i, before: Some(vec![7; 1000]), after: None };
        for i in 0..200_000 {
            w.push(&d, &row(i)).unwrap();
        }
        w.sync().unwrap();
        assert_eq!(j.end(), base, "nothing is visible before publish");
        j.publish(&mut w);
        let committed = w.end;
        assert!(j.inner.lock().unwrap().segs.len() >= 3);
        let mut r = Reader::open(&j, base).unwrap().unwrap();
        for i in 0..200_000 {
            match r.next(&j, committed).unwrap().unwrap() {
                Entry::Row { seq, before, after, .. } => assert!(seq == i && before.unwrap().len() == 1000 && after.is_none()),
                _ => panic!(),
            }
        }
        assert!(r.next(&j, committed).unwrap().is_none());
        for i in 0..5000 {
            w.push(&d, &row(i)).unwrap(); // crash before commit
        }
        w.sync().unwrap();
        let (j, _) = Journal::open(&d, committed).unwrap();
        assert_eq!((j.start(), j.end()), (base, committed));
        j.release(committed);
        assert!(j.start() > base && Reader::open(&j, base).unwrap().is_none());
        fs::remove_dir_all(&d).unwrap();
    }
}
