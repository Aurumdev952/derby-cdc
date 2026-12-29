//! Consistent image of live heap files, taken without Derby's help: read the files while they change,
//! then run Derby's own recovery logic (redo by page version, undo of open transactions) on our copy.
use crate::cursor::In;
use crate::record::Record;
use crate::schema::Db;
use crate::store::{Rid, Store, W};
use crate::wal::*;
use anyhow::{anyhow, bail, Context, Result};
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::time::Duration;

pub struct Image {
    /// The image reflects exactly the transactions that committed before this LSN.
    pub end: Lsn,
    pub last: (Lsn, u32),
    /// Operations of transactions still open at `end`; they are not in the image.
    pub open: HashMap<u64, Vec<Rec>>,
}
#[derive(Debug)]
pub struct ContainerGone(pub u64);
impl std::fmt::Display for ContainerGone {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "container {:x} no longer exists", self.0)
    }
}
impl std::error::Error for ContainerGone {}

/// Waiting does not help against missing permissions.
fn denied(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied))
}

/// Image `targets` (container, shadow heap id) into the store.
pub fn take(db: &Db, wal: &WalDir, store: &Store, targets: &[(u64, u32)]) -> Result<Image> {
    let mut attempt = 0;
    loop {
        match once(db, wal, store, targets) {
            Ok(i) => return Ok(i),
            Err(e) if attempt < 8 && e.downcast_ref::<ContainerGone>().is_none() && !denied(&e) => {
                // A checkpoint or an in-place compress can move files under us; start over from the new checkpoint.
                attempt += 1;
                crate::log(&format!("image attempt {attempt} did not complete ({e:#}); retrying"));
                store.write(false, |w| targets.iter().try_for_each(|(_, h)| w.drop_heap(*h)))?;
                std::thread::sleep(Duration::from_millis(50 << attempt));
            }
            Err(e) => return Err(e),
        }
    }
}

fn once(db: &Db, wal: &WalDir, store: &Store, targets: &[(u64, u32)]) -> Result<Image> {
    let (redo, undo) = checkpoint(wal)?;
    let start = redo.min(undo);
    let mut tail = Tail::open(wal.clone(), start)?; // holds the first file open before any page is read
    wal.retain(start >> 32);
    let mut versions: HashMap<u64, (u32, Vec<Option<u64>>)> = HashMap::new();
    for (c, h) in targets {
        versions.insert(*c, (*h, load(db, store, *c, *h)?));
    }
    let mut open: HashMap<u64, Vec<Rec>> = HashMap::new();
    // Every change in the pages we read is already in the log (write-ahead rule), so reading to the current end covers them.
    let (mut done, mut held) = (false, 0);
    while !done {
        done = store.write(false, |w| {
            for _ in 0..200_000 {
                let Some(r) = tail.next()? else { return Ok(true) };
                held += r.data.len();
                step(w, wal, &mut versions, &mut open, r)?;
                if held > wal.spill && wal.keep.is_some() {
                    spill(&mut open);
                    held = 0;
                }
            }
            Ok(false)
        })?;
    }
    let mut log = Tail::open(wal.clone(), start)?;
    store.write(false, |w| {
        for ops in open.values() {
            for r in ops.iter().rev() {
                w.invert(versions[&r.container].0, &*r.load(&mut log)?)?;
            }
        }
        Ok(())
    })?;
    Ok(Image { end: tail.lsn(), last: tail.last, open })
}

fn step(w: &mut W, wal: &WalDir, versions: &mut HashMap<u64, (u32, Vec<Option<u64>>)>, open: &mut HashMap<u64, Vec<Rec>>, r: Rec) -> Result<()> {
    if let Kind::End { .. } = r.kind {
        open.remove(&r.xid);
        return Ok(());
    }
    // The operation being compensated, if this is a rollback step.
    let undone = match r.kind {
        Kind::Undo(at) => {
            let mut found = None;
            if let Some(v) = open.get_mut(&r.xid) {
                if let Ok(i) = v.binary_search_by_key(&at, |o| o.lsn) {
                    found = Some(v.remove(i));
                }
            }
            Some((at, found))
        }
        _ => None,
    };
    let Some((heap, vers)) = versions.get_mut(&r.container) else { return Ok(()) };
    let p = r.page as usize;
    if vers.len() <= p {
        vers.resize(p + 1, None);
    }
    let init = matches!(r.kind, Kind::InitPage { .. });
    let redo = match vers[p] {
        None => init,
        Some(v) if v == r.page_version => true,
        Some(v) if v > r.page_version => false,
        Some(_) if init => true,
        Some(v) => bail!("page {p} of container {:x} is at version {v} but the log is at {}", r.container, r.page_version),
    };
    if redo {
        vers[p] = Some(r.page_version + 1);
        match undone {
            Some((at, op)) => {
                let op = match op {
                    Some(o) if !o.spilled => o,
                    _ => wal.read_at(at)?,
                };
                w.invert(*heap, &op)?;
            }
            None => w.apply(*heap, &r)?,
        }
    }
    if !matches!(r.kind, Kind::Undo(_) | Kind::PageNoop | Kind::Other | Kind::Checkpoint { .. } | Kind::Checksum { .. }) {
        open.entry(r.xid).or_default().push(r);
    }
    Ok(())
}

pub fn page_size(f: &File) -> Result<usize> {
    let mut h = [0u8; 128];
    for _ in 0..50 {
        f.read_exact_at(&mut h, 0).context("container header")?;
        let ps = u32::from_be_bytes(h[117..121].try_into()?) as usize;
        if h[..2] == [0, 118] && ps.is_power_of_two() && (1024..=65536).contains(&ps) {
            return Ok(ps);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    bail!("not a Derby container file")
}

fn load(db: &Db, store: &Store, container: u64, heap: u32) -> Result<Vec<Option<u64>>> {
    let path = db.container(container);
    let f = File::open(&path).map_err(|e| if e.kind() == std::io::ErrorKind::NotFound { ContainerGone(container).into() } else { anyhow!(e).context(format!("{}", path.display())) })?;
    let ps = page_size(&f)?;
    let slot = if ps < 65536 { 2 } else { 4 };
    let chunk = ((4 << 20) / ps).max(1);
    let mut buf = vec![0u8; chunk * ps];
    let mut vers = vec![None];
    let mut page = 1u64;
    let mut eof = false;
    while !eof {
        // Bounded transactions keep memory flat for tables of any size.
        store.write(false, |w| {
            for _ in 0..16 {
                let mut got = 0;
                while got < buf.len() {
                    match f.read_at(&mut buf[got..], page * ps as u64 + got as u64)? {
                        0 => break,
                        n => got += n,
                    }
                }
                for b in buf[..got].chunks_mut(ps) {
                    if b.len() < ps {
                        break; // file is being extended
                    }
                    vers.push(load_page(w, &f, b, heap, page, slot).with_context(|| format!("{} page {page}", path.display()))?);
                    page += 1;
                }
                if got < buf.len() {
                    eof = true;
                    break;
                }
            }
            Ok(())
        })?;
    }
    Ok(vers)
}

/// Load one page; returns its version, or `None` if it was never written.
fn load_page(w: &mut W, f: &File, b: &mut [u8], heap: u32, page: u64, slot: usize) -> Result<Option<u64>> {
    let ps = b.len();
    let mut tries = 0;
    loop {
        if b[..64].iter().all(|x| *x == 0) {
            return Ok(None);
        }
        if u64::from_be_bytes(b[ps - 8..].try_into()?) == crc32fast::hash(&b[..ps - 8]) as u64 {
            break;
        }
        tries += 1;
        if tries > 100 {
            bail!("checksum mismatch: the page is corrupt");
        }
        std::thread::sleep(Duration::from_millis(3)); // torn read: Derby is writing this page
        f.read_exact_at(b, page * ps as u64)?;
    }
    match u16::from_be_bytes([b[0], b[1]]) {
        117 => {}
        118 => return Ok(None), // allocation map
        t => bail!("unknown page format {t}"),
    }
    let i = &mut In::at(b, 4);
    let (overflow, status, version, slots) = (i.bool()?, i.u8()?, i.u64()?, i.u16()? as usize);
    if status == 1 {
        w.mark_page(heap, page, overflow)?;
        for s in 0..slots {
            let i = &mut In::at(b, ps.checked_sub(8 + 3 * slot * (s + 1)).ok_or_else(|| anyhow!("slot table overruns the page"))?);
            let at = if slot == 2 { i.u16()? as usize } else { i.u32()? as usize };
            let r = Record::read(&mut In::at(b, at))?;
            let rid = Rid { heap, page, rec: r.id };
            if !rid.is_control() {
                w.put(rid, &r)?;
            }
        }
    }
    Ok(Some(version))
}
