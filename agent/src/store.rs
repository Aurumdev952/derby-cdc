//! Durable shadow of the tracked heaps, keyed by physical record id. Supplies the keys and old values Derby does not log.
use crate::cursor::In;
use crate::record::*;
use crate::schema::{push_col, Img};
use crate::wal::{Kind, Rec};
use anyhow::{anyhow, bail, Result};
use redb::{Database, Durability, ReadOnlyTable, ReadTransaction, ReadableTable, Table, TableDefinition, TableError, TableHandle, WriteTransaction};
use serde::{de::DeserializeOwned, Serialize};
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::Path;
use std::rc::Rc;

type Def<'a> = TableDefinition<'a, &'static [u8], &'static [u8]>;
const META: Def = TableDefinition::new("meta");

/// A record in a shadow heap. Stored as page (8) | record (4), big-endian so the records of a page are contiguous.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct Rid {
    pub heap: u32,
    pub page: u64,
    pub rec: u32,
}
impl Rid {
    fn key(&self) -> [u8; 12] {
        let mut k = [0; 12];
        k[..8].copy_from_slice(&self.page.to_be_bytes());
        k[8..].copy_from_slice(&self.rec.to_be_bytes());
        k
    }
    fn from(heap: u32, k: &[u8]) -> Rid {
        Rid { heap, page: u64::from_be_bytes(k[..8].try_into().unwrap()), rec: u32::from_be_bytes(k[8..].try_into().unwrap()) }
    }
    fn at(&self, p: (u64, u32)) -> Rid {
        Rid { heap: self.heap, page: p.0, rec: p.1 }
    }
    /// Page 1, record 6 is Derby's description of the heap itself, not a row.
    pub fn is_control(&self) -> bool {
        self.page == 1 && self.rec == 6
    }
}

pub struct Store {
    db: Database,
}
impl Store {
    pub fn open(path: &Path, cache: usize) -> Result<Store> {
        let db = Database::builder().set_cache_size(cache).create(path)?;
        let t = db.begin_write()?;
        t.open_table(META)?;
        t.commit()?;
        Ok(Store { db })
    }
    pub fn write<T>(&self, durable: bool, f: impl FnOnce(&mut W) -> Result<T>) -> Result<T> {
        let mut t = self.db.begin_write()?;
        t.set_durability(if durable { Durability::Immediate } else { Durability::None });
        let r = {
            let mut w = W::open(&t)?;
            f(&mut w)?
        };
        t.commit()?;
        Ok(r)
    }
    pub fn read(&self) -> Result<R> {
        let t = self.db.begin_read()?;
        Ok(R { meta: t.open_table(META)?, t, heaps: Default::default() })
    }
}

fn parse(v: &[u8]) -> Result<Record> {
    Record::read(&mut In::new(v))
}

fn meta<T: DeserializeOwned>(t: &impl ReadableTable<&'static [u8], &'static [u8]>, k: &str) -> Result<Option<T>> {
    Ok(match t.get(k.as_bytes())? {
        Some(v) => Some(serde_json::from_slice(v.value())?),
        None => None,
    })
}

/// The shadow of one heap: three tables of its own, so that dropping it costs nothing per row.
struct Heap<T> {
    id: u32,
    rows: T,
    /// Overflow piece -> the piece that points to it.
    parent: T,
    /// Overflow pages.
    ovf: T,
}
fn names(heap: u32) -> [String; 3] {
    ["rows", "parent", "ovf"].map(|k| format!("{k}:{heap}"))
}
impl<T: ReadableTable<&'static [u8], &'static [u8]>> Heap<T> {
    fn is_ovf(&self, r: Rid) -> Result<bool> {
        Ok(self.ovf.get(&r.key()[..8])?.is_some())
    }
    fn head(&self, mut r: Rid) -> Result<Option<Rid>> {
        for _ in 0..1_000_000 {
            if !self.is_ovf(r)? {
                return Ok(Some(r));
            }
            let Some(p) = self.parent.get(&r.key()[..])? else { return Ok(None) };
            r = Rid::from(self.id, p.value());
        }
        bail!("overflow chain of {r:?} does not end")
    }
    fn row(&self, head: Rid, ncols: usize) -> Result<Option<Img>> {
        match self.rows.get(&head.key()[..])? {
            Some(v) => self.assemble(head, v.value(), ncols),
            None => Ok(None),
        }
    }
    fn assemble(&self, head: Rid, v: &[u8], ncols: usize) -> Result<Option<Img>> {
        if v[0] & DELETED != 0 {
            return Ok(None);
        }
        let mut r = parse(v)?;
        let mut img = Vec::with_capacity(v.len() + ncols * 4);
        let mut n = 0;
        loop {
            for f in &r.f {
                if n == ncols {
                    break;
                }
                match f.pointer()? {
                    Some(p) => push_col(&mut img, Some(&self.long(head.at(p))?)),
                    None if f.is_null() => push_col(&mut img, None),
                    None => push_col(&mut img, Some(&f.d)),
                }
                n += 1;
            }
            if r.st & OVERFLOW == 0 {
                break;
            }
            let at = head.at(r.next);
            r = parse(self.rows.get(&at.key()[..])?.ok_or_else(|| anyhow!("row {head:?} is missing its piece {at:?}"))?.value())?;
        }
        // Rows written before ALTER TABLE ADD COLUMN are physically shorter.
        (n..ncols).for_each(|_| push_col(&mut img, None));
        Ok(Some(img))
    }
    fn long(&self, mut at: Rid) -> Result<Vec<u8>> {
        let mut o = vec![];
        loop {
            let r = parse(self.rows.get(&at.key()[..])?.ok_or_else(|| anyhow!("long column is missing its piece {at:?}"))?.value())?;
            o.extend_from_slice(&r.f.first().ok_or_else(|| anyhow!("empty long column piece {at:?}"))?.d);
            match r.f.get(1).map(|f| f.pointer()).transpose()?.flatten() {
                Some(p) => at = at.at(p),
                None => return Ok(o),
            }
        }
    }
    fn scan(&self, ncols: usize, mut f: impl FnMut(Rid, Img) -> Result<()>) -> Result<()> {
        let (mut page, mut skip) = (u64::MAX, false);
        for e in self.rows.iter()? {
            let (k, v) = e?;
            let r = Rid::from(self.id, k.value());
            if r.page != page {
                (page, skip) = (r.page, self.is_ovf(r)?);
            }
            if !skip && !r.is_control() {
                if let Some(i) = self.assemble(r, v.value(), ncols)? {
                    f(r, i)?;
                }
            }
        }
        Ok(())
    }
}

type RoT = ReadOnlyTable<&'static [u8], &'static [u8]>;
/// The store at one instant. Later writes do not affect it.
pub struct R {
    t: ReadTransaction,
    meta: RoT,
    heaps: RefCell<HashMap<u32, Option<Rc<Heap<RoT>>>>>,
}
impl R {
    pub fn meta<T: DeserializeOwned>(&self, k: &str) -> Result<Option<T>> {
        meta(&self.meta, k)
    }
    /// `None` for a heap that never had a row.
    fn heap(&self, id: u32) -> Result<Option<Rc<Heap<RoT>>>> {
        if let Some(h) = self.heaps.borrow().get(&id) {
            return Ok(h.clone());
        }
        let [rows, parent, ovf] = names(id).map(|n| self.t.open_table(Def::new(&n)));
        let h = match rows {
            Err(TableError::TableDoesNotExist(_)) => None,
            rows => Some(Rc::new(Heap { id, rows: rows?, parent: parent?, ovf: ovf? })),
        };
        self.heaps.borrow_mut().insert(id, h.clone());
        Ok(h)
    }
    /// Head of the row this piece belongs to; `None` for an orphaned piece of an overflow chain.
    pub fn head(&self, r: Rid) -> Result<Option<Rid>> {
        self.heap(r.heap)?.map_or(Ok(None), |h| h.head(r))
    }
    /// Reassemble a logical row from its pieces. `None` when absent or deleted.
    pub fn row(&self, head: Rid, ncols: usize) -> Result<Option<Img>> {
        self.heap(head.heap)?.map_or(Ok(None), |h| h.row(head, ncols))
    }
    /// Visit every row of a heap in physical order.
    pub fn scan(&self, heap: u32, ncols: usize, f: impl FnMut(Rid, Img) -> Result<()>) -> Result<()> {
        self.heap(heap)?.map_or(Ok(()), |h| h.scan(ncols, f))
    }
}

type T<'t> = Table<'t, &'static [u8], &'static [u8]>;
type Shared<'t> = Rc<RefCell<Heap<T<'t>>>>;
pub struct W<'t> {
    t: &'t WriteTransaction,
    meta: T<'t>,
    heaps: RefCell<HashMap<u32, Shared<'t>>>,
}
impl<'t> W<'t> {
    fn open(t: &'t WriteTransaction) -> Result<W<'t>> {
        Ok(W { t, meta: t.open_table(META)?, heaps: Default::default() })
    }
    fn heap(&self, id: u32) -> Result<Shared<'t>> {
        if let Some(h) = self.heaps.borrow().get(&id) {
            return Ok(h.clone());
        }
        let [rows, parent, ovf] = names(id).map(|n| self.t.open_table(Def::new(&n)));
        let h = Rc::new(RefCell::new(Heap { id, rows: rows?, parent: parent?, ovf: ovf? }));
        self.heaps.borrow_mut().insert(id, h.clone());
        Ok(h)
    }
    pub fn head(&self, r: Rid) -> Result<Option<Rid>> {
        self.heap(r.heap)?.borrow().head(r)
    }
    pub fn row(&self, head: Rid, ncols: usize) -> Result<Option<Img>> {
        self.heap(head.heap)?.borrow().row(head, ncols)
    }
    pub fn scan(&self, heap: u32, ncols: usize, f: impl FnMut(Rid, Img) -> Result<()>) -> Result<()> {
        self.heap(heap)?.borrow().scan(ncols, f)
    }
    pub fn set_meta<V: Serialize>(&mut self, k: &str, v: &V) -> Result<()> {
        self.meta.insert(k.as_bytes(), &serde_json::to_vec(v)?[..])?;
        Ok(())
    }

    pub fn put(&mut self, at: Rid, r: &Record) -> Result<()> {
        self.heap(at.heap)?.borrow_mut().put(at, r)
    }
    pub fn remove(&mut self, at: Rid) -> Result<()> {
        self.heap(at.heap)?.borrow_mut().remove(at)
    }
    fn get(&self, at: Rid) -> Result<Record> {
        parse(self.heap(at.heap)?.borrow().rows.get(&at.key()[..])?.ok_or_else(|| anyhow!("the log changes record {at:?}, which is not in the shadow copy"))?.value())
    }
    pub fn mark_page(&mut self, heap: u32, page: u64, overflow: bool) -> Result<()> {
        let h = self.heap(heap)?;
        let o = &mut h.borrow_mut().ovf;
        if overflow {
            o.insert(&page.to_be_bytes()[..], &[][..])?;
        } else {
            o.remove(&page.to_be_bytes()[..])?;
        }
        Ok(())
    }
    fn clear_page(&mut self, heap: u32, page: u64) -> Result<()> {
        let (a, b) = (Rid { heap, page, rec: 0 }.key(), Rid { heap, page, rec: u32::MAX }.key());
        let ids: Vec<Rid> = self.heap(heap)?.borrow().rows.range::<&[u8]>(&a[..]..=&b[..])?.map(|e| Ok(Rid::from(heap, e?.0.value()))).collect::<Result<_>>()?;
        ids.into_iter().try_for_each(|r| self.remove(r))
    }
    pub fn drop_heap(&mut self, heap: u32) -> Result<()> {
        self.heaps.borrow_mut().remove(&heap);
        names(heap).iter().try_for_each(|n| Ok(self.t.delete_table(Def::new(n)).map(|_| ())?))
    }
    /// Shadow heaps that exist, used to clean up after an interrupted load.
    pub fn heaps(&self) -> Result<Vec<u32>> {
        Ok(self.t.list_tables()?.filter_map(|t| t.name().strip_prefix("rows:")?.parse().ok()).collect())
    }

    pub fn targets(heap: u32, r: &Rec) -> Vec<Rid> {
        let at = |rec| Rid { heap, page: r.page, rec };
        match &r.kind {
            Kind::Insert | Kind::Delete(_) | Kind::Update | Kind::UpdateField(_) => vec![at(r.rec)],
            Kind::Purge(ids) | Kind::CopyRows(ids) => ids.iter().map(|i| at(*i)).collect(),
            _ => vec![],
        }
    }
    /// Apply one logged operation to the shadow.
    pub fn apply(&mut self, heap: u32, r: &Rec) -> Result<()> {
        let at = Rid { heap, page: r.page, rec: r.rec };
        let i = &mut In::new(&r.data);
        match &r.kind {
            Kind::InitPage { overflow } => {
                self.clear_page(heap, r.page)?;
                return self.mark_page(heap, r.page, *overflow);
            }
            Kind::InvalidatePage => return self.clear_page(heap, r.page),
            Kind::Purge(ids) => return ids.iter().try_for_each(|n| self.remove(Rid { rec: *n, ..at })),
            Kind::CopyRows(ids) => return ids.iter().try_for_each(|n| self.put(Rid { rec: *n, ..at }, &Record::read(i)?)),
            Kind::PageNoop | Kind::Other | Kind::Undo(_) | Kind::End { .. } | Kind::Checkpoint { .. } | Kind::Checksum { .. } => return Ok(()),
            _ if at.is_control() => return Ok(()),
            Kind::Insert => return self.put(at, &Record::read(i)?),
            _ => {}
        }
        let old = self.get(at)?;
        let new = match &r.kind {
            Kind::Delete(set) => {
                let mut n = old;
                n.st = if *set { n.st | DELETED } else { n.st & !DELETED };
                n
            }
            Kind::UpdateField(c) => self.set_field(old, *c, Field::read(i)?)?,
            _ => Record::read(i)?.merge(&old),
        };
        self.put(at, &new)
    }
    fn set_field(&self, mut r: Record, c: u32, f: Field) -> Result<Record> {
        let k = c.wrapping_sub(r.first) as usize;
        *r.f.get_mut(k).ok_or_else(|| anyhow!("field {c} is out of range"))? = f;
        Ok(r)
    }
    /// Reverse one logged operation using the old image it carries.
    pub fn invert(&mut self, heap: u32, r: &Rec) -> Result<()> {
        let at = Rid { heap, page: r.page, rec: r.rec };
        let i = &mut In::new(&r.data);
        match &r.kind {
            _ if at.is_control() && !matches!(r.kind, Kind::Purge(_) | Kind::CopyRows(_)) => Ok(()),
            Kind::Insert => self.remove(at),
            Kind::CopyRows(ids) => ids.iter().try_for_each(|n| self.remove(Rid { rec: *n, ..at })),
            Kind::Purge(ids) => ids.iter().try_for_each(|n| self.put(Rid { rec: *n, ..at }, &Record::read(i)?)),
            Kind::Delete(set) => {
                let mut n = self.get(at)?;
                n.st = if *set { n.st & !DELETED } else { n.st | DELETED };
                self.put(at, &n)
            }
            Kind::Update => {
                Record::read(i)?;
                let n = Record::read(i)?.merge(&self.get(at)?);
                self.put(at, &n)
            }
            Kind::UpdateField(c) => {
                Field::read(i)?;
                let n = self.set_field(self.get(at)?, *c, Field::read(i)?)?;
                self.put(at, &n)
            }
            _ => Ok(()),
        }
    }
}
impl Heap<T<'_>> {
    fn unlink(&mut self, at: Rid, old: &[u8]) -> Result<()> {
        for c in parse(old)?.children()? {
            let k = at.at(c).key();
            let mine = self.parent.get(&k[..])?.is_some_and(|p| p.value() == at.key());
            if mine {
                self.parent.remove(&k[..])?;
            }
        }
        Ok(())
    }
    fn put(&mut self, at: Rid, r: &Record) -> Result<()> {
        let mut b = Vec::with_capacity(64);
        r.write(&mut b);
        let old = self.rows.insert(&at.key()[..], &b[..])?.map(|o| o.value().to_vec());
        if let Some(o) = old {
            self.unlink(at, &o)?;
        }
        for c in r.children()? {
            self.parent.insert(&at.at(c).key()[..], &at.key()[..])?;
        }
        Ok(())
    }
    fn remove(&mut self, at: Rid) -> Result<()> {
        let old = self.rows.remove(&at.key()[..])?.map(|o| o.value().to_vec());
        if let Some(o) = old {
            self.unlink(at, &o)?;
        }
        Ok(())
    }
}
