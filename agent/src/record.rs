//! Stored records: the same layout on pages and in the log.
use crate::cursor::{put_cint, put_clong, In};
use anyhow::Result;

pub const DELETED: u8 = 1;
pub const OVERFLOW: u8 = 2;
pub const HAS_FIRST: u8 = 4;
const F_NULL: u8 = 1;
const F_OVERFLOW: u8 = 2;
const F_NONEXISTENT: u8 = 5;
const F_FIXED: u8 = 0x20;

#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub st: u8,
    pub d: Vec<u8>,
}
impl Field {
    pub fn is_null(&self) -> bool {
        self.st & F_NULL != 0
    }
    /// Placeholder in an update image: column not touched.
    pub fn absent(&self) -> bool {
        self.st & F_NONEXISTENT == F_NONEXISTENT
    }
    /// Pointer to a long column stored on overflow pages.
    pub fn pointer(&self) -> Result<Option<(u64, u32)>> {
        if self.is_null() || self.st & F_OVERFLOW == 0 {
            return Ok(None);
        }
        let i = &mut In::new(&self.d);
        Ok(Some((i.clong()?, i.cint()?)))
    }
    pub fn read(i: &mut In) -> Result<Field> {
        let st = i.u8()?;
        if st & F_NULL != 0 {
            return Ok(Field { st, d: vec![] });
        }
        let n = if st & F_FIXED != 0 { i.u16()? as usize } else { i.cint()? as usize };
        Ok(Field { st: st & !F_FIXED, d: i.take(n)?.to_vec() })
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
    pub st: u8,
    pub id: u32,
    /// Where the rest of the row continues, when `OVERFLOW` is set.
    pub next: (u64, u32),
    /// Column number of `f[0]`, when this is a later piece of a long row.
    pub first: u32,
    pub f: Vec<Field>,
}
impl Record {
    pub fn read(i: &mut In) -> Result<Record> {
        let mut r = Record { st: i.u8()?, id: i.cint()?, ..Default::default() };
        if r.st & OVERFLOW != 0 {
            r.next = (i.clong()?, i.cint()?);
        }
        if r.st & HAS_FIRST != 0 {
            r.first = i.cint()?;
        }
        if r.st & OVERFLOW == 0 || r.st & HAS_FIRST != 0 {
            let n = i.cint()?;
            r.f = (0..n).map(|_| Field::read(i)).collect::<Result<_>>()?;
        }
        Ok(r)
    }
    pub fn write(&self, o: &mut Vec<u8>) {
        o.push(self.st);
        put_cint(o, self.id);
        if self.st & OVERFLOW != 0 {
            put_clong(o, self.next.0);
            put_cint(o, self.next.1);
        }
        if self.st & HAS_FIRST != 0 {
            put_cint(o, self.first);
        }
        if self.st & OVERFLOW == 0 || self.st & HAS_FIRST != 0 {
            put_cint(o, self.f.len() as u32);
            for f in &self.f {
                o.push(f.st);
                if !f.is_null() {
                    put_cint(o, f.d.len() as u32);
                    o.extend_from_slice(&f.d);
                }
            }
        }
    }
    /// Overlay an update image: untouched columns keep their old value.
    pub fn merge(mut self, old: &Record) -> Record {
        for (n, o) in self.f.iter_mut().zip(&old.f) {
            if n.absent() {
                *n = o.clone();
            }
        }
        self
    }
    /// Other records this one points at.
    pub fn children(&self) -> Result<Vec<(u64, u32)>> {
        let mut v = vec![];
        if self.st & OVERFLOW != 0 {
            v.push(self.next);
        }
        for f in &self.f {
            v.extend(f.pointer()?);
        }
        Ok(v)
    }
}
