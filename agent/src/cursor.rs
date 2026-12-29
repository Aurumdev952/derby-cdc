//! Bounds-checked reader for Derby's on-disk primitives (big-endian, plus `CompressedNumber`).
use anyhow::{bail, Result};

pub struct In<'a> {
    pub b: &'a [u8],
    pub p: usize,
}
impl<'a> In<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        In { b, p: 0 }
    }
    pub fn at(b: &'a [u8], p: usize) -> Self {
        In { b, p }
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        match self.p.checked_add(n).and_then(|e| self.b.get(self.p..e)) {
            Some(s) => {
                self.p += n;
                Ok(s)
            }
            None => bail!("truncated: need {n} bytes at {} of {}", self.p, self.b.len()),
        }
    }
    pub fn rest(&mut self) -> &'a [u8] {
        let s = &self.b[self.p.min(self.b.len())..];
        self.p = self.b.len();
        s
    }
    pub fn left(&self) -> usize {
        self.b.len() - self.p
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into()?))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into()?))
    }
    pub fn i32(&mut self) -> Result<i32> {
        Ok(self.u32()? as i32)
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into()?))
    }
    pub fn bool(&mut self) -> Result<bool> {
        Ok(self.u8()? != 0)
    }
    pub fn cint(&mut self) -> Result<u32> {
        let v = self.u8()? as u32;
        Ok(match v {
            0..=0x3f => v,
            0x40..=0x7f => (v & 0x3f) << 8 | self.u8()? as u32,
            _ => (v & 0x7f) << 24 | (self.u8()? as u32) << 16 | self.u16()? as u32,
        })
    }
    pub fn clong(&mut self) -> Result<u64> {
        let v = self.u8()? as u64;
        Ok(match v {
            0..=0x3f => v << 8 | self.u8()? as u64,
            0x40..=0x7f => (v & 0x3f) << 24 | (self.u8()? as u64) << 16 | self.u16()? as u64,
            _ => {
                let mut r = v & 0x7f;
                for _ in 0..7 {
                    r = r << 8 | self.u8()? as u64;
                }
                r
            }
        })
    }
    /// `DataOutput.writeUTF`
    pub fn utf(&mut self) -> Result<String> {
        let n = self.u16()? as usize;
        Ok(crate::types::mutf8(self.take(n)?))
    }
}

pub fn put_cint(o: &mut Vec<u8>, v: u32) {
    match v {
        0..=0x3f => o.push(v as u8),
        0x40..=0x3fff => o.extend_from_slice(&(v as u16 | 0x4000).to_be_bytes()),
        _ => o.extend_from_slice(&(v | 0x8000_0000).to_be_bytes()),
    }
}
pub fn put_clong(o: &mut Vec<u8>, v: u64) {
    match v {
        0..=0x3fff => o.extend_from_slice(&(v as u16).to_be_bytes()),
        0x4000..=0x3fff_ffff => o.extend_from_slice(&(v as u32 | 0x4000_0000).to_be_bytes()),
        _ => o.extend_from_slice(&(v | 1 << 63).to_be_bytes()),
    }
}
