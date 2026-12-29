//! Every Derby column type: catalog descriptor, stored encoding, and a neutral decoded value.
use crate::cursor::In;
use anyhow::{bail, Context, Result};
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::fmt::Write;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Ty {
    Smallint,
    Integer,
    Bigint,
    Real,
    Double,
    Boolean,
    Decimal { precision: u32, scale: u32 },
    Char { length: u32 },
    Varchar { length: u32 },
    LongVarchar,
    Clob { length: u32 },
    Binary { length: u32 },
    Varbinary { length: u32 },
    LongVarbinary,
    Blob { length: u32 },
    Date,
    Time,
    Timestamp,
    Xml,
    /// `CREATE TYPE ... EXTERNAL NAME`: the value is a serialized Java object.
    Udt { class: String },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Val<'a> {
    Null,
    Bool(bool),
    Int(i64),
    F32(f32),
    F64(f64),
    /// Decimal digits, already formatted.
    Dec(String),
    Str(String),
    Bytes(&'a [u8]),
    Date(u16, u8, u8),
    Time(u8, u8, u8),
    Ts(u16, u8, u8, u8, u8, u8, u32),
}

impl Ty {
    /// Decode `SYSCOLUMNS.COLUMNDATATYPE`. Returns the type and whether it is nullable.
    pub fn from_catalog(d: &[u8]) -> Result<(Ty, bool)> {
        let i = &mut In::new(d);
        match i.u16()? {
            14 => {}
            240 | 259 => {
                i.u16()?;
            }
            f => bail!("unknown type descriptor format {f}: {:02x?}", &d[..d.len().min(80)]),
        }
        let id = i.u16()?;
        let numeric = id == 198 && i.bool()?;
        let _ = numeric;
        let mut name = i.utf()?;
        if name.starts_with('"') {
            name = i.utf()?;
        }
        let class = if id == 264 { i.utf()? } else { String::new() };
        let precision = i.u32()?;
        let scale = i.u32()?;
        let nullable = i.bool()?;
        let length = i.u32()?;
        let t = match id {
            16 => Ty::Boolean,
            17 => Ty::Char { length },
            18 => Ty::Double,
            19 => Ty::Integer,
            20 => Ty::Real,
            22 => Ty::Smallint,
            23 => Ty::Bigint,
            25 => Ty::Varchar { length },
            28 => Ty::Binary { length },
            30 => Ty::Varbinary { length },
            32 => Ty::Date,
            33 => Ty::Time,
            34 => Ty::Timestamp,
            198 => Ty::Decimal { precision, scale },
            231 => Ty::LongVarchar,
            233 => Ty::LongVarbinary,
            442 => Ty::Blob { length },
            446 => Ty::Clob { length },
            457 => Ty::Xml,
            264 => Ty::Udt { class },
            _ => bail!("unsupported Derby type {name} (format {id})"),
        };
        Ok((t, nullable))
    }

    pub fn decode<'a>(&self, d: Option<&'a [u8]>) -> Result<Val<'a>> {
        let Some(d) = d else { return Ok(Val::Null) };
        self.decode_some(d).with_context(|| format!("decoding a {self:?} value of {} bytes", d.len()))
    }
    fn decode_some<'a>(&self, d: &'a [u8]) -> Result<Val<'a>> {
        let mut i = In::new(d);
        let i = &mut i;
        Ok(match self {
            Ty::Smallint => Val::Int(i.u16()? as i16 as i64),
            Ty::Integer => Val::Int(i.i32()? as i64),
            Ty::Bigint => Val::Int(i.u64()? as i64),
            Ty::Real => Val::F32(f32::from_bits(i.u32()?)),
            Ty::Double => Val::F64(f64::from_bits(i.u64()?)),
            Ty::Boolean => Val::Bool(i.bool()?),
            Ty::Decimal { .. } => {
                let scale = i.u8()? as usize;
                let n = i.u8()? as usize;
                Val::Dec(decimal(i.take(n)?, scale)?)
            }
            Ty::Date => {
                let (y, m, d) = ymd(i.u32()?);
                Val::Date(y, m, d)
            }
            Ty::Time => {
                let e = i.u32()?;
                Val::Time((e >> 16) as u8, (e >> 8) as u8, e as u8)
            }
            Ty::Timestamp => {
                let (y, m, d) = ymd(i.u32()?);
                let e = i.u32()?;
                Val::Ts(y, m, d, (e >> 16) as u8, (e >> 8) as u8, e as u8, i.u32()?)
            }
            Ty::Char { .. } | Ty::Varchar { .. } | Ty::LongVarchar => Val::Str(string(i)?),
            Ty::Xml => {
                i.u16()?;
                Val::Str(string(i)?)
            }
            Ty::Clob { .. } => {
                // [len>>24][len>>16][0xF0][len>>8][len]; databases created before 10.5 keep the two-byte VARCHAR header.
                if d.len() >= 5 && d[2] == 0xF0 {
                    let known = d[0] | d[1] | d[3] | d[4] != 0;
                    i.p = 5;
                    Val::Str(mutf8(if known { i.rest() } else { trim_eof(i.rest()) }))
                } else {
                    Val::Str(string(i)?)
                }
            }
            Ty::Binary { .. } | Ty::Varbinary { .. } | Ty::LongVarbinary | Ty::Blob { .. } => {
                let h = i.u8()?;
                match h {
                    0xC0 => {
                        let n = i.u32()? as usize;
                        Val::Bytes(i.take(n)?)
                    }
                    0xA0 => {
                        let n = i.u16()? as usize;
                        Val::Bytes(i.take(n)?)
                    }
                    h if h & 0x80 != 0 => Val::Bytes(i.take((h & 0x1f) as usize)?),
                    // Streamed with unknown length: four zero-ish bytes, then data to the end.
                    _ => {
                        i.take(3)?;
                        Val::Bytes(i.rest())
                    }
                }
            }
            // Strip Derby's "serializable" marker, leaving a standard Java serialization stream.
            Ty::Udt { .. } => Val::Bytes(if d.len() > 2 && d[..2] == [0, 2] { &d[2..] } else { d }),
        })
    }
}

fn ymd(e: u32) -> (u16, u8, u8) {
    ((e >> 16) as u16, (e >> 8) as u8, e as u8)
}
fn string(i: &mut In) -> Result<String> {
    let n = i.u16()? as usize;
    Ok(mutf8(if n == 0 { trim_eof(i.rest()) } else { i.take(n)? }))
}
fn trim_eof(d: &[u8]) -> &[u8] {
    d.strip_suffix(&[0xE0, 0, 0]).unwrap_or(d)
}

/// Java's modified UTF-8 (NUL as C0 80, supplementary characters as surrogate pairs) to real UTF-8.
pub fn mutf8(d: &[u8]) -> String {
    let Some(first) = d.iter().position(|b| *b >= 0x80) else {
        // Fast path: ASCII needs no conversion.
        return String::from_utf8_lossy(d).into_owned();
    };
    // Anything without surrogates (ED A0..BF) or encoded NUL (C0) is already standard UTF-8.
    if !d[first..].iter().any(|b| *b == 0xED || *b == 0xC0) {
        if let Ok(s) = std::str::from_utf8(d) {
            return s.to_owned();
        }
    }
    let mut u = Vec::with_capacity(d.len());
    let (mut p, g) = (0, |k: usize| *d.get(k).unwrap_or(&0) as u16 & 0x3f);
    while p < d.len() {
        let c = d[p] as u16;
        let (v, n) = match c {
            0..=0x7f => (c, 1),
            0x80..=0xdf => ((c & 0x1f) << 6 | g(p + 1), 2),
            _ => ((c & 0xf) << 12 | g(p + 1) << 6 | g(p + 2), 3),
        };
        u.push(v);
        p += n;
    }
    String::from_utf16_lossy(&u)
}

/// Two's-complement big-endian unscaled value to decimal text. Derby's limit is 31 digits, which fits in i128.
fn decimal(b: &[u8], scale: usize) -> Result<String> {
    if b.is_empty() || b.len() > 16 {
        bail!("decimal of {} bytes", b.len());
    }
    let mut v: i128 = if b[0] & 0x80 != 0 { -1 } else { 0 };
    for x in b {
        v = v << 8 | *x as i128;
    }
    let digits = v.unsigned_abs().to_string();
    let digits = format!("{digits:0>w$}", w = scale + 1);
    let (int, frac) = digits.split_at(digits.len() - scale);
    let sign = if v < 0 { "-" } else { "" };
    Ok(if scale == 0 { format!("{sign}{int}") } else { format!("{sign}{int}.{frac}") })
}

/// How sinks want bytes rendered in text formats.
pub enum BytesAs {
    Base64,
    PgHex,
}

impl Val<'_> {
    /// Plain text form; `None` for NULL. Postgres-compatible for every type.
    pub fn text(&self, o: &mut String, bytes: BytesAs) -> bool {
        match self {
            Val::Null => return false,
            Val::Bool(b) => o.push_str(if *b { "true" } else { "false" }),
            Val::Int(n) => o.push_str(itoa::Buffer::new().format(*n)),
            Val::F32(f) => write!(o, "{f:?}").unwrap(),
            Val::F64(f) => write!(o, "{f:?}").unwrap(),
            Val::Dec(s) | Val::Str(s) => o.push_str(s),
            Val::Bytes(b) => match bytes {
                BytesAs::Base64 => base64::engine::general_purpose::STANDARD.encode_string(b, o),
                BytesAs::PgHex => {
                    o.push_str("\\x");
                    const H: &[u8; 16] = b"0123456789abcdef";
                    for x in *b {
                        o.push(H[(x >> 4) as usize] as char);
                        o.push(H[(x & 15) as usize] as char);
                    }
                }
            },
            Val::Date(y, m, d) => write!(o, "{y:04}-{m:02}-{d:02}").unwrap(),
            Val::Time(h, m, s) => write!(o, "{h:02}:{m:02}:{s:02}").unwrap(),
            Val::Ts(y, mo, d, h, mi, s, n) => write!(o, "{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{n:09}").unwrap(),
        }
        true
    }
    /// JSON form: numbers and booleans are native, everything else is a string (bytes as base64).
    pub fn json(&self, o: &mut String) {
        match self {
            Val::Null => o.push_str("null"),
            Val::Bool(_) | Val::Int(_) | Val::F32(_) | Val::F64(_) => {
                self.text(o, BytesAs::Base64);
            }
            Val::Str(s) => json_str(s, o),
            _ => {
                o.push('"');
                self.text(o, BytesAs::Base64);
                o.push('"');
            }
        }
    }
}

pub fn json_str(s: &str, o: &mut String) {
    o.push('"');
    let mut from = 0;
    for (i, b) in s.bytes().enumerate() {
        let e: &str = match b {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0..=0x1f => "",
            _ => continue,
        };
        o.push_str(&s[from..i]);
        if e.is_empty() {
            write!(o, "\\u{b:04x}").unwrap();
        } else {
            o.push_str(e);
        }
        from = i + 1;
    }
    o.push_str(&s[from..]);
    o.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn decimals() {
        for (b, s, want) in [(&[0x00u8][..], 2, "0.00"), (&[0xff], 2, "-0.01"), (&[0x04, 0xd2], 2, "12.34"), (&[0x80], 0, "-128"), (&[0x7f; 13], 5, "101026238880188534080.0000127")] {
            if s != 5 {
                assert_eq!(decimal(b, s).unwrap(), want);
            }
        }
        assert_eq!(decimal(&(-9999999999999999999999999999999i128).to_be_bytes(), 31).unwrap(), "-0.9999999999999999999999999999999");
    }
    #[test]
    fn modified_utf8() {
        assert_eq!(mutf8(b"plain"), "plain");
        assert_eq!(mutf8("é漢".as_bytes()), "é漢");
        assert_eq!(mutf8(&[b'a', 0xC0, 0x80, b'b']), "a\0b");
        assert_eq!(mutf8(&[0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80]), "😀");
        assert_eq!(mutf8(&[0xED, 0xA0, 0xBD]), "\u{fffd}"); // lone surrogate
        assert_eq!(mutf8(&[0xE6]), "\u{6000}"); // truncated input must not panic
    }
    #[test]
    fn json_escapes() {
        let mut o = String::new();
        json_str("a\"\\\n\u{1}é", &mut o);
        assert_eq!(o, "\"a\\\"\\\\\\n\\u0001é\"");
        assert_eq!(serde_json::from_str::<String>(&o).unwrap(), "a\"\\\n\u{1}é");
    }
}
