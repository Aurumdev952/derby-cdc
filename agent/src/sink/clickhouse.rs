//! ClickHouse over HTTP. Tables are ReplacingMergeTree(_version, _deleted), so redelivery after a crash is harmless.
use super::{At, Change, Sink};
use crate::journal::Op;
use crate::schema::{cols, Img, Table};
use crate::types::{Ty, Val};
use anyhow::{anyhow, bail, Result};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub name: Option<String>,
    /// http(s)://host:8123
    pub url: String,
    #[serde(default = "def")]
    pub database: String,
    #[serde(default = "def")]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub tables: Vec<String>,
}
fn def() -> String {
    "default".into()
}
const MARK: &str = "derbycdc:";
const DROPPED: &str = "derbycdc dropped:";

pub struct Ch {
    cfg: Config,
    http: ureq::Agent,
    /// Definition each target has, kept in its table comment.
    defs: HashMap<String, Arc<Table>>,
    /// Dropped in Derby, kept here.
    dropped: HashSet<String>,
    buf: HashMap<String, (Arc<Table>, Vec<u8>)>,
    snap: Vec<String>,
}

fn q(s: &str) -> String {
    format!("`{}`", s.replace('\\', "\\\\").replace('`', "\\`"))
}
fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}
fn ch_type(t: &Ty) -> String {
    match t {
        Ty::Smallint => "Int16".into(),
        Ty::Integer => "Int32".into(),
        Ty::Bigint => "Int64".into(),
        Ty::Real => "Float32".into(),
        Ty::Double => "Float64".into(),
        Ty::Boolean => "Bool".into(),
        Ty::Decimal { precision, scale } => format!("Decimal({precision},{scale})"),
        Ty::Date => "Date32".into(),
        Ty::Timestamp => "DateTime64(6,'UTC')".into(),
        _ => "String".into(),
    }
}
fn name(t: &Table) -> String {
    if t.schema == "APP" { t.name.to_lowercase() } else { format!("{}_{}", t.schema, t.name).to_lowercase() }
}
/// Days since 1970-01-01 in the proleptic Gregorian calendar.
fn days(y: u16, m: u8, d: u8) -> i64 {
    let (y, m) = (y as i64 - (m <= 2) as i64, m as i64);
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d as i64 - 1;
    era * 146097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719468
}
/// RowBinary value: exact for every type, unlike ClickHouse's text parsers, which round floats.
fn put(ty: &Ty, v: &Val, o: &mut Vec<u8>) {
    let bytes = |b: &[u8], o: &mut Vec<u8>| {
        let mut n = b.len();
        while n > 0x7f {
            o.push(n as u8 | 0x80);
            n >>= 7;
        }
        o.push(n as u8);
        o.extend_from_slice(b);
    };
    // Date32 and DateTime64 hold 1900 to 2299; sentinels such as 9999-12-31 become the nearest bound.
    let (lo, hi) = (days(1900, 1, 1), days(2299, 12, 31));
    match (ty, v) {
        (_, Val::Null) => {}
        (Ty::Smallint, Val::Int(n)) => o.extend_from_slice(&(*n as i16).to_le_bytes()),
        (Ty::Integer, Val::Int(n)) => o.extend_from_slice(&(*n as i32).to_le_bytes()),
        (_, Val::Int(n)) => o.extend_from_slice(&n.to_le_bytes()),
        (_, Val::Bool(b)) => o.push(*b as u8),
        (_, Val::F32(f)) => o.extend_from_slice(&f.to_le_bytes()),
        (_, Val::F64(f)) => o.extend_from_slice(&f.to_le_bytes()),
        (_, Val::Dec(s)) => {
            let Ty::Decimal { precision, scale } = ty else { unreachable!("a decimal value in a {ty:?} column") };
            let have = s.split_once('.').map_or(0, |(_, f)| f.len());
            let n: i128 = s.replace('.', "").parse().unwrap_or_default();
            let n = n * 10i128.pow((*scale as usize).saturating_sub(have) as u32);
            o.extend_from_slice(&n.to_le_bytes()[..if *precision <= 9 { 4 } else if *precision <= 18 { 8 } else { 16 }]);
        }
        (_, Val::Date(y, m, d)) => o.extend_from_slice(&(days(*y, *m, *d).clamp(lo, hi) as i32).to_le_bytes()),
        (_, Val::Ts(y, mo, d, h, mi, s, n)) => {
            let us = (days(*y, *mo, *d) * 86400 + *h as i64 * 3600 + *mi as i64 * 60 + *s as i64) * 1_000_000 + *n as i64 / 1000;
            o.extend_from_slice(&us.clamp(lo * 86_400_000_000, (hi + 1) * 86_400_000_000 - 1).to_le_bytes());
        }
        (_, Val::Bytes(b)) => bytes(b, o),
        (_, Val::Str(s)) => bytes(s.as_bytes(), o),
        (_, Val::Time(h, m, s)) => bytes(format!("{h:02}:{m:02}:{s:02}").as_bytes(), o),
    }
}

impl Ch {
    pub fn new(cfg: Config) -> Result<Ch> {
        let http = ureq::AgentBuilder::new().timeout_connect(std::time::Duration::from_secs(10)).timeout(std::time::Duration::from_secs(600)).build();
        let mut s = Ch { cfg, http, defs: HashMap::new(), dropped: HashSet::new(), buf: HashMap::new(), snap: vec![] };
        s.sql(&format!("create database if not exists {}", q(&s.cfg.database)))?;
        let l = s.sql(&format!("select name, comment from system.tables where database={} and (startsWith(comment, {}) or startsWith(comment, {})) format JSONCompactEachRow", lit(&s.cfg.database), lit(MARK), lit(DROPPED)))?;
        for r in l.lines() {
            let (_, c): (String, String) = serde_json::from_str(r)?;
            let dropped = c.starts_with(DROPPED);
            let t: Table = serde_json::from_str(&c[if dropped { DROPPED.len() } else { MARK.len() }..])?;
            if dropped {
                s.dropped.insert(t.full());
            }
            s.defs.insert(t.full(), Arc::new(t));
        }
        Ok(s)
    }
    fn post(&self, query: Option<&str>, body: &[u8]) -> Result<String> {
        let mut r = self.http.post(&self.cfg.url).set("X-ClickHouse-User", &self.cfg.user).set("X-ClickHouse-Key", &self.cfg.password).query("wait_end_of_query", "1");
        if let Some(x) = query {
            r = r.query("query", x);
        }
        match r.send_bytes(body) {
            Ok(r) => Ok(r.into_string()?),
            Err(ureq::Error::Status(c, r)) => bail!("ClickHouse returned {c}: {}", r.into_string().unwrap_or_default().chars().take(500).collect::<String>()),
            Err(ureq::Error::Transport(e)) => Err(anyhow!("cannot reach ClickHouse at {}: {}", self.cfg.url, e.kind())),
        }
    }
    fn sql(&self, x: &str) -> Result<String> {
        self.post(None, x.as_bytes())
    }
    fn at(&self, t: &Table) -> String {
        format!("{}.{}", q(&self.cfg.database), q(&name(t)))
    }
    fn create(&self, t: &Table) -> Result<()> {
        let c: Vec<_> = t.columns.iter().enumerate().map(|(i, c)| { let ty = ch_type(&c.ty); format!("{} {}", q(&c.name.to_lowercase()), if t.key.contains(&i) { ty } else { format!("Nullable({ty})") }) }).collect();
        let k: Vec<_> = t.key.iter().map(|k| q(&t.columns[*k].name.to_lowercase())).collect();
        self.sql(&format!("create table {} ({}, _version UInt64, _deleted UInt8) engine=ReplacingMergeTree(_version,_deleted) order by ({}) comment {}", self.at(t), c.join(","), k.join(","), lit(&format!("{MARK}{}", serde_json::to_string(t)?))))?;
        Ok(())
    }
    fn evolve(&mut self, t: &Arc<Table>) -> Result<()> {
        let at = self.at(t);
        match self.defs.get(&t.full()).cloned() {
            Some(_) if self.dropped.remove(&t.full()) => {
                self.sql(&format!("drop table {at}"))?;
                self.create(t)?;
            }
            Some(o) if o.same_shape(t) => return Ok(()),
            None => {
                let there = self.sql(&format!("exists table {at}"))?;
                if there.trim() == "1" {
                    bail!("{at} already exists and was not created by this agent; rename or drop it");
                }
                self.create(t)?;
            }
            Some(o) if !t.same_key(&o) || t.key.iter().any(|k| !o.columns.contains(&t.columns[*k])) => {
                // The sorting key cannot be altered. The agent re-sends every row after a key change.
                self.sql(&format!("drop table {at}"))?;
                self.create(t)?;
            }
            Some(o) => {
                let named = |c: &crate::schema::Column| q(&c.name.to_lowercase());
                for (c, from) in t.columns.iter().zip(t.mapping(&o)) {
                    let n = named(c);
                    match from.map(|j| &o.columns[j]) {
                        // A column dropped earlier may still be here with its old values; start it afresh.
                        None => {
                            self.sql(&format!("alter table {at} drop column if exists {n}"))?;
                            self.sql(&format!("alter table {at} add column {n} Nullable({})", ch_type(&c.ty)))?;
                        }
                        Some(x) => {
                            if x.name != c.name {
                                self.sql(&format!("alter table {at} drop column if exists {n}"))?;
                                self.sql(&format!("alter table {at} rename column {} to {n}", named(x)))?;
                            }
                            if ch_type(&x.ty) != ch_type(&c.ty) {
                                self.sql(&format!("alter table {at} modify column {n} Nullable({})", ch_type(&c.ty)))?;
                            }
                        }
                    }
                }
                self.sql(&format!("alter table {at} modify comment {}", lit(&format!("{MARK}{}", serde_json::to_string(&**t)?))))?;
            }
        }
        self.defs.insert(t.full(), t.clone());
        Ok(())
    }
    fn add(&mut self, t: &Arc<Table>, img: &[u8], version: u64, deleted: bool) -> Result<()> {
        let (_, b) = self.buf.entry(t.full()).or_insert_with(|| (t.clone(), vec![]));
        for (i, (c, d)) in t.columns.iter().zip(cols(img)).enumerate() {
            let key = t.key.contains(&i);
            let v = c.ty.decode(if deleted && !key { None } else { d })?;
            if !key {
                b.push((v == Val::Null) as u8);
            }
            put(&c.ty, &v, b);
        }
        b.extend_from_slice(&version.to_le_bytes());
        b.push(deleted as u8);
        if b.len() > 32 << 20 {
            self.flush(&t.full())?;
        }
        Ok(())
    }
    fn flush(&mut self, full: &str) -> Result<()> {
        if let Some((t, b)) = self.buf.remove(full) {
            let c: Vec<_> = t.columns.iter().map(|c| q(&c.name.to_lowercase())).collect();
            self.post(Some(&format!("insert into {} ({},_version,_deleted) format RowBinary", self.at(&t), c.join(","))), &b)?;
        }
        Ok(())
    }
    fn flush_all(&mut self) -> Result<()> {
        let k: Vec<String> = self.buf.keys().cloned().collect();
        k.iter().try_for_each(|k| self.flush(k))
    }
}

impl Sink for Ch {
    fn position(&mut self) -> Result<At> {
        Ok(if self.defs.is_empty() { At::Nothing } else { At::Unknown })
    }
    fn snapshot_begin(&mut self) -> Result<()> {
        self.snap.clear();
        Ok(())
    }
    fn snapshot_table(&mut self, t: &Arc<Table>) -> Result<()> {
        if self.defs.contains_key(&t.full()) {
            self.snap.push(self.at(t));
        }
        self.evolve(t)
    }
    fn snapshot_row(&mut self, t: &Arc<Table>, pos: u64, img: Img) -> Result<()> {
        self.add(t, &img, pos, false)
    }
    fn snapshot_end(&mut self, pos: u64) -> Result<()> {
        self.flush_all()?;
        // Rows from an earlier run that the new snapshot did not replace no longer exist in Derby.
        for t in std::mem::take(&mut self.snap) {
            self.sql(&format!("delete from {t} where _version < {pos}"))?;
        }
        Ok(())
    }
    fn apply(&mut self, changes: Vec<Change>, _: u64) -> Result<()> {
        for c in changes {
            let r = match c {
                Change::Row(r) => r,
                Change::Schema(t) => {
                    self.flush(&t.full())?;
                    self.evolve(&t)?;
                    continue;
                }
                Change::Drop(t) => {
                    // Keep the data; a new table of the same name will replace it.
                    self.flush(&t.full())?;
                    if self.defs.contains_key(&t.full()) && self.dropped.insert(t.full()) {
                        self.sql(&format!("alter table {} modify comment {}", self.at(&t), lit(&format!("{DROPPED}{}", serde_json::to_string(&*t)?))))?;
                    }
                    continue;
                }
            };
            self.evolve(&r.table)?;
            match (r.op, &r.before, &r.after) {
                (Op::Delete, Some(b), _) => self.add(&r.table, b, r.pos, true)?,
                (_, _, Some(a)) => self.add(&r.table, a, r.pos, false)?,
                _ => bail!("row change without an image"),
            }
        }
        self.flush_all()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn days() {
        for (y, m, d, n) in [(1970, 1, 1, 0), (2024, 2, 29, 19782), (1900, 1, 1, -25567), (2299, 12, 31, 120529), (1, 1, 1, -719162)] {
            assert_eq!(super::days(y, m, d), n);
        }
    }
}
