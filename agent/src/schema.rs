//! Table definitions, read straight from the heaps of Derby's system catalogs.
use crate::cursor::In;
use crate::types::{Ty, Val};
use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    #[serde(flatten)]
    pub ty: Ty,
    pub nullable: bool,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Table {
    /// Version of this definition; every change allocates a new id.
    pub id: u32,
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
    /// Indexes into `columns`.
    pub key: Vec<usize>,
    /// The table has no primary key: the last column is the physical row id, added by us.
    pub row_id: bool,
}
pub const ROW_ID: &str = "_DERBY_ROWID";
impl Table {
    pub fn full(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }
    /// Columns that are physically stored.
    pub fn stored(&self) -> usize {
        self.columns.len() - self.row_id as usize
    }
    pub fn same_shape(&self, o: &Table) -> bool {
        self.columns == o.columns && self.key == o.key && self.name == o.name && self.schema == o.schema
    }
    /// For each column here, the column of the previous version `old` that holds its values. Matched by name; with the
    /// same number of columns, one whose old name is gone but whose position and type are unchanged counts as renamed.
    /// The engine and the sinks both use this, so what a sink keeps is what the engine assumes it kept.
    pub fn mapping(&self, old: &Table) -> Vec<Option<usize>> {
        let kind = |a: &Ty, b: &Ty| std::mem::discriminant(a) == std::mem::discriminant(b);
        let find = |i: usize| {
            let c = &self.columns[i];
            match old.columns.iter().position(|x| x.name == c.name) {
                Some(j) => kind(&old.columns[j].ty, &c.ty).then_some(j),
                None => (old.columns.len() == self.columns.len() && kind(&old.columns[i].ty, &c.ty) && !self.columns.iter().any(|x| x.name == old.columns[i].name)).then_some(i),
            }
        };
        (0..self.columns.len()).map(find).collect()
    }
    /// Whether rows can still be matched by key across the two versions.
    pub fn same_key(&self, old: &Table) -> bool {
        let m = self.mapping(old);
        self.row_id == old.row_id && self.key.iter().map(|k| m[*k]).eq(old.key.iter().map(|k| Some(*k)))
    }
}

/// A row image: per column `[u32 len][bytes]`, with `u32::MAX` for NULL. One allocation, comparable with `==`.
pub type Img = Vec<u8>;
pub const NULL: u32 = u32::MAX;
pub fn cols(img: &[u8]) -> impl Iterator<Item = Option<&[u8]>> {
    let mut p = 0;
    std::iter::from_fn(move || {
        let n = u32::from_be_bytes(img.get(p..p + 4)?.try_into().unwrap());
        p += 4;
        if n == NULL {
            return Some(None);
        }
        let s = &img[p..p + n as usize];
        p += n as usize;
        Some(Some(s))
    })
}
pub fn push_col(img: &mut Img, d: Option<&[u8]>) {
    match d {
        None => img.extend_from_slice(&NULL.to_be_bytes()),
        Some(d) => {
            img.extend_from_slice(&(d.len() as u32).to_be_bytes());
            img.extend_from_slice(d);
        }
    }
}
pub fn key_of(t: &Table, img: &[u8]) -> Vec<u8> {
    let c: Vec<_> = cols(img).collect();
    let mut k = vec![];
    for i in &t.key {
        push_col(&mut k, c.get(*i).copied().flatten());
    }
    k
}

/// Facts from `service.properties` and the directory layout.
pub struct Db {
    pub path: PathBuf,
    pub log: PathBuf,
    pub archive: bool,
    pub conglomerates: u64,
}
impl Db {
    pub fn open(path: &Path) -> Result<Db> {
        let p = path.join("service.properties");
        let raw = std::fs::read(&p).with_context(|| format!("{} is not a Derby database directory (cannot read service.properties)", path.display()))?;
        let text = String::from_utf8_lossy(&raw);
        let get = |k: &str| text.lines().filter_map(|l| l.split_once('=')).find(|(a, _)| a.trim() == k).map(|(_, v)| v.trim().replace("\\:", ":").replace("\\\\", "\\"));
        if get("dataEncryption").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
            bail!("{} is encrypted; its log cannot be read without the boot password, which this agent does not support", path.display());
        }
        let id = get("SysconglomeratesIdentifier").ok_or_else(|| anyhow!("service.properties has no SysconglomeratesIdentifier"))?;
        let device = get("logDevice").map(PathBuf::from).unwrap_or_else(|| path.to_owned());
        let conglomerates = id.parse().context("SysconglomeratesIdentifier")?;
        let db = Db { path: path.to_owned(), log: device.join("log"), archive: get("derby.storage.logArchiveMode").is_some_and(|v| v == "true"), conglomerates };
        let f = db.container(conglomerates);
        std::fs::File::open(&f).with_context(|| format!("cannot read {}; run the agent as the user that owns the database, or one that may read it", f.display()))?;
        Ok(db)
    }
    pub fn container(&self, c: u64) -> PathBuf {
        self.path.join("seg0").join(format!("c{c:x}.dat"))
    }
}

pub const CATALOGS: [&str; 6] = ["SYSCONGLOMERATES", "SYSTABLES", "SYSSCHEMAS", "SYSCOLUMNS", "SYSCONSTRAINTS", "SYSKEYS"];
/// Columns we decode from each catalog; changes elsewhere (identity counters, for instance) are ignored.
pub const CATALOG_COLS: [usize; 6] = [8, 4, 2, 4, 4, 2];

fn s(d: Option<&[u8]>) -> Result<String> {
    match (Ty::Varchar { length: 0 }).decode(d)? {
        Val::Str(s) => Ok(s),
        _ => Ok(String::new()),
    }
}
fn n(d: Option<&[u8]>, t: Ty) -> Result<i64> {
    match t.decode(d)? {
        Val::Int(n) => Ok(n),
        _ => bail!("unexpected NULL in a system catalog"),
    }
}
/// Base column positions (1-based) of an index descriptor.
fn index_columns(d: &[u8]) -> Result<Vec<usize>> {
    let i = &mut In::new(d);
    let mut f = i.u16()?;
    if f == 268 {
        f = i.u16()?; // some versions store the enclosing IndexRowGenerator too
    }
    if f != 387 || i.u16()? != 313 {
        bail!("unknown index descriptor format {f}");
    }
    let mut m = HashMap::new();
    for _ in 0..i.u32()? {
        if i.u16()? != 1 {
            bail!("unknown index descriptor key");
        }
        let k = i.utf()?;
        match i.u16()? {
            1 => {
                i.utf()?;
            }
            303 => {
                m.insert(k, i.i32()? as usize);
            }
            f => bail!("unknown index descriptor value format {f}"),
        }
    }
    let len = *m.get("keyLength").ok_or_else(|| anyhow!("index descriptor has no keyLength"))?;
    (0..len).map(|k| m.get(&format!("bcp{k}")).copied().ok_or_else(|| anyhow!("index descriptor is missing column {k}"))).collect()
}

pub type Rows = Vec<Img>;
/// Resolve the heap containers of the other catalogs from SYSCONGLOMERATES and SYSTABLES.
pub fn conglomerate_names(cong: &Rows) -> Result<Vec<(String, u64)>> {
    let mut v = vec![];
    for r in cong {
        let c: Vec<_> = cols(r).collect();
        if c[4] == Some(&[0]) {
            v.push((s(c[1])?, n(c[2], Ty::Bigint)? as u64));
        }
    }
    Ok(v)
}
/// All user tables, as `(definition, heap container)`. `id` is left 0. Tables we cannot represent are returned as errors.
pub fn user_tables(cat: &[Rows]) -> Result<(Vec<(Table, u64)>, Vec<(String, String)>)> {
    let [cong, tabs, schemas, columns, cons, keys] = cat else { bail!("expected {} catalogs", CATALOGS.len()) };
    let mut schema = HashMap::new();
    for r in schemas {
        let c: Vec<_> = cols(r).collect();
        schema.insert(s(c[0])?, s(c[1])?);
    }
    let mut heap = HashMap::new();
    let mut index = HashMap::new();
    for r in cong {
        let c: Vec<_> = cols(r).collect();
        if c[4] == Some(&[0]) {
            heap.insert(s(c[1])?, n(c[2], Ty::Bigint)? as u64);
        } else {
            index.insert(s(c[7])?, c[5].unwrap_or_default().to_vec());
        }
    }
    let mut cc: HashMap<String, BTreeMap<i64, (String, Vec<u8>)>> = HashMap::new();
    for r in columns {
        let c: Vec<_> = cols(r).collect();
        cc.entry(s(c[0])?).or_default().insert(n(c[2], Ty::Integer)?, (s(c[1])?, c[3].unwrap_or_default().to_vec()));
    }
    let key_index: HashMap<String, String> = keys.iter().map(|r| { let c: Vec<_> = cols(r).collect(); Ok((s(c[0])?, s(c[1])?)) }).collect::<Result<_>>()?;
    let mut pk = HashMap::new();
    for r in cons {
        let c: Vec<_> = cols(r).collect();
        if s(c[3])? == "P" {
            if let Some(d) = key_index.get(&s(c[0])?).and_then(|i| index.get(i)) {
                pk.insert(s(c[1])?, index_columns(d)?);
            }
        }
    }
    let (mut out, mut bad) = (vec![], vec![]);
    for r in tabs {
        let c: Vec<_> = cols(r).collect();
        if s(c[2])? != "T" {
            continue; // views, synonyms, system tables
        }
        let (id, name) = (s(c[0])?, s(c[1])?);
        let sch = schema.get(&s(c[3])?).cloned().unwrap_or_default();
        let full = format!("{sch}.{name}");
        let Some(container) = heap.get(&id) else { continue };
        let defs = cc.remove(&id).unwrap_or_default();
        let columns: Result<Vec<Column>> = defs.into_values().map(|(name, d)| Ty::from_catalog(&d).with_context(|| format!("column {name}")).map(|(ty, nullable)| Column { name, ty, nullable })).collect();
        match columns {
            Err(e) => bad.push((full, format!("{e:#}"))),
            Ok(mut columns) => {
                let mut key: Vec<usize> = pk.get(&id).map(|k| k.iter().map(|p| p - 1).collect()).unwrap_or_default();
                let row_id = key.is_empty();
                if row_id {
                    key.push(columns.len());
                    columns.push(Column { name: ROW_ID.into(), ty: Ty::Varchar { length: 40 }, nullable: false });
                }
                out.push((Table { id: 0, schema: sch, name, columns, key, row_id }, *container));
            }
        }
    }
    out.sort_by(|a, b| a.0.full().cmp(&b.0.full()));
    Ok((out, bad))
}

/// `SCHEMA.TABLE` patterns with `*` wildcards; unquoted names match case-insensitively.
#[derive(Clone)]
pub struct Filter {
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}
impl Filter {
    pub fn matches(&self, full: &str) -> bool {
        self.include.iter().any(|p| glob(p, full)) && !self.exclude.iter().any(|p| glob(p, full))
    }
}
fn glob(p: &str, t: &str) -> bool {
    fn go(p: &[u8], t: &[u8]) -> bool {
        match p.split_first() {
            None => t.is_empty(),
            Some((b'*', r)) => (0..=t.len()).any(|i| go(r, &t[i..])),
            Some((c, r)) => t.first().is_some_and(|x| x.eq_ignore_ascii_case(c)) && go(r, &t[1..]),
        }
    }
    go(p.as_bytes(), t.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn globs() {
        let f = Filter { include: vec!["app.*".into(), "X.Y".into()], exclude: vec!["APP.TMP_*".into()] };
        assert!(f.matches("APP.ORDERS") && f.matches("x.y"));
        assert!(!f.matches("APP.TMP_1") && !f.matches("OTHER.T"));
    }
    #[test]
    fn images() {
        let mut i = vec![];
        push_col(&mut i, Some(b"ab"));
        push_col(&mut i, None);
        push_col(&mut i, Some(b""));
        assert_eq!(cols(&i).collect::<Vec<_>>(), vec![Some(&b"ab"[..]), None, Some(&b""[..])]);
    }
}
