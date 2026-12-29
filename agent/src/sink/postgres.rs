//! Postgres (and compatible) destination. Rows and position commit together, so delivery is exactly once.
use super::{At, Change, Sink};
use crate::journal::Op;
use crate::schema::{cols, key_of, Img, Table};
use crate::types::{BytesAs, Ty, Val};
use anyhow::{anyhow, bail, Context, Result};
use postgres::{Client, GenericClient, Transaction};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::sync::Arc;

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub name: Option<String>,
    /// postgres://user:password@host/db ; add ?sslmode=require for TLS
    pub url: String,
    /// PEM file with the authority that signed the server's certificate, when it is not a public one.
    #[serde(default)]
    pub ca_file: Option<std::path::PathBuf>,
    #[serde(default = "public")]
    pub schema: String,
    #[serde(default)]
    pub tables: Vec<String>,
    /// Take over (and first empty) tables that already exist and were not created by this agent.
    #[serde(default)]
    pub replace_existing: bool,
}
fn public() -> String {
    "public".into()
}

pub struct Pg {
    cfg: Config,
    name: String,
    c: Client,
    /// Definitions as the destination has them, by source table name.
    defs: Defs,
    copy: Option<Copy>,
}
/// The flag marks tables dropped in Derby. Their data is kept until a table of the same name replaces it.
type Defs = HashMap<String, (Arc<Table>, bool)>;
struct Copy {
    table: Arc<Table>,
    buf: String,
}

fn q(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
fn pg_type(t: &Ty) -> String {
    match t {
        Ty::Smallint => "smallint".into(),
        Ty::Integer => "integer".into(),
        Ty::Bigint => "bigint".into(),
        Ty::Real => "real".into(),
        Ty::Double => "double precision".into(),
        Ty::Boolean => "boolean".into(),
        Ty::Decimal { precision, scale } => format!("numeric({precision},{scale})"),
        // text, not char(n): Postgres ignores CHAR padding in comparisons and would change its meaning
        Ty::Char { .. } | Ty::Varchar { .. } | Ty::LongVarchar | Ty::Clob { .. } => "text".into(),
        Ty::Binary { .. } | Ty::Varbinary { .. } | Ty::LongVarbinary | Ty::Blob { .. } | Ty::Udt { .. } => "bytea".into(),
        Ty::Date => "date".into(),
        Ty::Time => "time(0)".into(),
        Ty::Timestamp => "timestamp".into(),
        Ty::Xml => "xml".into(),
    }
}
fn text(v: &Val) -> Option<String> {
    let mut o = String::new();
    match v {
        // Postgres rejects year 0 and rounds nanoseconds, which can carry into the next second; truncate instead.
        Val::Ts(y, mo, d, h, mi, s, n) => Some(format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{:06}", n / 1000)),
        // Postgres text cannot contain NUL.
        Val::Str(s) if s.contains('\0') => Some(s.replace('\0', "")),
        v => v.text(&mut o, BytesAs::PgHex).then_some(o),
    }
}

impl Pg {
    pub fn new(cfg: Config, name: &str) -> Result<Pg> {
        let c = connect(&cfg.url, cfg.ca_file.as_deref()).map_err(|e| anyhow!("cannot connect: {}", detail(&e)))?;
        let mut s = Pg { cfg, name: name.into(), c, defs: HashMap::new(), copy: None };
        s.setup().map_err(|e| anyhow!("setup: {}", detail(&e)))?;
        Ok(s)
    }
    fn setup(&mut self) -> Result<()> {
        self.c.batch_execute("set client_min_messages=warning; set synchronous_commit=on; set xmloption=content; create schema if not exists _derbycdc; create table if not exists _derbycdc.position(name text primary key, pos bigint not null); create table if not exists _derbycdc.tables(name text, source text, def text not null, dropped boolean not null default false, primary key(name, source))")?;
        let got: bool = self.c.query_one("select pg_try_advisory_lock(hashtext('derbycdc:' || $1))", &[&self.name])?.get(0);
        if !got {
            bail!("another agent is delivering to this database under the name {}", self.name);
        }
        for r in self.c.query("select source, def, dropped from _derbycdc.tables where name=$1", &[&self.name])? {
            self.defs.insert(r.get(0), (Arc::new(serde_json::from_str(r.get(1))?), r.get(2)));
        }
        Ok(())
    }
}
fn connect(url: &str, ca_file: Option<&std::path::Path>) -> Result<Client> {
    #[allow(deprecated)] // only for its lack of post-quantum key exchange
    let provider = rustls::crypto::ring::default_provider();
    let mut roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
    if let Some(f) = ca_file {
        use rustls::pki_types::{pem::PemObject, CertificateDer};
        for c in CertificateDer::pem_file_iter(f).with_context(|| format!("cannot read {}", f.display()))? {
            roots.add(c.with_context(|| format!("{} is not a PEM certificate", f.display()))?)?;
        }
    }
    let tls = rustls::ClientConfig::builder_with_provider(provider.into()).with_safe_default_protocol_versions()?.with_root_certificates(roots).with_no_client_auth();
    let mut cfg: postgres::Config = url.parse()?;
    cfg.application_name("derbycdc").keepalives_idle(std::time::Duration::from_secs(30)).connect_timeout(std::time::Duration::from_secs(10));
    Ok(cfg.connect(tokio_postgres_rustls::MakeRustlsConnect::new(tls))?)
}
/// `postgres::Error` hides the server's message behind "db error".
fn detail(e: &anyhow::Error) -> String {
    match e.chain().find_map(|c| c.downcast_ref::<postgres::Error>()).and_then(|p| p.as_db_error()) {
        Some(d) => format!("{}{}", d.message(), d.detail().map(|x| format!(" ({x})")).unwrap_or_default()),
        None => format!("{e:#}"),
    }
}

/// Everything that decides how a source table maps to its target.
struct Target {
    sql: String,
    cols: Vec<String>,
    key: Vec<String>,
}
fn target(cfg: &Config, t: &Table) -> Result<Target> {
    let name = if t.schema == "APP" { t.name.to_lowercase() } else { format!("{}_{}", t.schema, t.name).to_lowercase() };
    let cols: Vec<String> = t.columns.iter().map(|c| q(&c.name.to_lowercase())).collect();
    if cols.iter().collect::<std::collections::HashSet<_>>().len() != cols.len() {
        bail!("{} has columns that differ only by case", t.full());
    }
    Ok(Target { sql: format!("{}.{}", q(&cfg.schema), q(&name)), key: t.key.iter().map(|k| cols[*k].clone()).collect(), cols })
}

/// Create the target, or bring it from the definition it has to the one we need.
fn evolve(tx: &mut impl GenericClient, cfg: &Config, name: &str, defs: &mut Defs, t: &Arc<Table>) -> Result<()> {
    let to = target(cfg, t)?;
    let add_key = format!("add primary key ({})", to.key.join(","));
    match defs.get(&t.full()).cloned() {
        Some((o, false)) if o.same_shape(t) => return Ok(()),
        Some((o, false)) => {
            let from = target(cfg, &o)?;
            let mut alter = vec![];
            for (i, (c, was)) in t.columns.iter().zip(t.mapping(&o)).enumerate() {
                match was {
                    // A column dropped earlier may still be here with its old values; start it afresh.
                    None => alter.push(format!("drop column if exists {0}, add column {0} {1}", to.cols[i], pg_type(&c.ty))),
                    Some(j) => {
                        if o.columns[j].name != c.name {
                            tx.batch_execute(&format!("alter table {0} drop column if exists {2}; alter table {0} rename column {1} to {2}", to.sql, from.cols[j], to.cols[i]))?;
                        }
                        if pg_type(&o.columns[j].ty) != pg_type(&c.ty) {
                            alter.push(format!("alter column {0} type {1} using {0}::text::{1}", to.cols[i], pg_type(&c.ty)));
                        }
                    }
                }
            }
            if !t.same_key(&o) {
                let k: Option<String> = tx.query_opt("select conname::text from pg_constraint where conrelid=$1::text::regclass and contype='p'", &[&to.sql])?.map(|r| r.get(0));
                alter.extend(k.map(|k| format!("drop constraint {}", q(&k))));
                if o.row_id && !t.row_id {
                    alter.push(format!("drop column if exists {}", q(&crate::schema::ROW_ID.to_lowercase())));
                }
                alter.push(add_key);
            }
            if !alter.is_empty() {
                tx.batch_execute(&format!("alter table {} {}", to.sql, alter.join(", ")))?;
            }
        }
        was => {
            tx.batch_execute(&format!("create schema if not exists {}", q(&cfg.schema)))?;
            let exists: bool = tx.query_one("select to_regclass($1) is not null", &[&to.sql])?.get(0);
            if exists {
                if was.is_none() && !cfg.replace_existing {
                    bail!("{} already exists and was not created by this agent; rename it, or set replace_existing = true to replace its contents", to.sql);
                }
                tx.batch_execute(&format!("drop table {}", to.sql))?;
            }
            let c: Vec<_> = to.cols.iter().zip(&t.columns).map(|(n, c)| format!("{n} {}", pg_type(&c.ty))).collect();
            tx.batch_execute(&format!("create table {} ({}, primary key ({}))", to.sql, c.join(","), to.key.join(",")))?;
        }
    }
    tx.execute("insert into _derbycdc.tables values($1,$2,$3) on conflict(name,source) do update set def=excluded.def, dropped=false", &[&name, &t.full(), &serde_json::to_string(&**t)?])?;
    defs.insert(t.full(), (t.clone(), false));
    Ok(())
}

/// Final state per key within a batch: `None` means deleted.
type Pending = BTreeMap<Vec<u8>, Option<Img>>;

fn flush(tx: &mut Transaction, cfg: &Config, t: &Table, p: Pending) -> Result<()> {
    let to = target(cfg, t)?;
    let ty: Vec<_> = t.columns.iter().map(|c| pg_type(&c.ty)).collect();
    let (gone, live): (Vec<_>, Vec<_>) = p.into_iter().partition(|(_, v)| v.is_none());
    let decode = |i: usize, d: Option<&[u8]>| -> Result<Option<String>> { Ok(text(&t.columns[i].ty.decode(d).with_context(|| format!("{}.{}", t.full(), t.columns[i].name))?)) };
    for part in gone.chunks(10_000) {
        let mut a: Vec<Vec<Option<String>>> = vec![vec![]; t.key.len()];
        for (k, _) in part {
            for ((i, d), a) in t.key.iter().zip(cols(k)).zip(&mut a) {
                a.push(decode(*i, d)?);
            }
        }
        let list = |f: &dyn Fn(usize, usize) -> String, sep: &str| t.key.iter().enumerate().map(|(n, k)| f(n, *k)).collect::<Vec<_>>().join(sep);
        let sql = format!("delete from {} t using unnest({}) as u({}) where {}", to.sql, list(&|n, _| format!("${}::text[]", n + 1), ","), list(&|n, _| format!("c{n}"), ","), list(&|n, k| format!("t.{}=u.c{n}::{}", to.cols[k], ty[k]), " and "));
        let args: Vec<&(dyn postgres::types::ToSql + Sync)> = a.iter().map(|v| v as _).collect();
        tx.execute(&sql, &args)?;
    }
    let set: Vec<_> = to.cols.iter().filter(|c| !to.key.contains(c)).map(|c| format!("{c}=excluded.{c}")).collect();
    let n = to.cols.len();
    let seq = |f: &dyn Fn(usize) -> String| (0..n).map(f).collect::<Vec<_>>().join(",");
    let sql = format!("insert into {} ({}) select {} from unnest({}) as u({}) on conflict ({}) do {}", to.sql, to.cols.join(","), seq(&|i| format!("c{i}::{}", ty[i])), seq(&|i| format!("${}::text[]", i + 1)), seq(&|i| format!("c{i}")), to.key.join(","), if set.is_empty() { "nothing".into() } else { format!("update set {}", set.join(",")) });
    let mut it = live.into_iter().peekable();
    while it.peek().is_some() {
        let (mut a, mut bytes, mut rows): (Vec<Vec<Option<String>>>, usize, usize) = (vec![vec![]; n], 0, 0);
        while let Some((_, Some(img))) = it.next_if(|_| rows < 10_000 && bytes < 16 << 20) {
            for (i, d) in cols(&img).enumerate() {
                a[i].push(decode(i, d)?);
            }
            bytes += img.len();
            rows += 1;
        }
        let args: Vec<&(dyn postgres::types::ToSql + Sync)> = a.iter().map(|v| v as _).collect();
        tx.execute(&sql, &args)?;
    }
    Ok(())
}

/// Write what is pending for a table, before its definition changes.
fn settle(tx: &mut Transaction, cfg: &Config, work: &mut Vec<(Arc<Table>, Pending)>, t: &Table) -> Result<()> {
    if let Some(i) = work.iter().position(|w| w.0.full() == t.full()) {
        let (t, p) = work.remove(i);
        flush(tx, cfg, &t, p)?;
    }
    Ok(())
}

impl Pg {
    fn end_copy(&mut self) -> Result<()> {
        if let Some(c) = self.copy.take() {
            if !c.buf.is_empty() {
                let t = target(&self.cfg, &c.table)?;
                let mut w = self.c.copy_in(&format!("copy {} ({}) from stdin", t.sql, t.cols.join(",")))?;
                w.write_all(c.buf.as_bytes())?;
                w.finish()?;
            }
        }
        Ok(())
    }
}
fn wrap<T>(r: Result<T>) -> Result<T> {
    r.map_err(|e| anyhow!("{}", detail(&e)))
}

impl Sink for Pg {
    fn position(&mut self) -> Result<At> {
        Ok(self.c.query_opt("select pos from _derbycdc.position where name=$1", &[&self.name])?.map_or(At::Nothing, |r| At::Pos(r.get::<_, i64>(0) as u64)))
    }
    fn snapshot_begin(&mut self) -> Result<()> {
        // One transaction: readers keep seeing the previous contents until the new snapshot is complete.
        Ok(self.c.batch_execute("begin")?)
    }
    fn snapshot_table(&mut self, t: &Arc<Table>) -> Result<()> {
        self.end_copy()?;
        wrap(evolve(&mut self.c, &self.cfg, &self.name, &mut self.defs, t))?;
        self.c.batch_execute(&format!("truncate {}", target(&self.cfg, t)?.sql))?;
        self.copy = Some(Copy { table: t.clone(), buf: String::new() });
        Ok(())
    }
    fn snapshot_row(&mut self, t: &Arc<Table>, _: u64, img: Img) -> Result<()> {
        let b = &mut self.copy.as_mut().unwrap().buf;
        for (i, (c, d)) in t.columns.iter().zip(cols(&img)).enumerate() {
            if i > 0 {
                b.push('\t');
            }
            match text(&c.ty.decode(d)?) {
                None => b.push_str("\\N"),
                Some(s) => {
                    for ch in s.chars() {
                        match ch {
                            '\\' => b.push_str("\\\\"),
                            '\n' => b.push_str("\\n"),
                            '\r' => b.push_str("\\r"),
                            '\t' => b.push_str("\\t"),
                            c => b.push(c),
                        }
                    }
                }
            }
        }
        b.push('\n');
        if b.len() > 8 << 20 {
            wrap(self.end_copy())?;
            self.copy = Some(Copy { table: t.clone(), buf: String::new() });
        }
        Ok(())
    }
    fn snapshot_end(&mut self, pos: u64) -> Result<()> {
        wrap(self.end_copy())?;
        self.c.execute("insert into _derbycdc.position values($1,$2) on conflict(name) do update set pos=excluded.pos", &[&self.name, &(pos as i64)])?;
        Ok(self.c.batch_execute("commit")?)
    }
    fn apply(&mut self, changes: Vec<Change>, pos: u64) -> Result<()> {
        let mut tx = self.c.transaction()?;
        let mut work: Vec<(Arc<Table>, Pending)> = vec![];
        let mut defs = self.defs.clone();
        let r = (|| -> Result<()> {
            for c in changes {
                let r = match c {
                    Change::Row(r) => r,
                    Change::Schema(t) => {
                        settle(&mut tx, &self.cfg, &mut work, &t)?;
                        evolve(&mut tx, &self.cfg, &self.name, &mut defs, &t)?;
                        continue;
                    }
                    Change::Drop(t) => {
                        settle(&mut tx, &self.cfg, &mut work, &t)?;
                        if let Some(d) = defs.get_mut(&t.full()) {
                            d.1 = true;
                            tx.execute("update _derbycdc.tables set dropped=true where name=$1 and source=$2", &[&self.name, &t.full()])?;
                        }
                        continue;
                    }
                };
                let i = match work.iter().position(|(t, _)| t.full() == r.table.full()) {
                    Some(i) if work[i].0.id == r.table.id => i,
                    _ => {
                        settle(&mut tx, &self.cfg, &mut work, &r.table)?;
                        evolve(&mut tx, &self.cfg, &self.name, &mut defs, &r.table)?;
                        work.push((r.table.clone(), Pending::new()));
                        work.len() - 1
                    }
                };
                let p = &mut work[i].1;
                match (r.op, r.before, r.after) {
                    (Op::Delete, Some(b), _) => p.insert(key_of(&r.table, &b), None),
                    (_, _, Some(a)) => p.insert(key_of(&r.table, &a), Some(a)),
                    _ => bail!("row change without an image"),
                };
            }
            for (t, p) in work {
                flush(&mut tx, &self.cfg, &t, p)?;
            }
            tx.execute("update _derbycdc.position set pos=$2 where name=$1", &[&self.name, &(pos as i64)])?;
            Ok(())
        })();
        wrap(r)?;
        tx.commit()?;
        self.defs = defs;
        Ok(())
    }
}
