//! Agreed columns over HTTPS to a central gateway that collects many sites. Nothing outside `columns` leaves the machine.
use super::{At, Change, Sink};
use crate::journal::Op;
use crate::schema::{cols, Img, Table};
use crate::types::{json_str, Val};
use anyhow::{anyhow, bail, Context, Result};
use ring::hmac;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// https://gateway.example
    pub url: String,
    /// Identifies the site; the gateway issues it.
    pub token: String,
    /// PEM file, when the gateway's certificate comes from a private authority.
    #[serde(default)]
    pub ca_file: Option<String>,
    /// Permit plain http to a host other than this one. For trials only.
    #[serde(default)]
    pub allow_http: bool,
    /// "SCHEMA.TABLE" = ["COLUMN", "hash(COLUMN)", ...]: everything that may be sent.
    pub columns: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
struct Position {
    pos: Option<u64>,
    /// What the site had agreed to send when the gateway's copy was made.
    contract: Option<BTreeMap<String, Vec<String>>>,
    /// Table to `shape`, as last sent.
    shapes: HashMap<String, String>,
}

const PART: usize = 1 << 20;
const HEARTBEAT: Duration = Duration::from_secs(60);

pub struct Gateway {
    cfg: Config,
    terms: HashMap<String, Arc<Terms>>,
    http: ureq::Agent,
    /// Tells the gateway when a second computer uses the same token.
    instance: String,
    pos: u64,
    shapes: HashMap<String, String>,
    snapshot: String,
    buf: String,
    spoke: Instant,
}

/// Stands for a table of which nothing can be sent now.
const NOTHING: &str = "[[],[]]";

/// One entry of the agreement: `NAME`, or `hash(NAME)` to send a code in place of the value.
struct Col {
    name: String,
    hashed: bool,
}
impl Col {
    fn parse(s: &str) -> Col {
        match s.strip_prefix("hash(").and_then(|s| s.strip_suffix(')')) {
            Some(n) => Col { name: n.trim().to_owned(), hashed: true },
            None => Col { name: s.to_owned(), hashed: false },
        }
    }
}

/// What may be sent of one table.
struct Terms {
    cols: Vec<Col>,
    /// The site's token. The centre keeps only its hash, so it cannot try out values to undo a code.
    secret: Arc<hmac::Key>,
}
impl Terms {
    fn col(&self, t: &Table, i: usize) -> Option<&Col> {
        self.cols.iter().find(|c| c.name == t.columns[i].name)
    }
    /// The agreed columns this version of the table has, in table order.
    fn agreed(&self, t: &Table) -> Vec<usize> {
        (0..t.columns.len()).filter(|i| (t.row_id && t.key.contains(i)) || self.col(t, *i).is_some()).collect()
    }
    /// The key identifies a row centrally, so it is sent with every change. That must be a decision, not a surprise.
    fn blocked(&self, t: &Table) -> Option<String> {
        let k = t.key.iter().find(|k| !t.row_id && self.col(t, **k).is_none())?;
        Some(format!("{} is part of the primary key but not among the agreed columns; agree to send it, or hash({0}), or remove the table", t.columns[*k].name))
    }
    /// Changes exactly when rows sent earlier can no longer be combined with rows sent from now on.
    fn shape(&self, t: &Table) -> Result<String> {
        if self.blocked(t).is_some() {
            return Ok(NOTHING.into());
        }
        let c: Vec<_> = self.agreed(t).into_iter().map(|i| &t.columns[i]).collect();
        let k: Vec<_> = t.key.iter().map(|i| &t.columns[*i].name).collect();
        Ok(serde_json::to_string(&(c, k))?)
    }
    fn put(&self, t: &Table, i: usize, v: Val, o: &mut String) {
        match v {
            Val::Null => o.push_str("null"),
            v if self.col(t, i).is_some_and(|c| c.hashed) => {
                // Equal values give equal codes in every table of the site, whatever their types, so joins still work.
                let mut text = String::new();
                v.json(&mut text);
                let tag = hmac::sign(&self.secret, text.trim_matches('"').trim_end().as_bytes());
                o.push('"');
                tag.as_ref()[..16].iter().for_each(|b| write!(o, "{b:02x}").unwrap());
                o.push('"');
            }
            // Postgres cannot store NUL inside JSON.
            Val::Str(s) if s.contains('\0') => json_str(&s.replace('\0', ""), o),
            v => v.json(o),
        }
    }
    fn key(&self, t: &Table, img: &[u8]) -> Result<String> {
        let c: Vec<_> = cols(img).collect();
        let mut k = String::from("[");
        for (n, i) in t.key.iter().enumerate() {
            if n > 0 {
                k.push(',');
            }
            self.put(t, *i, t.columns[*i].ty.decode(c.get(*i).copied().flatten())?, &mut k);
        }
        k.push(']');
        Ok(k)
    }
    fn row(&self, t: &Table, img: &[u8]) -> Result<String> {
        let c: Vec<_> = cols(img).collect();
        let mut o = String::from("{");
        for i in self.agreed(t) {
            if o.len() > 1 {
                o.push(',');
            }
            json_str(&t.columns[i].name, &mut o);
            o.push(':');
            self.put(t, i, t.columns[i].ty.decode(c.get(i).copied().flatten()).with_context(|| format!("{}.{}", t.full(), t.columns[i].name))?, &mut o);
        }
        o.push('}');
        Ok(o)
    }
}

impl Gateway {
    pub fn new(cfg: Config, instance: String) -> Result<Gateway> {
        let host = cfg.url.split("://").nth(1).unwrap_or("").split(['/', ':']).next().unwrap_or("");
        if !cfg.url.starts_with("https://") && !cfg.allow_http && !["localhost", "127.0.0.1"].contains(&host) {
            bail!("the gateway url must start with https://");
        }
        let mut roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
        if let Some(f) = &cfg.ca_file {
            let pem = std::fs::read(f).with_context(|| format!("cannot read ca_file {f}"))?;
            use rustls::pki_types::{pem::PemObject, CertificateDer};
            for c in CertificateDer::pem_slice_iter(&pem) {
                roots.add(c.map_err(|e| anyhow!("{f}: {e:?}"))?)?;
            }
        }
        #[allow(deprecated)] // only for its lack of post-quantum key exchange
        let provider = rustls::crypto::ring::default_provider();
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider)).with_safe_default_protocol_versions()?.with_root_certificates(roots).with_no_client_auth();
        // The system's proxy settings apply, as many sites reach the internet through one.
        let http = ureq::AgentBuilder::new().try_proxy_from_env(true).tls_config(Arc::new(tls)).timeout_connect(Duration::from_secs(15)).timeout(Duration::from_secs(120)).build();
        let secret = Arc::new(hmac::Key::new(hmac::HMAC_SHA256, cfg.token.as_bytes()));
        let terms = cfg.columns.iter().map(|(t, c)| (t.clone(), Arc::new(Terms { cols: c.iter().map(|c| Col::parse(c)).collect(), secret: secret.clone() }))).collect();
        Ok(Gateway { cfg, terms, http, instance, pos: 0, shapes: HashMap::new(), snapshot: String::new(), buf: String::new(), spoke: Instant::now() })
    }
    /// One request. Lost connections and a busy gateway are retried for `patience`.
    fn call(&mut self, method: &str, path: &str, body: &str, patience: Duration) -> Result<String> {
        let mut z = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
        z.write_all(body.as_bytes())?;
        let z = z.finish()?;
        let (began, mut wait) = (Instant::now(), Duration::from_secs(1));
        loop {
            let q = self.http.request(method, &format!("{}{path}", self.cfg.url.trim_end_matches('/'))).set("authorization", &format!("Bearer {}", self.cfg.token)).set("x-instance", &self.instance);
            let r = if method == "GET" { q.call() } else { q.set("content-encoding", "gzip").set("content-type", "application/x-ndjson").send_bytes(&z) };
            let e = match r {
                Ok(r) => {
                    self.spoke = Instant::now();
                    return Ok(r.into_string()?);
                }
                Err(ureq::Error::Status(c, r)) => {
                    let e = anyhow!("the gateway answered {c}: {}", r.into_string().unwrap_or_default().trim());
                    if c < 500 && c != 429 {
                        return Err(e);
                    }
                    e
                }
                Err(ureq::Error::Transport(t)) => anyhow!("cannot reach the gateway: {t}"),
            };
            if began.elapsed() + wait > patience {
                return Err(e);
            }
            std::thread::sleep(wait);
            wait = (wait * 2).min(Duration::from_secs(30));
        }
    }
    fn terms(&self, t: &Table) -> Result<Arc<Terms>> {
        self.terms.get(&t.full()).cloned().with_context(|| format!("{} is followed but not in the agreement", t.full()))
    }
    /// A table that cannot be sent is reported and skipped, so that it does not hold up the others.
    fn announce(&mut self, t: &Table) -> Result<()> {
        let terms = self.terms(t)?;
        let (shape, problem) = (terms.shape(t)?, terms.blocked(t));
        if let Some(p) = &problem {
            crate::log(&format!("sink gateway: skipping {}: {p}", t.full()));
        }
        writeln!(self.buf, "{}", serde_json::json!({"table": t.full(), "shape": shape, "problem": problem}))?;
        self.shapes.insert(t.full(), shape);
        Ok(())
    }
    fn line(&mut self, t: &Table, op: &str, ts: u64, key: &str, row: Option<&str>) -> Result<()> {
        write!(self.buf, "{{\"t\":{},\"op\":\"{op}\",\"ts\":{ts},\"k\":{key}", serde_json::to_string(&t.full())?)?;
        if let Some(r) = row {
            write!(self.buf, ",\"r\":{r}")?;
        }
        self.buf.push_str("}\n");
        Ok(())
    }
    fn part(&mut self) -> Result<()> {
        let b = std::mem::take(&mut self.buf);
        if !b.is_empty() {
            // Starting the copy again is expensive, so sit out an ordinary outage.
            self.call("POST", &format!("/v1/snapshot/rows?id={}", self.snapshot), &b, Duration::from_secs(1800))?;
        }
        Ok(())
    }
}

impl Sink for Gateway {
    fn position(&mut self) -> Result<At> {
        self.buf.clear();
        let p: Position = serde_json::from_str(&self.call("GET", "/v1/position", "", Duration::ZERO)?).context("unexpected answer from the gateway")?;
        self.shapes = p.shapes;
        Ok(match p.pos {
            Some(n) if p.contract.as_ref() == Some(&self.cfg.columns) => {
                self.pos = n;
                At::Pos(n)
            }
            _ => At::Nothing,
        })
    }
    fn snapshot_begin(&mut self) -> Result<()> {
        self.shapes.clear();
        let body = serde_json::to_string(&self.cfg.columns)?;
        self.snapshot = self.call("POST", "/v1/snapshot/begin", &body, Duration::ZERO)?.trim().to_owned();
        Ok(())
    }
    fn snapshot_table(&mut self, t: &Arc<Table>) -> Result<()> {
        self.announce(t)
    }
    fn snapshot_row(&mut self, t: &Arc<Table>, _: u64, img: Img) -> Result<()> {
        let terms = self.terms(t)?;
        if terms.blocked(t).is_some() {
            return Ok(());
        }
        let (k, r) = (terms.key(t, &img)?, terms.row(t, &img)?);
        self.line(t, "r", 0, &k, Some(&r))?;
        if self.buf.len() > PART { self.part() } else { Ok(()) }
    }
    fn snapshot_end(&mut self, pos: u64) -> Result<()> {
        self.part()?;
        self.call("POST", &format!("/v1/snapshot/end?id={}&pos={pos}", self.snapshot), "", Duration::from_secs(1800))?;
        self.pos = pos;
        Ok(())
    }
    fn apply(&mut self, changes: Vec<Change>, pos: u64) -> Result<()> {
        for c in changes {
            let r = match c {
                Change::Row(r) => r,
                Change::Schema(t) => {
                    let s = self.terms(&t)?.shape(&t)?;
                    match self.shapes.get(&t.full()) {
                        None => self.announce(&t)?,
                        Some(old) if *old == s => {}
                        Some(_) if s == NOTHING => self.announce(&t)?, // what was sent is kept
                        Some(_) => {
                            self.call("POST", "/v1/reset", "", Duration::ZERO)?;
                            bail!("the agreed columns of {} changed; sending a fresh copy", t.full());
                        }
                    }
                    continue;
                }
                Change::Drop(t) => {
                    // What was sent is kept. If the table comes back, this shape forces a fresh copy.
                    writeln!(self.buf, "{}", serde_json::json!({"table": t.full(), "shape": NOTHING}))?;
                    self.shapes.insert(t.full(), NOTHING.into());
                    continue;
                }
            };
            let (t, terms) = (r.table.clone(), self.terms(&r.table)?);
            if terms.blocked(&t).is_some() {
                continue;
            }
            let side = |i: &Option<Img>| i.as_ref().map(|i| Ok::<_, anyhow::Error>((terms.key(&t, i)?, terms.row(&t, i)?))).transpose();
            let (b, a) = (side(&r.before)?, side(&r.after)?);
            if a.is_some() && a == b {
                continue; // only columns outside the agreement changed
            }
            match (&b, &a) {
                (Some((k, _)), None) => self.line(&t, "d", r.ts, k, None)?,
                (b, Some((k, v))) => {
                    if let Some((old, _)) = b.as_ref().filter(|b| b.0 != *k) {
                        self.line(&t, "d", r.ts, old, None)?;
                    }
                    self.line(&t, if matches!(r.op, Op::Create) { "c" } else { "u" }, r.ts, k, Some(v))?;
                }
                _ => bail!("row change without an image"),
            }
        }
        let b = std::mem::take(&mut self.buf);
        self.call("POST", &format!("/v1/changes?from={}&pos={pos}", self.pos), &b, Duration::ZERO)?;
        self.pos = pos;
        Ok(())
    }
    /// Lets the gateway tell a quiet site from one that is offline, and notices a gateway restored from a backup.
    fn idle(&mut self) -> Result<()> {
        if self.spoke.elapsed() > HEARTBEAT {
            let p: Position = serde_json::from_str(&self.call("GET", "/v1/position", "", Duration::ZERO)?)?;
            if p.pos != Some(self.pos) {
                bail!("the gateway is at {:?}, not {}; starting from there", p.pos, self.pos);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Column;
    use crate::types::Ty;
    fn terms(c: &[&str]) -> Terms {
        Terms { cols: c.iter().map(|c| Col::parse(c)).collect(), secret: Arc::new(hmac::Key::new(hmac::HMAC_SHA256, b"token")) }
    }
    fn table() -> Table {
        let c = |n: &str| Column { name: n.into(), ty: Ty::Varchar { length: 40 }, nullable: true };
        Table { id: 1, schema: "APP".into(), name: "SALE".into(), columns: vec![c("KEY_INVOICE"), c("CLIENT")], key: vec![0], row_id: false }
    }
    #[test]
    fn an_unlisted_key_blocks_only_until_it_is_agreed() {
        let t = table();
        assert!(terms(&["CLIENT"]).blocked(&t).unwrap().starts_with("KEY_INVOICE"));
        assert_eq!(terms(&["CLIENT"]).shape(&t).unwrap(), NOTHING);
        assert!(terms(&["KEY_INVOICE"]).blocked(&t).is_none());
        assert!(terms(&["hash(KEY_INVOICE)"]).blocked(&t).is_none());
    }
    #[test]
    fn codes_match_across_types_and_hide_the_value() {
        let (t, w) = (table(), terms(&["hash(KEY_INVOICE)", "CLIENT"]));
        let code = |v: Val| {
            let mut o = String::new();
            w.put(&t, 0, v, &mut o);
            o
        };
        assert_eq!(code(Val::Str("77".into())), code(Val::Int(77)));
        assert_eq!(code(Val::Str("77  ".into())), code(Val::Int(77)));
        assert_ne!(code(Val::Int(77)), code(Val::Int(78)));
        assert_eq!((code(Val::Int(77)).len(), code(Val::Null).as_str()), (34, "null"));
        assert!(!code(Val::Str("INV-77".into())).contains("77\""));
        let mut o = String::new();
        w.put(&t, 1, Val::Str("x".into()), &mut o);
        assert_eq!(o, "\"x\"");
    }
}
