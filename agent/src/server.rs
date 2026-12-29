//! Small HTTP/1.1 server: newline-delimited JSON that Debezium, PeerDB or curl can read.
use crate::hub::{Feed, Hub, Msg};
use crate::schema::{cols, Table};
use crate::types::json_str;
use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub listen: String,
    /// Required as `Authorization: Bearer <token>` when set.
    #[serde(default)]
    pub token: Option<String>,
}

pub fn start(cfg: ServerConfig, hub: Arc<Hub>) -> Result<()> {
    let l = TcpListener::bind(&cfg.listen).with_context(|| format!("cannot listen on {}", cfg.listen))?;
    if cfg.token.is_none() && !l.local_addr()?.ip().is_loopback() {
        bail!("[server] listens on {}, which other machines can reach: set a token", cfg.listen);
    }
    crate::log(&format!("serving on http://{}", l.local_addr()?));
    let token = Arc::new(cfg.token);
    std::thread::spawn(move || {
        for c in l.incoming().flatten() {
            let (hub, token) = (hub.clone(), token.clone());
            std::thread::spawn(move || {
                let _ = c.set_nodelay(true);
                let _ = c.set_write_timeout(Some(Duration::from_secs(300)));
                let _ = serve(c, &hub, token.as_deref()); // errors here mean the client went away
            });
        }
    });
    Ok(())
}

fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |x, (p, q)| x | (p ^ q)) == 0
}

fn serve(c: TcpStream, hub: &Arc<Hub>, token: Option<&str>) -> Result<()> {
    c.set_read_timeout(Some(Duration::from_secs(60)))?;
    let mut r = BufReader::new(c.try_clone()?);
    let mut out = c;
    loop {
        let mut line = String::new();
        if std::io::Read::take(&mut r, 16384).read_line(&mut line)? == 0 {
            return Ok(());
        }
        let mut w = line.split_whitespace();
        let (method, target) = (w.next().unwrap_or("").to_owned(), w.next().unwrap_or("").to_owned());
        let (mut auth, mut body) = (None, 0u64);
        for n in 0.. {
            let mut h = String::new();
            if std::io::Read::take(&mut r, 16384).read_line(&mut h)? == 0 || n > 100 {
                return Ok(());
            }
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                if k.eq_ignore_ascii_case("authorization") {
                    auth = v.trim().strip_prefix("Bearer ").map(str::to_owned);
                } else if k.eq_ignore_ascii_case("content-length") {
                    body = v.trim().parse().unwrap_or(0);
                }
            }
        }
        std::io::copy(&mut std::io::Read::take(&mut r, body.min(1 << 20)), &mut std::io::sink())?;
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let q: HashMap<String, String> = query.split('&').filter_map(|p| p.split_once('=')).map(|(k, v)| (unescape(k), unescape(v))).collect();
        if path != "/health" && token.is_some_and(|t| !auth.as_deref().is_some_and(|a| same(a, t))) {
            reply(&mut out, 401, "{\"error\":\"missing or wrong token\"}")?;
            continue;
        }
        match (method.as_str(), path) {
            ("GET", "/v1/stream") => return stream(&mut out, hub, &q),
            _ => {
                let (code, b) = simple(hub, &method, path, &q).unwrap_or_else(|e| (500, serde_json::json!({"error": format!("{e:#}")}).to_string()));
                reply(&mut out, code, &b)?;
            }
        }
    }
}

fn unescape(s: &str) -> String {
    let (b, mut o, mut i) = (s.as_bytes(), vec![], 0);
    while i < b.len() {
        match b[i] {
            b'%' => match s.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok()) {
                Some(v) => {
                    o.push(v);
                    i += 2;
                }
                None => o.push(b'%'),
            },
            b'+' => o.push(b' '),
            c => o.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&o).into_owned()
}

fn reply(o: &mut TcpStream, code: u16, body: &str) -> Result<()> {
    let why = match code {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        410 => "Gone",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    };
    let kind = if body.starts_with(['{', '[']) { "application/json" } else { "text/plain; version=0.0.4" };
    Ok(o.write_all(format!("HTTP/1.1 {code} {why}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes())?)
}

const NOT_READY: &str = "{\"error\":\"still taking the first image\"}";

fn simple(hub: &Arc<Hub>, method: &str, path: &str, q: &HashMap<String, String>) -> Result<(u16, String)> {
    let st = hub.status.lock().unwrap().clone();
    Ok(match (method, path) {
        ("GET", "/health") => (if st.ready { 200 } else { 503 }, format!("{{\"ready\":{}}}", st.ready)),
        ("GET", "/v1/status") => {
            let mut v = serde_json::to_value(&st)?;
            v["journal"] = serde_json::json!({"start": hub.journal.start(), "end": hub.journal.end()});
            v["version"] = env!("CARGO_PKG_VERSION").into();
            v["consumers"] = serde_json::to_value(hub.slots.all())?;
            (200, v.to_string())
        }
        // An empty list would tell a connector that there is nothing to copy.
        ("GET", "/v1/tables") if !st.ready => (503, NOT_READY.into()),
        ("GET", "/v1/tables") => {
            let t: Vec<crate::hub::Tracked> = hub.store.read()?.meta("tables")?.unwrap_or_default();
            (200, serde_json::to_string(&t.iter().map(|t| &t.table).collect::<Vec<_>>())?)
        }
        ("POST", "/v1/ack") => match (q.get("slot"), q.get("pos").and_then(|p| p.parse::<u64>().ok())) {
            (Some(s), Some(p)) if p <= hub.journal.end() => {
                hub.slots.ack(s, p)?;
                (200, "{}".into())
            }
            _ => (400, "{\"error\":\"need slot and a pos that has been streamed\"}".into()),
        },
        ("DELETE", "/v1/slot") => match q.get("slot") {
            Some(s) => (200, format!("{{\"dropped\":{}}}", hub.slots.drop(s)?)),
            None => (400, "{\"error\":\"need slot\"}".into()),
        },
        ("GET", "/metrics") => {
            let mut o = String::new();
            let end = hub.journal.end();
            write!(o, "derbycdc_ready {}\nderbycdc_caught_up {}\nderbycdc_transactions_total {}\nderbycdc_rows_total {}\nderbycdc_open_transactions {}\nderbycdc_reimages_total {}\nderbycdc_last_change_timestamp_ms {}\nderbycdc_journal_bytes {}\n", st.ready as u8, st.caught_up as u8, st.transactions, st.rows, st.open_transactions, st.reimages, st.last_change_ms, hub.journal.bytes())?;
            for (n, p) in hub.slots.all() {
                writeln!(o, "derbycdc_consumer_lag_bytes{{consumer=\"{}\"}} {}", n.replace(['"', '\\', '\n'], "_"), end.saturating_sub(p))?;
            }
            (200, o)
        }
        _ => (404, "{\"error\":\"no such endpoint\"}".into()),
    })
}

struct Chunks<'a> {
    o: &'a mut TcpStream,
    b: String,
}
impl Chunks<'_> {
    fn flush(&mut self) -> Result<()> {
        if !self.b.is_empty() {
            self.o.write_all(format!("{:x}\r\n", self.b.len()).as_bytes())?;
            self.b.push_str("\r\n");
            self.o.write_all(self.b.as_bytes())?;
            self.b.clear();
        }
        Ok(())
    }
    fn line(&mut self) -> Result<()> {
        self.b.push('\n');
        if self.b.len() > 1 << 16 {
            self.flush()?;
        }
        Ok(())
    }
}

/// Column values as a JSON array, in table order.
pub fn values(t: &Table, img: Option<&[u8]>, o: &mut String) -> Result<()> {
    let Some(img) = img else {
        o.push_str("null");
        return Ok(());
    };
    o.push('[');
    for (i, (c, d)) in t.columns.iter().zip(cols(img)).enumerate() {
        if i > 0 {
            o.push(',');
        }
        c.ty.decode(d).with_context(|| format!("{}.{}", t.full(), c.name))?.json(o);
    }
    o.push(']');
    Ok(())
}
pub fn table_line(t: &Table, o: &mut String) -> Result<()> {
    write!(o, "{{\"k\":\"table\",\"table\":{}}}", serde_json::to_string(t)?)?;
    Ok(())
}
pub fn row_line(r: &crate::hub::Row, o: &mut String) -> Result<()> {
    write!(o, "{{\"k\":\"row\",\"t\":{},\"op\":\"{}\",\"pos\":{},\"lsn\":{},\"xid\":{},\"ts\":{},\"b\":", r.table.id, r.op.code(), r.pos, r.lsn, r.xid, r.ts)?;
    values(&r.table, r.before.as_deref(), o)?;
    o.push_str(",\"a\":");
    values(&r.table, r.after.as_deref(), o)?;
    o.push('}');
    Ok(())
}

/// `slot` names the consumer. `from` resumes; without it the slot's position is used, or a snapshot is sent first.
/// `follow=false` ends the response once caught up; `snapshot=never` starts at the current end instead.
fn stream(o: &mut TcpStream, hub: &Arc<Hub>, q: &HashMap<String, String>) -> Result<()> {
    if !hub.status.lock().unwrap().ready {
        return reply(o, 503, NOT_READY);
    }
    let want: Vec<String> = q.get("tables").map(|t| t.split(',').filter(|s| !s.is_empty()).map(str::to_owned).collect()).unwrap_or_default();
    let slot = q.get("slot");
    let from = match q.get("from") {
        Some(f) => match f.parse::<u64>() {
            Ok(p) => Some(p),
            Err(_) => return reply(o, 400, "{\"error\":\"from is not a position\"}"),
        },
        None if q.get("snapshot").is_some_and(|s| s == "always") => None,
        None if q.get("snapshot").is_some_and(|s| s == "never") => Some(hub.journal.end()),
        None => slot.and_then(|s| hub.slots.get(s)),
    };
    let feed = match from {
        Some(p) => match Feed::resume(hub, p, want.clone())? {
            Some(f) => Some(f),
            None => return reply(o, 410, "{\"error\":\"position is no longer available; take a new snapshot\"}"),
        },
        None => None,
    };
    // Either way the journal is kept from here on.
    let earlier = match (slot, from) {
        (Some(s), Some(p)) => hub.slots.ack(s, p).map(|_| None)?,
        (Some(s), None) => hub.slots.hold(s, hub.journal.end())?.filter(|p| *p >= hub.journal.start()),
        (None, _) => None,
    };
    o.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")?;
    let mut c = Chunks { o, b: String::with_capacity(1 << 17) };
    let r = body(&mut c, hub, feed, earlier, want, q.get("follow").is_none_or(|f| f != "false"));
    if let Err(e) = &r {
        // Tell the client why, in band; a clean end without this line would look like success.
        c.b.push_str("{\"k\":\"error\",\"error\":");
        json_str(&format!("{e:#}"), &mut c.b);
        c.b.push_str("}\n");
    }
    c.flush()?;
    c.o.write_all(b"0\r\n\r\n")?;
    r
}

fn body(c: &mut Chunks, hub: &Arc<Hub>, feed: Option<Feed>, earlier: Option<u64>, want: Vec<String>, follow: bool) -> Result<()> {
    let mut sent: std::collections::HashSet<u32> = Default::default();
    let mut feed = match feed {
        Some(f) => f,
        None => {
            let f = Feed::snapshot(hub, want, |pos, t, img| {
                match img {
                    None => {
                        sent.insert(t.id);
                        table_line(t, &mut c.b)?;
                    }
                    Some(i) => {
                        write!(c.b, "{{\"k\":\"row\",\"t\":{},\"op\":\"r\",\"pos\":{pos},\"lsn\":0,\"xid\":0,\"ts\":0,\"b\":null,\"a\":", t.id)?;
                        values(t, Some(&i), &mut c.b)?;
                        c.b.push('}');
                    }
                }
                c.line()
            })?;
            write!(c.b, "{{\"k\":\"snapshot_end\",\"pos\":{},\"from\":{}}}", f.pos(), earlier.unwrap_or(f.pos()))?;
            c.line()?;
            c.flush()?;
            f
        }
    };
    loop {
        match feed.next(Duration::from_millis(if follow { 1000 } else { 0 }))? {
            Msg::Row(r) => {
                if sent.insert(r.table.id) {
                    table_line(&r.table, &mut c.b)?;
                    c.line()?;
                }
                row_line(&r, &mut c.b)?;
                c.line()?;
            }
            Msg::Schema(t) => {
                sent.insert(t.id);
                table_line(&t, &mut c.b)?;
                c.line()?;
            }
            Msg::Drop(t) => {
                write!(c.b, "{{\"k\":\"drop\",\"table\":{}}}", serde_json::to_string(&*t)?)?;
                c.line()?;
            }
            Msg::Commit { pos, lsn, xid, ts } => {
                write!(c.b, "{{\"k\":\"commit\",\"pos\":{pos},\"lsn\":{lsn},\"xid\":{xid},\"ts\":{ts}}}")?;
                c.line()?;
                if pos >= hub.journal.end() {
                    c.flush()?;
                }
            }
            Msg::Idle => {
                write!(c.b, "{{\"k\":\"idle\",\"pos\":{}}}", feed.pos())?;
                c.line()?;
                c.flush()?;
                if !follow {
                    return Ok(());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn query_unescape() {
        assert_eq!(super::unescape("APP.%C3%89T%C3%89+x%2"), "APP.ÉTÉ x%2");
    }
}
