//! Kafka without Kafka Connect: Debezium-shaped JSON (schemas.enable=false), one topic per table, keyed by primary key.
use super::{At, Change, Sink};
use crate::hub::Row;
use crate::journal::Op;
use crate::schema::{cols, Img, Table};
use crate::types::json_str;
use anyhow::{bail, Context, Result};
use rskafka::client::partition::{Compression, PartitionClient, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder};
use rskafka::record::Record;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::sync::Arc;

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub name: Option<String>,
    pub brokers: Vec<String>,
    /// Topics are `<prefix>.<SCHEMA>.<TABLE>`.
    pub topic_prefix: String,
    #[serde(default = "one")]
    pub partitions: i32,
    #[serde(default = "one16")]
    pub replication: i16,
    #[serde(default)]
    pub tables: Vec<String>,
    /// Largest row the topics accept (their `max.message.bytes`).
    #[serde(default = "million")]
    pub max_message_bytes: usize,
    /// Send larger rows with their biggest values replaced by Debezium's placeholder, instead of stopping.
    #[serde(default)]
    pub truncate_oversized: bool,
}
fn million() -> usize {
    1_000_000
}
/// What Debezium connectors send for a value that is not available.
const UNAVAILABLE: &str = "__debezium_unavailable_value";
fn one() -> i32 {
    1
}
fn one16() -> i16 {
    1
}

pub struct Kafka {
    cfg: Config,
    rt: tokio::runtime::Runtime,
    client: Client,
    topics: HashMap<String, Vec<Arc<PartitionClient>>>,
    /// (topic, partition) -> records waiting to be sent, in order
    buf: BTreeMap<(String, usize), Vec<Record>>,
    bytes: usize,
}

/// Kafka's default partitioner hash, so partitions match what the Java clients would pick.
fn murmur2(d: &[u8]) -> i32 {
    const M: u32 = 0x5bd1e995;
    let mut h = 0x9747b28cu32 ^ d.len() as u32;
    let mut c = d.chunks_exact(4);
    for k in &mut c {
        let mut k = u32::from_le_bytes(k.try_into().unwrap()).wrapping_mul(M);
        k = (k ^ k >> 24).wrapping_mul(M);
        h = h.wrapping_mul(M) ^ k;
    }
    let r = c.remainder();
    if !r.is_empty() {
        r.iter().enumerate().for_each(|(i, b)| h ^= (*b as u32) << (8 * i));
        h = h.wrapping_mul(M);
    }
    h = (h ^ h >> 13).wrapping_mul(M);
    (h ^ h >> 15) as i32
}

fn object(t: &Table, img: Option<&[u8]>, key_only: bool, largest: usize, o: &mut String) -> Result<()> {
    let Some(img) = img else {
        o.push_str("null");
        return Ok(());
    };
    o.push('{');
    let mut first = true;
    for (i, (c, d)) in t.columns.iter().zip(cols(img)).enumerate() {
        if key_only && !t.key.contains(&i) {
            continue;
        }
        if !std::mem::take(&mut first) {
            o.push(',');
        }
        json_str(&c.name, o);
        o.push(':');
        if d.is_some_and(|d| d.len() > largest) && !t.key.contains(&i) {
            json_str(UNAVAILABLE, o);
        } else {
            c.ty.decode(d)?.json(o);
        }
    }
    o.push('}');
    Ok(())
}

impl Kafka {
    pub fn new(cfg: Config) -> Result<Kafka> {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        let client = rt.block_on(async { tokio::time::timeout(std::time::Duration::from_secs(20), ClientBuilder::new(cfg.brokers.clone()).client_id("derbycdc").build()).await }).context("timed out connecting to Kafka")??;
        Ok(Kafka { cfg, rt, client, topics: HashMap::new(), buf: BTreeMap::new(), bytes: 0 })
    }
    fn topic(&mut self, name: &str) -> Result<usize> {
        if let Some(p) = self.topics.get(name) {
            return Ok(p.len());
        }
        let parts = self.rt.block_on(async {
            let find = || async { Ok::<_, anyhow::Error>(self.client.list_topics().await?.into_iter().find(|t| t.name == name)) };
            let mut t = find().await?;
            if t.is_none() {
                if let Err(e) = self.client.controller_client()?.create_topic(name, self.cfg.partitions, self.cfg.replication, 10_000).await {
                    if !e.to_string().contains("AlreadyExists") {
                        return Err(e).with_context(|| format!("creating topic {name}"));
                    }
                }
                for _ in 0..50 {
                    t = find().await?;
                    if t.is_some() {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            }
            let t = t.with_context(|| format!("topic {name} did not appear"))?;
            let mut v = vec![];
            for p in t.partitions {
                v.push(Arc::new(self.client.partition_client(name, p, UnknownTopicHandling::Retry).await?));
            }
            Ok(v)
        })?;
        let n = parts.len();
        self.topics.insert(name.into(), parts);
        Ok(n)
    }
    fn send(&mut self, r: &Row, snapshot: bool) -> Result<()> {
        let t = &r.table;
        let topic = format!("{}.{}.{}", self.cfg.topic_prefix, t.schema, t.name).chars().map(|c| if c.is_ascii_alphanumeric() || "._-".contains(c) { c } else { '_' }).collect::<String>();
        let n = self.topic(&topic)?;
        let mut key = String::new();
        object(t, r.after.as_deref().or(r.before.as_deref()), true, usize::MAX, &mut key)?;
        let part = (murmur2(key.as_bytes()) & 0x7fffffff) as usize % n;
        let mut v = String::with_capacity(512);
        let mut largest = usize::MAX;
        loop {
            v.clear();
            v.push_str("{\"before\":");
            object(t, r.before.as_deref(), false, largest, &mut v)?;
            v.push_str(",\"after\":");
            object(t, r.after.as_deref(), false, largest, &mut v)?;
            write!(v, ",\"source\":{{\"version\":\"{}\",\"connector\":\"derby\",\"name\":", env!("CARGO_PKG_VERSION"))?;
            json_str(&self.cfg.topic_prefix, &mut v);
            write!(v, ",\"ts_ms\":{},\"snapshot\":\"{snapshot}\",\"schema\":", r.ts)?;
            json_str(&t.schema, &mut v);
            v.push_str(",\"table\":");
            json_str(&t.name, &mut v);
            write!(v, ",\"lsn\":{},\"txId\":{},\"pos\":{}}},\"op\":\"{}\",\"ts_ms\":{}}}", r.lsn, r.xid, r.pos, r.op.code(), r.ts)?;
            // Kafka counts the key and about 100 bytes of batch framing too.
            let size = v.len() + key.len() + 100;
            if size <= self.cfg.max_message_bytes {
                break;
            }
            if !self.cfg.truncate_oversized || largest < 64 {
                bail!("a row of {} with key {key} takes {size} bytes, over max_message_bytes = {}. Raise max.message.bytes on the topic and max_message_bytes here, or set truncate_oversized = true", t.full(), self.cfg.max_message_bytes);
            }
            largest = if largest == usize::MAX { self.cfg.max_message_bytes / 4 } else { largest / 4 };
        }
        self.bytes += v.len() + key.len();
        // Time of sending, never of the change: Kafka deletes records by this timestamp once they pass the topic's retention.
        let now = chrono::Utc::now();
        let rec = |value| Record { key: Some(key.clone().into_bytes()), value, headers: Default::default(), timestamp: now };
        let b = self.buf.entry((topic, part)).or_default();
        b.push(rec(Some(v.into_bytes())));
        if r.op == Op::Delete {
            b.push(rec(None)); // tombstone, so compacted topics forget the key
        }
        if self.bytes > 8 << 20 {
            self.flush()?;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        self.bytes = 0;
        for ((topic, p), recs) in std::mem::take(&mut self.buf) {
            let c = self.topics[&topic][p].clone();
            // Brokers accept about 1 MB per batch by default; one in flight at a time keeps each key in order.
            let (mut part, mut size) = (vec![], 0);
            let mut it = recs.into_iter().peekable();
            while let Some(r) = it.next() {
                size += r.approximate_size() + 32;
                part.push(r);
                if it.peek().is_none_or(|x| size + x.approximate_size() > self.cfg.max_message_bytes.min(900_000)) {
                    self.rt.block_on(c.produce(std::mem::take(&mut part), Compression::NoCompression)).with_context(|| format!("producing to {topic}"))?;
                    size = 0;
                }
            }
        }
        Ok(())
    }
}

impl Sink for Kafka {
    fn position(&mut self) -> Result<At> {
        Ok(At::Unknown)
    }
    fn snapshot_begin(&mut self) -> Result<()> {
        Ok(())
    }
    fn snapshot_table(&mut self, _: &Arc<Table>) -> Result<()> {
        Ok(())
    }
    fn snapshot_row(&mut self, t: &Arc<Table>, pos: u64, img: Img) -> Result<()> {
        self.send(&Row { pos, table: t.clone(), op: Op::Read, lsn: 0, xid: 0, ts: chrono::Utc::now().timestamp_millis() as u64, before: None, after: Some(img) }, true)
    }
    fn snapshot_end(&mut self, _: u64) -> Result<()> {
        self.flush()
    }
    fn apply(&mut self, changes: Vec<Change>, _: u64) -> Result<()> {
        for c in &changes {
            if let Change::Row(r) = c {
                self.send(r, false)?;
            }
        }
        self.flush()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn murmur2_matches_java() {
        // Vectors from Kafka's own UtilsTest.
        for (s, h) in [("21", -973932308), ("foobar", -790332482), ("a-little-bit-long-string", -985981536), ("a-little-bit-longer-string", -1486304829), ("lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971), ("abc", 479470107)] {
            assert_eq!(super::murmur2(s.as_bytes()), h, "{s}");
        }
    }
}
