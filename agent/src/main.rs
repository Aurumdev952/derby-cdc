#[cfg(target_env = "musl")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod cursor;
mod engine;
mod hub;
mod image;
mod journal;
mod record;
mod schema;
mod server;
mod sink;
mod space;
mod store;
mod sys;
mod types;
mod wal;

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    derby: engine::DerbyConfig,
    #[serde(default)]
    server: Option<server::ServerConfig>,
    #[serde(default, rename = "sink")]
    sinks: Vec<sink::SinkConfig>,
}

pub fn log(s: &str) {
    use std::io::Write;
    let _ = writeln!(std::io::stderr(), "{s}");
}

const USAGE: &str = "derbycdc - change data capture for Apache Derby

  derbycdc run <config.toml>       follow a database and serve or deliver its changes
  derbycdc embedded <config.toml>  the same, but stop when standard input closes, so it never outlives its parent
  derbycdc check <database dir>    report whether a database can be followed, and its tables
  derbycdc log <log dir> [file:offset]   print Derby log records, for diagnosis
  derbycdc version";

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let r = match a.iter().map(|s| s.as_str()).collect::<Vec<_>>()[..] {
        ["run", c] => run(c, false),
        ["embedded", c] => run(c, true),
        ["check", d] => check(d),
        ["log", d] => print_log(d, None),
        ["log", d, from] => print_log(d, Some(from)),
        ["version"] => {
            println!("{}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => {
            eprintln!("{USAGE}");
            std::process::exit(2)
        }
    };
    if let Err(e) = r {
        log(&format!("error: {e:#}"));
        std::process::exit(1);
    }
}

fn run(path: &str, embedded: bool) -> Result<()> {
    if embedded {
        std::thread::spawn(|| {
            let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
            log("the parent process ended; stopping");
            std::process::exit(0);
        });
    }
    let text = std::fs::read_to_string(path).with_context(|| format!("cannot read {path}"))?;
    // Secrets can stay out of the file: ${NAME} is replaced from the environment.
    let mut out = String::new();
    let mut rest = text.as_str();
    while let Some(i) = rest.find("${") {
        let j = rest[i..].find('}').context("unterminated ${ in config")? + i;
        let name = &rest[i + 2..j];
        out.push_str(&rest[..i]);
        out.push_str(&std::env::var(name).with_context(|| format!("config uses ${{{name}}}, which is not set"))?);
        rest = &rest[j + 1..];
    }
    out.push_str(rest);
    let cfg: Config = toml::from_str(&out).with_context(|| format!("invalid config {path}"))?;
    if cfg.server.is_none() && cfg.sinks.is_empty() {
        bail!("nothing to do: configure [server], at least one [[sink]], or both");
    }
    space::wait(&cfg.derby)?;
    space::watch(&cfg.derby);
    let (engine, hub) = engine::Engine::open(cfg.derby)?;
    if let Some(s) = cfg.server {
        server::start(s, hub.clone())?;
    }
    for s in cfg.sinks {
        sink::start(s, hub.clone())?;
    }
    // State is consistent at every instant, so stopping is just exiting.
    #[cfg(unix)]
    let mut sig = signal_hook::iterator::Signals::new([signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT])?;
    #[cfg(unix)]
    std::thread::spawn(move || {
        if sig.forever().next().is_some() {
            log("stopping");
            std::process::exit(0);
        }
    });
    engine.run()
}

fn check(dir: &str) -> Result<()> {
    let state = std::env::temp_dir().join(format!("derbycdc-check-{}", std::process::id()));
    let r = check_in(dir, &state);
    let _ = std::fs::remove_dir_all(&state);
    r
}
fn check_in(dir: &str, state: &std::path::Path) -> Result<()> {
    let db = schema::Db::open(&PathBuf::from(dir))?;
    let wal = wal::WalDir { live: db.log.clone(), keep: None, spill: 64 << 20 };
    let (redo, _) = wal::checkpoint(&wal)?;
    let ver = std::fs::read(db.log.join("log.ctrl"))?;
    let n = |o: usize| u32::from_be_bytes(ver[o..o + 4].try_into().unwrap());
    println!("database      {dir}\nformat        Derby {}.{}\nlog           {} (checkpoint {})\narchive mode  {}", n(16), n(20), db.log.display(), wal::show(redo), if db.archive { "on" } else { "off (not required)" });
    let (tables, bad) = engine::inspect(&db, &wal, state)?;
    println!("tables        {}", tables.len());
    for (t, rows, bytes) in tables {
        let key = if t.row_id { "no primary key, using row id".to_string() } else { t.key.iter().map(|k| t.columns[*k].name.as_str()).collect::<Vec<_>>().join(", ") };
        println!("  {:<40} {rows:>10} rows {:>8} KiB   key: {key}", t.full(), bytes / 1024);
    }
    for (t, why) in bad {
        println!("  {t}: CANNOT BE FOLLOWED: {why}");
    }
    Ok(())
}

fn print_log(dir: &str, from: Option<&str>) -> Result<()> {
    let dir = wal::WalDir { live: dir.into(), keep: None, spill: 64 << 20 };
    let first = wal::WalDir::files(&dir.live)?.pop_first().context("no log files")?;
    let from = match from {
        None => first << 32 | wal::FILE_HEADER,
        Some(f) => {
            let (n, o) = f.split_once(':').context("position must be file:offset")?;
            n.parse::<u64>()? << 32 | o.parse::<u64>()?
        }
    };
    let mut t = wal::Tail::open(dir, from)?;
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    while let Some(r) = t.next()? {
        use std::io::Write;
        writeln!(out, "{} xid={} c={} page={} v={} rec={} {:?} {}b", wal::show(r.lsn), r.xid, r.container, r.page, r.page_version, r.rec, r.kind, r.data.len())?;
    }
    Ok(())
}
