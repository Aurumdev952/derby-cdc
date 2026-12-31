# Change data capture for Apache Derby

Derby has no replication slot, no binlog reader and no triggers fit for this job. This project reads Derby's own transaction log and data files from outside the JVM. Derby needs no patch, no restart and no schema change.

```
Derby (unmodified) ── files ──> derbycdc agent ──> Postgres, ClickHouse, Kafka      (built in)
                                 one 6.6 MB binary ├─> Debezium connector ──> Kafka Connect
                                                   ├─> PeerDB source ──> any PeerDB destination
                                                   └─> HTTP, one JSON object per line
```

**[How it works, in six pictures (PDF)](docs/architecture.pdf)**

| Folder | What it is |
|---|---|
| `dist/` | The agent for Linux and Windows, on Intel/AMD (`x86_64`) and ARM (`aarch64`), with no dependencies, the Debezium plugin archive, and the POS integration kit |
| `integration/` | Collecting agreed columns from many sites, with the agent packed inside a Java application. [Start here](integration/README.md) |
| `agent/` | Agent source (Rust), installer, Dockerfile, example config, tests |
| `debezium-connector-derby/` | Debezium connector source (Java 17, Debezium 3.8) |
| `peerdb/derby-source.patch` | Derby as a source for PeerDB (Go and UI) |
| `docs/clickhouse-warehouse.pdf` | The same, delivered into an existing ClickHouse |
| `docs/pos-integration.pdf` | Collecting from many pharmacies, in diagrams |
| `docs/architecture.pdf` | The architecture in diagrams |
| `prototype/` | The first experiment, kept for its notes |

## Install

Look first. This reads the database and changes nothing:

```
dist/derbycdc-linux-x86_64 check /path/to/derbydb
```

Then, as root, on the machine that has the database files:

```
sudo agent/install.sh /path/to/derbydb
```

The installer copies the binary, writes `/etc/derbycdc/<name>.toml` with a random token, and starts a systemd service that runs as the owner of the database. Run it again to upgrade; the config stays. Add a `[[sink]]` to the config to deliver directly, then restart the service. [All options](agent/examples/derbycdc.toml).

With Docker, build with `docker build -t derbycdc agent`. Run it with `--user` set to the owner of the database. Mount **one** parent directory that holds both the database and `state_dir`; two separate mounts prevent hard links.

Two placement rules:

- `state_dir` belongs on the same filesystem as the database. The agent then hard-links Derby's log files, so no change is lost while the agent is down. On another filesystem it still ends up correct, but changes made during downtime arrive as net differences.
- Plan disk space for `state_dir`. It held 873 MB for a 188 MB database at the end of the benchmark, after a full re-copy. Consumers that are away add up to `max_journal_mb`.

### Debezium

Unpack `dist/debezium-connector-derby-0.1.0-plugin.tar.gz` into a folder on Kafka Connect's `plugin.path`, restart the worker, and post [this config](debezium-connector-derby/example.json). Set `listen` in the agent's config to an address the worker can reach.

`snapshot.mode` takes `initial`, `when_needed`, `no_data`, `always` and `initial_only`. Table and column filters, transaction metadata, heartbeats, tombstones and blocking snapshots through a signal table work as in other Debezium connectors. Incremental snapshots are not supported. Keep `heartbeat.interval.ms` set: it lets the agent free its journal when your tables are quiet.

### PeerDB

PeerDB has no plugin system, so Derby support is a patch, made against commit `5f9d923`:

```
git checkout 5f9d9237546dfdcecf026fbc025ba6ec7180bd27
git apply derby-source.patch
buf generate protos && (cd flow && go generate ./...)
```

Then build PeerDB's images as usual and create a peer of type Derby with the agent's URL and token.

## Existing data

The agent copies every table when it first starts, while Derby keeps writing and without taking a lock. It reads the pages as they change, then replays the log over its copy, so the copy matches one exact point in the log. Every new destination gets the rows from that copy and then the changes after that point, with no gap. Derby is not queried again.

## Data types

| Derby | Postgres | ClickHouse | Kafka JSON (built in) |
|---|---|---|---|
| SMALLINT, INTEGER, BIGINT | smallint, integer, bigint | Int16, Int32, Int64 | number |
| REAL, DOUBLE, FLOAT | real, double precision | Float32, Float64 | number |
| DECIMAL, NUMERIC | numeric(p,s) | Decimal(p,s) | string |
| BOOLEAN | boolean | Bool | true or false |
| CHAR, VARCHAR, LONG VARCHAR, CLOB | text | String | string |
| the same FOR BIT DATA, BLOB | bytea | String | base64 |
| DATE | date | Date32 | string |
| TIME | time(0) | String | string |
| TIMESTAMP | timestamp | DateTime64(6) | string |
| XML | xml | String | string |
| user-defined types | bytea (serialized Java object) | String | base64 |

The Debezium connector uses Debezium's standard encodings, so `decimal.handling.mode`, `time.precision.mode` and `binary.handling.mode` apply.

Values that a destination cannot hold:

- Postgres text cannot contain NUL characters; they are removed. Timestamps lose their last three digits (nanoseconds) in Postgres, ClickHouse and Debezium.
- ClickHouse dates outside 1900 to 2299 are clamped.

## What happens when

| Situation | Result |
|---|---|
| Agent, Derby or destination is killed | Continues where it stopped. Postgres stores its position in the same transaction as the rows. Kafka can repeat rows, as with any Debezium connector |
| ALTER TABLE, RENAME, DROP, TRUNCATE, compress, bulk import | Handled. Where Derby does not log the rows, the agent reads the table again and sends only the differences |
| Table without a primary key | Gets a key column `_DERBY_ROWID`, the physical row position |
| Log files deleted, or the database restored from a backup | Detected. All tables are compared and the differences are sent |
| Transaction larger than memory | Row data is read from the log again at commit |
| A destination stays away too long | Dropped after `max_journal_mb`, then copies again. Debezium stops with an error instead, unless `snapshot.mode=when_needed` |
| Encrypted database | Refused with a clear message |
| Second agent on the same state | Refused |

Know these limits:

- **Kafka cannot take rows back.** Rows of a dropped table stay in the topic. After a column rename, older messages keep the old name.
- **Dropped tables keep their data** in Postgres, ClickHouse and PeerDB destinations.
- **PeerDB** stops with "resync the mirror" when a primary key or a column type changes. A renamed column arrives as a new column. In ClickHouse, a NULL binary value in a live change arrives as an empty string. That comes from PeerDB's shared code and affects every PeerDB source. After a PeerDB worker is killed, PeerDB took 2 minutes to continue.
- **Kafka rows over `max_message_bytes`** stop the built-in Kafka sink, unless `truncate_oversized = true`.
- The built-in Kafka sink speaks plaintext only. For TLS or SASL use the Debezium connector.

## Speed

One run on a Ryzen 9 270 laptop with an NVMe disk. The table has 8 columns, 1 million rows, 188 MB. Repeat it with `agent/tests/bench.py`.

| Measure | Result |
|---|---|
| First copy from Derby | 2.4 s, 416,000 rows/s |
| Initial load, all three at once | ClickHouse 1.4 s, Kafka 2.5 s, Postgres 2.9 s |
| Commit in Derby to HTTP consumer | median 2 ms, 99% within 4 ms |
| Working through a backlog | 190,000 updates/s in key order, 52,000 updates/s in random order |
| Derby throughput without and with the agent | 8,659 to 8,916 and 8,304 to 8,799 transactions/s, so any cost is within the noise |
| Memory, peak | 106 MB; 263 MB with three sinks loading at once |
| CPU when idle | 0.6% of one core |

## Tested

Each suite compares every value with what Derby itself returns.

- **Derby versions:** all types, on 17 releases from 10.2.2.0 to 10.17.1.0. 10.1 is untested because it crashes on Java 17.
- **Crashes:** random writes and DDL while the agent and Derby are killed with `kill -9`, checked in Postgres, ClickHouse, Kafka and Debezium.
- **Edge cases:** the 12 in `agent/tests/edge_test.py`.
- **Debezium:** `agent/tests/connect_modes.py`, on Kafka Connect 3.9.1.
- **PeerDB:** `agent/tests/peerdb_test.py`, into ClickHouse and Postgres, with the worker killed.
- **Install:** `agent/tests/install_test.sh`.

- **Windows:** `integration/test/windows.py`, on Windows Server 2022 (Intel/AMD) and Windows 11 24H2 (ARM), with Derby 10.14.2 and Java 25. The other suites ran on Linux only.
- **ARM:** on Linux, the unit tests, all types, edge cases, crashes and `e2e.py` with Derby 10.14.2. The Debezium, PeerDB and install suites ran on Intel/AMD only.
- **Many sites:** `integration/test/e2e.py`, on Intel/AMD and ARM: approval, skipped tables, codes, a full disk, and delivery into one ClickHouse 25.8 server, also while ClickHouse or the gateway is down.

Not tested: Windows 10, Windows 11 on Intel/AMD, and macOS; the systemd service on a live system (its unit file passes `systemd-analyze verify`); ClickHouse over HTTPS; databases larger than 1 million rows; PeerDB's Derby form in a browser (it type-checks, lints and builds).

## Licence

[MIT](LICENSE), except `peerdb/derby-source.patch`. That file modifies PeerDB, so it is under PeerDB's licence, AGPL-3.0. The libraries inside the files in `dist/` keep their own licences.
