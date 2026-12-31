# Collecting from many pharmacies

A proof of concept for an application that ships as one JAR and keeps its data in Derby. The agent travels inside the application, starts and stops with it, and sends only agreed columns to a central gateway.

**[Architecture and flows, in nine diagrams (PDF)](../docs/pos-integration.pdf)**

| Folder | What it is |
|---|---|
| `GUIDE.md` | For the application's developers: what to add, how to try it, what we need to know |
| `pos-library/` | `WarehouseSync`, the Java class they call. The built JAR carries the Windows and Linux agents, for Intel/AMD and ARM |
| `sample-pos/` | A stand-in for their POS with invented tables: Java 25, Derby 10.14.2 network server |
| `gateway/` | The central receiver (Go) and its Postgres tables. `example-views.sql` shows how analysts would read them |
| `build.sh`, `kit.sh` | Build with Docker: the agents once on an Intel/AMD and once on an ARM computer, then the JARs; pack the files for the developers into `../dist/pos-integration-kit.zip` |
| `test/` | `e2e.py` on Linux, `windows.py` against a Windows machine in QEMU |

## The central side

```
gateway approve < <file>       approve a warehouse-tables.properties; replaces the earlier list
gateway enrol <id> <name>      add a pharmacy, or replace its token; prints the token once
select * from site_status;     who is live, offline, still copying, or refused and why
select * from missing_column;  agreed columns a pharmacy's release does not have
select * from skipped_table;   tables a pharmacy cannot send, and why
```

`current_row` holds what each pharmacy has now, as JSON, because pharmacies run different releases. `history` keeps every version and every deleted row. Write views on top for reports.

Nothing is accepted until a list is approved. A pharmacy may send fewer columns than the list, or codes instead of values, but nothing else; the gateway checks every row. Approving a shorter list stops the pharmacies that send more, until their release is updated.

A token lets its holder write as that pharmacy, and nothing else. Tokens are stored as hashes. To revoke one, enrol the pharmacy again.

## Into an existing ClickHouse

**[How it works, in diagrams (PDF)](../docs/clickhouse-warehouse.pdf)**

1. Replace the password in `gateway/clickhouse.sql` and run it once as a ClickHouse administrator. It creates a database `pos`, and a user that can reach only that database.
2. Set `CLICKHOUSE_URL`, `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` for the gateway and start it. `CLICKHOUSE_DATABASE` is needed only if you rename `pos`. For a private certificate authority, set `SSL_CERT_FILE`.
3. Replace the tables in `gateway/example-clickhouse-views.sql` with the agreed ones, and let analysts read those views.

Rows received earlier are copied too. The gateway then copies new rows about every 5 seconds. Postgres stays: it holds the tokens, each pharmacy's position, and the rows ClickHouse has not received yet. If ClickHouse is down, the pharmacies notice nothing.

| In ClickHouse | What it holds |
|---|---|
| `pos.current_row` | What each pharmacy has now |
| `pos.history` | Every version of every row, including deleted ones. Add `final` for exact counts |
| `pos.site` | Status of each pharmacy, refreshed every minute |

Stop the gateway while you restore its Postgres from a backup. When it starts, it corrects ClickHouse.

To try it here: `CLICKHOUSE_URL=http://clickhouse:8123 docker compose --profile clickhouse up -d --build`.

## Before real use

- Put the gateway behind HTTPS on a public address: set `TLS_CERT` and `TLS_KEY`, or use a proxy that ends TLS.
- Replace the trial password in `compose.yaml`, and back up the database.
- Limit request rates at the proxy. The gateway limits sizes only.
- Sign the Windows agent.
- Reports on past periods should read history, because archived sales leave `current_row`.
- Decide how long `history` is kept. It grows without limit.
