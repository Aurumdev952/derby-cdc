# Collecting from many pharmacies

A proof of concept for an application that ships as one JAR and keeps its data in Derby. The agent travels inside the application, starts and stops with it, and sends only agreed columns to a central gateway.

**[Architecture and flows, in nine diagrams (PDF)](../docs/pos-integration.pdf)**

| Folder | What it is |
|---|---|
| `GUIDE.md` | For the application's developers: what to add, how to try it, what we need to know |
| `pos-library/` | `WarehouseSync`, the Java class they call. The built JAR carries the Windows and Linux agents |
| `sample-pos/` | A stand-in for their POS with invented tables: Java 25, Derby 10.14.2 network server |
| `gateway/` | The central receiver (Go) and its Postgres tables. `example-views.sql` shows how analysts would read them |
| `build.sh`, `kit.sh` | Build everything with Docker; pack the files for the developers into `../dist/pos-integration-kit.zip` |
| `test/` | `e2e.py` on Linux, `windows.py` against a Windows machine in QEMU |

## The central side

```
gateway enrol <id> <name>      add a pharmacy, or replace its token; prints the token once
select * from site_status;     who is live, offline or still copying
select * from missing_column;  agreed columns a pharmacy's release does not have
```

`current_row` holds what each pharmacy has now, as JSON, because pharmacies run different releases. `history` keeps every version and every deleted row. Write views on top for reports.

A token lets its holder write as that pharmacy, and nothing else. Tokens are stored as hashes. To revoke one, enrol the pharmacy again.

## Before real use

- Put the gateway behind HTTPS on a public address: set `TLS_CERT` and `TLS_KEY`, or use a proxy that ends TLS.
- Replace the trial password in `compose.yaml`, and back up the database.
- Limit request rates at the proxy. The gateway limits sizes only.
- Sign the Windows agent.
- Decide how long `history` is kept. It grows without limit.
