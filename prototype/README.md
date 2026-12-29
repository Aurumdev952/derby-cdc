# Derby change data capture: experiment

Goal: find out how to replicate an Apache Derby database the way Debezium or PeerDB do (snapshot, then a stream of changes, surviving restarts).
Tested with Derby 10.16.1.1 on Java 17, into Postgres 17. This is throwaway prototype code.

## Result

Reading Derby's transaction log from a separate process works. Use triggers only if you cannot read the database directory.

| | Log reader (`Main`) | Triggers (`Triggers`) | Posing as a replication slave (`FakeSlave`) |
|---|---|---|---|
| Changes to the source app | One backup call to start | DDL on every table | `startMaster` on the database |
| Needs | Read access to the `log/` directory | A JDBC connection | A TCP port |
| Write speed, 100 rows per commit | No measurable change | 63k vs 214k row-ops/s (-70%) | Not measured |
| Write speed, 1 row per commit | No measurable change | 11.2k vs 13.7k row-ops/s (-18%) | Not measured |
| Main hazard | Log files grow until pruned | A simple `seq > last` reader loses events (71 of 318,693) | A stalled reader blocks the app's commits |

## How the log reader maps to Postgres logical replication

| Postgres | Derby |
|---|---|
| Replication slot (keeps WAL) | Log archive mode |
| Exported snapshot and its LSN | Online backup. The end of the backup's log is the snapshot position |
| `wal_level=logical` | Already logged: updates carry old and new values, but only for changed columns |
| `REPLICA IDENTITY` | Not logged. A copy of each record, keyed by container, page and record ID, supplies keys and old rows |
| `restart_lsn`, `confirmed_flush_lsn` | Oldest open transaction, last applied commit. Saved in the same Postgres transaction as the rows |

Files: `DerbyLog` reads and decodes log files, `Heap` rebuilds rows, `Types` decodes columns, `Main` does the snapshot, streaming and Postgres writes.

## Before production

- Prune log files that are older than both `restart_lsn` and Derby's own checkpoint. The `prune` probe did this safely, but it did not read the checkpoint position from `log.ctrl`.
- Schema changes, `TRUNCATE` and `SYSCS_COMPRESS_TABLE` on a tracked table stop the reader and need a new snapshot.
- The record copy is held in memory and in Postgres, so it roughly doubles storage. Keeping only keys would shrink it, at the cost of full old rows.
- The reader can see a commit just before Derby syncs it to disk. A power cut at that moment could leave Postgres ahead of Derby. Not tested.
- Changes are emitted as the net effect per row per transaction, not per statement.
- Not supported: tables without a primary key, encrypted databases, XML and user-defined types. Other Derby versions are untested.

## Run it

    javac -d out -cp 'lib/*' src/cdc/*.java
    ./run-chaos.sh 20 5 3 1     # seconds, threads, kills, seed
    ./run-probes.sh             # operational hazards; or name some: ./run-probes.sh truncate prune lag
    SABOTAGE=undo ./run-chaos.sh 14 4 1 9    # negative control: must fail
    java -cp 'out:lib/*' cdc.Triggers bench run/bench
