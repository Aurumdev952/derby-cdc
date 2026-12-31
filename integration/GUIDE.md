# Sending pharmacy data to the central warehouse

This guide is for the developers of a point-of-sale (POS) application that keeps its data in Apache Derby. It adds one JAR, one list of columns, one line of code and two settings. No query, screen or table in the application changes.

```
 main computer in the pharmacy                                        central
┌───────────────────────────────────────────────┐
│ POS (your JAR)                                │
│  ├─ Derby network server :1527 <── other tills│
│  │        │ writes its files                  │      HTTPS       ┌─────────┐    ┌──────────┐
│  │        ▼                                   │   agreed columns │ gateway │───>│ Postgres │
│  └─ starts ─> agent (reads those files) ──────┼─────────────────>│         │    │          │
└───────────────────────────────────────────────┘   outbound only  └─────────┘    └──────────┘
```

The agent is a small program packed inside the JAR. It reads Derby's log files, so it sees every change from every till. It opens no database connection and takes no locks.

The same design in diagrams is in `pos-integration.pdf`.

## What you add

**1. The library.** Install it on the build machine, the same way as your other private JARs. It has no dependencies and needs Java 17 or later, on 64-bit Windows or Linux. Intel/AMD and ARM both work; the library picks the right agent for the Java it runs in.

```
mvn install:install-file -Dfile=warehouse-sync-0.1.0.jar -DgroupId=derbycdc -DartifactId=warehouse-sync -Dversion=0.1.0 -Dpackaging=jar
```

```xml
<dependency><groupId>derbycdc</groupId><artifactId>warehouse-sync</artifactId><version>0.1.0</version></dependency>
```

**2. The list of agreed columns**, in `src/main/resources/warehouse-tables.properties`. A column that is not listed never leaves the pharmacy. The names below are examples; we fill in the real ones together.

```properties
APP.PRODUCT   = ID, NAME, BARCODE
APP.SALE      = ID, SOLD_AT, STATUS, TOTAL
APP.SALE_ITEM = SALE_ID, LINE_NO, PRODUCT_ID, QUANTITY, BATCH_NO, EXPIRY
```

Write names exactly as Derby stores them, which is normally in capitals.

- **Include every primary key column.** A table whose key is not fully listed is skipped and reported to us. The other tables are not affected.
- **`hash(COLUMN)` sends a code instead of the value**, for example `hash(KEY_INVOICE)`. Equal values give equal codes in all tables of one pharmacy, so rows can still be matched. The value itself stays in the pharmacy. The code still stands for one customer or invoice, so treat it as confidential.
- **We approve the same list on our side.** The gateway refuses a pharmacy that asks to send anything else.

**3. One line**, on the main computer only, after `LiquibaseRunner` has finished:

```java
WarehouseSync.start(databaseFolder, env("WAREHOUSE_URL"), env("WAREHOUSE_TOKEN"));
```

`databaseFolder` is the folder your code already locates, the one that holds `service.properties`. `env` stands for however you read `.env`. The call returns at once and never throws. Without the two settings it does nothing, so you can ship it switched off.

**4. Two settings** in each pharmacy's `.env`. We issue the token, one per pharmacy.

```
WAREHOUSE_URL=https://...
WAREHOUSE_TOKEN=...
```

## Try it today

You need Java 25 and Docker. This runs our side on your computer. From the folder that holds this guide:

```
docker compose up -d --build
docker compose run --rm -T gateway approve < sample-pos-source/src/main/resources/warehouse-tables.properties
docker compose run --rm gateway enrol test-01 "Test pharmacy"
```

The second command approves the sample's list of columns. The third prints a token. Start the sample POS with it. The sample uses Derby 10.14.2 on port 1527, with invented tables:

```
export WAREHOUSE_URL=http://localhost:28443 WAREHOUSE_TOKEN=<token>
java -jar sample-pos.jar ./testdb 1527 2
```

On Windows, use `set` instead of `export`. When it prints `READY`, type `sell 5` and press Enter. Then look at what arrived:

```
docker compose exec db psql -U postgres -c "select tbl, data, received_at from current_row order by received_at desc limit 5"
```

To try your own application, make the four changes, approve your own list the same way, point it at a **copy** of a pharmacy database, and use the same two settings. Plain `http` is accepted only for `localhost`.

If nothing arrives, read `agent.log` in the folder `<database>.warehouse-sync`, next to the database.

## What happens when

| Situation | Result |
|---|---|
| First start | Existing rows of the agreed tables are copied, then changes follow. Selling continues meanwhile |
| No internet | The POS is unaffected. Changes wait on disk and go out when the connection returns |
| More than 1 GB of changes waiting | The waiting changes are dropped and the current rows are copied again |
| Less than 1 GB free on the disk | The agent stops sending, deletes its waiting changes and pauses, so that Derby keeps the space. It copies the rows again when there is room |
| POS closed, killed, or power lost | The agent stops with it and continues from the same point at the next start |
| Internet or POS stops during the first copy | An outage of up to 30 minutes is waited out. After that, or if the POS closes, the first copy starts again |
| Your release adds an agreed column | The table arrives with the new column. No action needed |
| Your release renames or removes an agreed column | The other columns continue. The warehouse reports the missing one |
| Pharmacies on different releases | Supported. The warehouse knows which columns each one has |
| Database restored from a backup | Detected. The differences are sent |
| Main computer replaced | Use the same token. The new computer is accepted 5 minutes after the old one stops |
| Agent fails for any reason | The library restarts it, waiting up to 5 minutes between tries. The POS is not affected |

Please keep in mind:

- **Do not delete `<database>.warehouse-sync`.** It holds the changes that are still to be sent. If it is lost, everything is copied again.
- **It needs disk space**, roughly a few times the size of the agreed tables, plus up to 1 GB while offline. In a test, 32 MB of tables needed about 90 MB. It never uses the last 1 GB of the disk; `-Dwarehouse.min_free_mb` changes that limit.
- **Virus scanners** can block a program unpacked by another program. Windows Defender did not in our test. Before the wide rollout the agent should carry a code-signing certificate.
- **Tell us before you rename or remove an agreed column**, so that reports do not lose it.

## What we need from you

1. **Tables.** The structure of the tables for products, stock, sales and sale lines: column names, types and primary keys. No data. `java -cp "derby.jar;derbytools.jar" org.apache.derby.tools.dblook -d "jdbc:derby:<copy of a database>"` prints it.
2. **Corrections.** When a sale is cancelled or returned, is the row changed, deleted, or is a new one added? Are old sales archived or deleted, and how can we tell that from a cancelled sale?
3. **Windows.** Which versions run on the main computers, and are they 64-bit? Are any of them ARM?
4. **Derby's process.** Does the server run inside the POS process, or as a separate one that keeps running after the POS closes? Both work. In the second case, changes made while the POS is closed are sent at its next start.
5. **Size.** How large is a typical and the largest database, and how many pharmacies are there?
6. **Encryption.** Is the database created with `dataEncryption=true`? The agent cannot read those.
7. **Releases.** How does a new JAR reach a pharmacy today? Your notes say the update check is not connected, so this decides how fast we can roll out.
8. **Versions.** The `pom.xml` says 10.3.0 and the newest JAR is 10.5.7. Which releases are in use?

One suggestion that does not depend on us: the start-up upgrades an old Derby format in place without a backup. Copy the database folder first, while Derby is stopped. That upgrade cannot be undone.

## Steps to go live

1. You send the table structure. Together we agree the list of columns.
2. You make the four changes and test against a copy of a database, with the setup above.
3. One pharmacy runs it for two weeks. We compare daily totals with the POS's own reports.
4. The release goes to the others. Each starts sending once its token is set.
