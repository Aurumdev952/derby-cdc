-- Run once in the existing ClickHouse, as an administrator, after replacing the password.
-- Everything lives in a database of its own; the gateway's user can reach nothing else.
-- On a cluster, add "on cluster ..." and use the Replicated form of the engines.
create database if not exists pos;

-- Every version of every row, as in the gateway's Postgres. A row that arrives twice is merged into one.
create table if not exists pos.history(
  id UInt64, site LowCardinality(String), tbl LowCardinality(String), key String, op LowCardinality(String), data String,
  changed_at Nullable(DateTime64(3, 'UTC')), received_at DateTime64(3, 'UTC')
) engine = ReplacingMergeTree order by (site, tbl, key, id);

-- The newest version of every row, kept up to date by the view below.
create table if not exists pos.newest(
  id UInt64, site LowCardinality(String), tbl LowCardinality(String), key String, op LowCardinality(String), data String,
  changed_at Nullable(DateTime64(3, 'UTC')), received_at DateTime64(3, 'UTC')
) engine = ReplacingMergeTree(id) order by (tbl, site, key);
create materialized view if not exists pos.history_to_newest to pos.newest as select * from pos.history;

create table if not exists pos.site_log(
  id String, name String, status LowCardinality(String), seen_at Nullable(DateTime64(3, 'UTC')), rows UInt64, missing_columns UInt64, skipped_tables UInt64, refused String, at DateTime64(3, 'UTC')
) engine = ReplacingMergeTree(at) order by id;

-- What reports read.
create view if not exists pos.current_row as select site, tbl, key, data, changed_at, received_at from pos.newest final where op <> 'd';
create view if not exists pos.site as select * from pos.site_log final;

create user if not exists pos_gateway identified with sha256_password by 'change-me';
grant select, insert on pos.* to pos_gateway;
create role if not exists pos_reader;
grant select on pos.* to pos_reader; -- then: grant pos_reader to <analyst>
