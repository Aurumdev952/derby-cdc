-- One row per pharmacy. A token is stored only as its SHA-256 hash.
create table if not exists site(
  id text primary key, name text not null, token_hash bytea not null unique, instance text,
  pos bigint, contract jsonb, snapshot bigint not null default 0, copied_at timestamptz, seen_at timestamptz);

-- The agreed columns each site really has. Sites run different versions of the POS, so this differs between them.
create table if not exists site_table(
  site text references site, tbl text, shape text not null, changed_at timestamptz not null default now(), primary key(site, tbl));

-- The only columns any site may send. Replaced as a whole by "gateway approve".
create table if not exists approved(tbl text primary key, columns text[] not null, approved_at timestamptz not null default now());

-- Why a site's list was refused, and why one of its tables is skipped.
alter table site add column if not exists refused text;
alter table site_table add column if not exists problem text;

-- What every site has now.
create table if not exists current_row(
  site text references site, tbl text, key text, data jsonb not null, changed_at timestamptz, received_at timestamptz not null default now(),
  snapshot bigint not null, primary key(site, tbl, key));

-- Every version of every row, including rows a site deleted. op: r first copy or repair, c created, u updated, d deleted.
create table if not exists history(
  id bigint generated always as identity primary key, site text not null, tbl text not null, key text not null, op text not null,
  data jsonb not null, changed_at timestamptz, received_at timestamptz not null default now());
create index if not exists history_row on history(site, tbl, key);

-- Copied to ClickHouse, when that is configured. Rows received earlier are copied too once it is.
alter table history add column if not exists sent boolean not null default false;
create index if not exists history_unsent on history(id) where not sent;

create or replace function put_row(s text, t text, k text, o text, d jsonb, at timestamptz, snap bigint) returns void language plpgsql as $$
declare old jsonb;
begin
  select data into old from current_row where site=s and tbl=t and key=k;
  if o = 'd' then
    delete from current_row where site=s and tbl=t and key=k;
    if old is not null then insert into history(site,tbl,key,op,data,changed_at) values(s,t,k,'d',old,at); end if;
    return;
  end if;
  insert into current_row(site,tbl,key,data,changed_at,snapshot) values(s,t,k,d,at,snap)
    on conflict(site,tbl,key) do update set data=d, snapshot=snap, changed_at=coalesce(at, current_row.changed_at), received_at=now();
  if old is distinct from d then insert into history(site,tbl,key,op,data,changed_at) values(s,t,k,o,d,at); end if;
end $$;

-- Agreed columns a site does not have. Anything here means a POS release renamed or removed something we rely on.
create or replace view missing_column as
  select s.id site, t.key tbl, regexp_replace(c.col, '^hash\((.*)\)$', '\1') col from site s, jsonb_each(s.contract) t, jsonb_array_elements_text(t.value) c(col)
  where not exists (select 1 from site_table x, jsonb_array_elements(x.shape::jsonb->0) y where x.site=s.id and x.tbl=t.key and y->>'name'=regexp_replace(c.col, '^hash\((.*)\)$', '\1'));

-- Tables a site cannot send, and why. Its other tables are not affected.
create or replace view skipped_table as select site, tbl, problem, changed_at since from site_table where problem is not null;

create or replace view site_status as
  select s.id, s.name, case when s.refused is not null then 'refused' when s.contract is null then 'never connected' when s.seen_at < now() - interval '5 minutes' then 'offline'
    when s.pos is null then 'copying' else 'live' end status, s.seen_at, s.copied_at,
    (select count(*) from current_row r where r.site=s.id) rows, (select count(*) from missing_column m where m.site=s.id) missing_columns,
    (select count(*) from skipped_table k where k.site=s.id) skipped_tables, s.refused
  from site s;
