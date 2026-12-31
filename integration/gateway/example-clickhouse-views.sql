-- What analysts query in ClickHouse. Reads the sample POS's invented tables; replace with the agreed ones.
-- Nullable matters: a column that a pharmacy's release lacks must read as unknown, not as an empty text.
-- Derby keeps local time without a zone, so the zone is named here.
create or replace view pos.sale as
  select site, JSONExtractInt(data, 'ID') sale_id, parseDateTime64BestEffortOrNull(JSONExtract(data, 'SOLD_AT', 'Nullable(String)'), 6, 'Africa/Kigali') sold_at,
    JSONExtract(data, 'STATUS', 'Nullable(String)') status, toDecimal64OrNull(JSONExtract(data, 'TOTAL', 'Nullable(String)'), 2) total
  from pos.current_row where tbl = 'APP.SALE';
create or replace view pos.dispensed as
  select i.site site, s.sold_at sold_at, JSONExtract(p.data, 'NAME', 'Nullable(String)') product, JSONExtract(p.data, 'BARCODE', 'Nullable(String)') barcode, toDecimal64OrNull(JSONExtract(i.data, 'QUANTITY', 'Nullable(String)'), 2) quantity,
    JSONExtract(i.data, 'BATCH_NO', 'Nullable(String)') batch_no, toDateOrNull(JSONExtract(i.data, 'EXPIRY', 'Nullable(String)')) expiry
  from (select site, data, JSONExtractInt(data, 'SALE_ID') sale_id, JSONExtractInt(data, 'PRODUCT_ID') product_id from pos.current_row where tbl = 'APP.SALE_ITEM') i
  join pos.sale s on s.site = i.site and s.sale_id = i.sale_id
  join (select site, data, JSONExtractInt(data, 'ID') id from pos.current_row where tbl = 'APP.PRODUCT') p on p.site = i.site and p.id = i.product_id
  where s.status <> 'VOID';
