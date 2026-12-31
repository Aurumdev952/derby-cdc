-- What analysts query. Reads the sample POS's invented tables; replace with the agreed ones.
create or replace view sale as
  select site, (data->>'ID')::bigint sale_id, (data->>'SOLD_AT')::timestamp sold_at, data->>'STATUS' status, (data->>'TOTAL')::numeric total
  from current_row where tbl='APP.SALE';
create or replace view dispensed as
  select i.site, s.sold_at, p.data->>'NAME' product, p.data->>'BARCODE' barcode, (i.data->>'QUANTITY')::numeric quantity, i.data->>'BATCH_NO' batch_no, (i.data->>'EXPIRY')::date expiry
  from current_row i
  join sale s on s.site=i.site and s.sale_id=(i.data->>'SALE_ID')::bigint
  join current_row p on p.site=i.site and p.tbl='APP.PRODUCT' and p.data->>'ID'=i.data->>'PRODUCT_ID'
  where i.tbl='APP.SALE_ITEM' and s.status<>'VOID';
