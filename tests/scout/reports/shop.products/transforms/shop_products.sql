-- shop_products: one row for each record of shop.products, one column for each field.
--
-- Written by DET Scout from a small sample, so the types are guesses. It reads raw_records, a
-- table with one record per row, as JSON, in the column record.
--
-- It uses the standard functions json_value and json_query. Scout ran it on DuckDB, which needs
-- the two lines below first. Other databases may need small changes.
--   create or replace macro json_value(doc, path) as json_extract_string(doc, path);
--   create or replace macro json_query(doc, path) as json_extract(doc, path);
--
-- On BigQuery, make record a JSON column and leave out those two lines.
--
-- id looks like the key, but that is a guess. If it is right, and you load a record again, keep
-- only the newest one for each.
select
    cast(json_value(record, '$.id') as bigint) as id,
    json_value(record, '$.title') as title,
    cast(nullif(json_value(record, '$.stock'), '') as bigint) as stock
from raw_records
