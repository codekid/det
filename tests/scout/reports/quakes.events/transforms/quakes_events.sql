-- quakes_events: one row for each record of quakes.events, one column for each field.
--
-- Written by DET Scout from a small sample, so the types are guesses. It reads raw_records, a
-- table with one record per row, as JSON, in the column record.
--
-- It uses the standard functions json_value and json_query. Scout ran it on DuckDB, which needs
-- the two lines below first. Other databases may need small changes.
--   create or replace macro json_value(doc, path) as json_extract_string(doc, path);
--   create or replace macro json_query(doc, path) as json_extract(doc, path);
--
-- On BigQuery, make record a JSON column and leave out those two lines. Also replace:
--   double precision  ->  float64
--
-- id looks like the key, but that is a guess. If it is right, and you load a record again, keep
-- only the newest one for each.
--
-- Personal data is NOT protected here. Decide how before you use this.
--
-- Inside a list, so not a column of its own: geometry.coordinates[]
select
    json_value(record, '$.id') as id,
    cast(json_value(record, '$.properties.mag') as double precision) as properties__mag,
    json_value(record, '$.properties.felt') as properties__felt,  -- always empty in the sample
    json_query(record, '$.geometry.coordinates') as geometry__coordinates  -- maybe personal
from raw_records
