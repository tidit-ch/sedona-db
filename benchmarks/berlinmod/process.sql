-- Converts the raw BerlinMOD CSVs (submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new) into the CSVs in submodules/sedona-testing/berlinmod/processed.
--
-- Times in the raw files are 'YYYY-MM-DD', 'YYYY-MM-DD HH:MM' or 'YYYY-MM-DD HH:MM:SS.mmm',
-- so they are completed to the full form before they are read.
--
-- Run from the repository root:
--   target/debug/sedona-cli -q -f benchmarks/berlinmod/process.sql
--
-- Conventions in the output:
--   * Every time is a DOUBLE of epoch seconds (UTC), rounded to milliseconds. This is also
--     the M value of the trips, so times and trips can be compared directly.
--   * Every geometry is a WKT string, to be read with ST_GeomFromWKT (see load.sql).

CREATE EXTERNAL TABLE raw_datamcar STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/datamcar.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE raw_trips STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/trips.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE raw_querylicences STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/querylicences.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE raw_queryinstants STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/queryinstants.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE raw_queryperiods STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/queryperiods.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE raw_querypoints STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/querypoints.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE raw_queryregions STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/queryregions.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE raw_streets STORED AS CSV
  LOCATION 'submodules/sedona-testing/berlinmod/raw/BerlinMOD_0_005_CSV_new/streets.csv' OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');

-- vehicles: renamed columns only
COPY (
  SELECT "Moid" AS vehicleid, "Licence" AS licence, "Type" AS type, "Model" AS model
  FROM raw_datamcar ORDER BY vehicleid
) TO 'submodules/sedona-testing/berlinmod/processed/vehicles.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');

-- trips: one row per trip, with the trajectory as a LINESTRING M whose M is the time.
-- The raw rows are straight movements, so a trip is the start of every movement plus the
-- end of the last one. Some times are dates without a time, which are read as midnight.
COPY (
  WITH segs AS (
    SELECT "Moid" AS vehicleid, "Tripid" AS tripid,
      ROUND(EXTRACT(EPOCH FROM CAST(CASE WHEN LENGTH("Tstart") = 10 THEN "Tstart" || ' 00:00:00' WHEN LENGTH("Tstart") = 16 THEN "Tstart" || ':00' ELSE "Tstart" END AS TIMESTAMP)), 3) AS t0,
      ROUND(EXTRACT(EPOCH FROM CAST(CASE WHEN LENGTH("Tend") = 10 THEN "Tend" || ' 00:00:00' WHEN LENGTH("Tend") = 16 THEN "Tend" || ':00' ELSE "Tend" END AS TIMESTAMP)), 3) AS t1,
      "Xstart" AS x0, "Ystart" AS y0, "Xend" AS x1, "Yend" AS y1
    FROM raw_trips),
  pts AS (
    SELECT vehicleid, tripid, t0 AS t, x0 AS x, y0 AS y FROM segs
    UNION ALL
    SELECT vehicleid, tripid, t1, x1, y1 FROM (
      SELECT *, ROW_NUMBER() OVER (PARTITION BY vehicleid, tripid ORDER BY t0 DESC) AS rn
      FROM segs) WHERE rn = 1)
  SELECT vehicleid, tripid, MIN(t) AS tstart, MAX(t) AS tend,
    'LINESTRING M (' ||
      string_agg(CAST(x AS VARCHAR) || ' ' || CAST(y AS VARCHAR) || ' ' || CAST(t AS VARCHAR), ', ' ORDER BY t)
    || ')' AS trip
  FROM pts GROUP BY vehicleid, tripid ORDER BY vehicleid, tripid
) TO 'submodules/sedona-testing/berlinmod/processed/trips.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');

-- licences: the query licences, with the vehicle each belongs to
COPY (
  SELECT q."Id" AS id, q."Licence" AS licence, v."Moid" AS vehicleid
  FROM raw_querylicences q JOIN raw_datamcar v ON v."Licence" = q."Licence" ORDER BY id
) TO 'submodules/sedona-testing/berlinmod/processed/licences.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');

COPY (
  SELECT "Id" AS id, ROUND(EXTRACT(EPOCH FROM CAST(CASE WHEN LENGTH("Instant") = 10 THEN "Instant" || ' 00:00:00' WHEN LENGTH("Instant") = 16 THEN "Instant" || ':00' ELSE "Instant" END AS TIMESTAMP)), 3) AS instant
  FROM raw_queryinstants ORDER BY id
) TO 'submodules/sedona-testing/berlinmod/processed/instants.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');

COPY (
  SELECT "Id" AS id,
    ROUND(EXTRACT(EPOCH FROM CAST(CASE WHEN LENGTH("Begin") = 10 THEN "Begin" || ' 00:00:00' WHEN LENGTH("Begin") = 16 THEN "Begin" || ':00' ELSE "Begin" END AS TIMESTAMP)), 3) AS pstart,
    ROUND(EXTRACT(EPOCH FROM CAST(CASE WHEN LENGTH("End") = 10 THEN "End" || ' 00:00:00' WHEN LENGTH("End") = 16 THEN "End" || ':00' ELSE "End" END AS TIMESTAMP)), 3) AS pend
  FROM raw_queryperiods ORDER BY id
) TO 'submodules/sedona-testing/berlinmod/processed/periods.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');

COPY (
  SELECT "Id" AS id, 'POINT (' || CAST("Pos_x" AS VARCHAR) || ' ' || CAST("Pos_y" AS VARCHAR) || ')' AS geom
  FROM raw_querypoints ORDER BY id
) TO 'submodules/sedona-testing/berlinmod/processed/points.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');

-- regions: the raw rows are the edges of each polygon in order, so the ring is the start of
-- every edge, closed with the start of the first one
COPY (
  SELECT "Id" AS id,
    'POLYGON ((' ||
      string_agg(CAST("Xstart" AS VARCHAR) || ' ' || CAST("Ystart" AS VARCHAR), ', ' ORDER BY "SegNo")
      || ', ' || CAST(first_value("Xstart" ORDER BY "SegNo") AS VARCHAR)
      || ' ' || CAST(first_value("Ystart" ORDER BY "SegNo") AS VARCHAR)
    || '))' AS geom
  FROM raw_queryregions GROUP BY "Id" ORDER BY id
) TO 'submodules/sedona-testing/berlinmod/processed/regions.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');

-- streets: one row per street segment, as in the raw file. A street id can have several
-- unconnected segments, so they are not merged into one line.
COPY (
  SELECT "Id" AS id, "Vmax" AS vmax,
    'LINESTRING (' || CAST("X1" AS VARCHAR) || ' ' || CAST("Y1" AS VARCHAR) || ', '
      || CAST("X2" AS VARCHAR) || ' ' || CAST("Y2" AS VARCHAR) || ')' AS geom
  FROM raw_streets ORDER BY id
) TO 'submodules/sedona-testing/berlinmod/processed/streets.csv' STORED AS CSV OPTIONS ('format.has_header' 'true');
