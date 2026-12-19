# BerlinMOD queries on SedonaDB: function coverage

Source: https://docs.mobilitydb.com/MobilityDB-BerlinMOD/master/ch03s03.html
****
Q7 and Q10 are parked (marked below).

| Q   | What it does                                                    | MobilityDB functions                              | PostGIS equivalent                                                              | Runnable in SedonaDB?   | UDFs to implement if not                                                                                                                              |
| --- | --------------------------------------------------------------- | ------------------------------------------------- | ------------------------------------------------------------------------------- | ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Models of vehicles with the given licences                      | join only                                         | join only                                                                       | **Yes** (verified)      | none                                                                                                                                                  |
| 2   | Count of passenger cars                                         | `COUNT`                                           | `COUNT`                                                                         | **Yes** (verified)      | none                                                                                                                                                  |
| 3   | Position of `Licences1` vehicles at each instant in `Instants1` | `valueAtTimestamp`                                | `ST_LocateAlong`                                                                | **Yes** (verified)      | `ST_LocateAlong` is implemented.                                                                                                                      |
| 4   | Vehicles that passed each point in `Points`                     | `trajectory`, `&&`, `ST_Intersects`               | `ST_Intersects`                                                                 | **Yes** (verified)      | none                                                                                                                                                  |
| 5   | Minimum distance between places visited by two vehicle sets     | `trajectory`, `ST_Distance`                       | `ST_Distance`                                                                   | **Yes** (verified)      | none                                                                                                                                                  |
| 6   | Truck pairs within 10 m of each other at any time               | `tdwithin`, `?=`, `dwithin`                       | `ST_DWithin` (prefilter) plus `ST_CPAWithin`                                    | **Yes** (verified)      | `ST_CPAWithin` is implemented.                                                                                                                        |
| 7   | Passenger cars first to reach each point                        | `atValue`, `startTimestamp`, `MIN`                | `ST_Intersects`, `ST_LineLocatePoint`, `ST_LineInterpolatePoint`, `ST_M`, `MIN` | **Yes, parked**         | none for the single-visit version. The per-segment version may need `ST_DumpSegments`.                                                                |
| 8   | Total distance per licence and period                           | `length(atPeriodSet)`, `SUM`                      | `ST_Length(ST_LocateBetween(...))`                                              | **Yes** (verified)      | `ST_LocateBetween` is implemented.                                                                                                                    |
| 9   | Longest distance by any vehicle in each period                  | `length(atPeriodSet)`, `MAX`                      | `ST_Length(ST_LocateBetween(...))`                                              | **Yes** (verified)      | `ST_LocateBetween` is implemented.                                                                                                                    |
| 10  | Times and places where vehicles were within 3 m of others       | `expandSpatial`, `&&`, `tdwithin`, `getTime`      | `ST_DWithin` plus `ST_CPAWithin` (boolean only)                                 | **Partly** (pairs only) | The licence pairs work (`ST_DWithin` + `ST_CPAWithin`, verified). The periods and places are not available: a custom **periods UDF** is still needed. |
| 11  | Vehicles that passed a point at an instant                      | `valueAtTimestamp`                                | `ST_LocateAlong`                                                                | **Yes** (verified)      | `ST_LocateAlong` is implemented.                                                                                                                      |
| 12  | Vehicle pairs that met at a point at an instant                 | `valueAtTimestamp` on both trips, compare         | `ST_LocateAlong`                                                                | **Yes** (verified)      | `ST_LocateAlong` is implemented.                                                                                                                      |
| 13  | Vehicles inside a region during a period                        | `atPeriod`, `ST_Intersects`                       | `ST_LocateBetween`, `ST_Intersects`                                             | **Yes** (verified)      | `ST_LocateBetween` is implemented.                                                                                                                    |
| 14  | Vehicles inside a region at an instant                          | `valueAtTimestamp`, `ST_Contains`                 | `ST_LocateAlong`, `ST_Contains`                                                 | **Yes** (verified)      | `ST_LocateAlong` is implemented.                                                                                                                      |
| 15  | Vehicles that passed a point during a period                    | `atPeriod`, `ST_Intersects`                       | `ST_LocateBetween`, `ST_Intersects`                                             | **Yes** (verified)      | `ST_LocateBetween` is implemented.                                                                                                                    |
| 16  | Vehicle pairs both in a region during a period that never met   | `atPeriod`, `ST_Intersects`, `%=`                 | `ST_LocateBetween`, `ST_Intersects`, `ST_CPAWithin`                             | **No** (fails)          | `ST_CPAWithin` rejects the output of `ST_LocateBetween`, which is a `MULTILINESTRING`, not a `LINESTRING`. See the notes.                             |
| 17  | Points visited by the most distinct vehicles                    | `ST_Intersects`, `COUNT(DISTINCT)`, `WITH`, `MAX` | same                                                                            | **Yes** (verified)      | none                                                                                                                                                  |

## Status

All three UDFs are implemented: `ST_LocateAlong` and `ST_LocateBetween` in `rust/sedona-functions`, and `ST_CPAWithin` in `rust/sedona-geo`. The queries were run with `sedona-cli` on a small synthetic dataset (4 vehicles, M as time in seconds) and the results were checked by hand.

- **Run and correct:** Q1–Q6, Q8, Q9, Q11–Q15, Q17.
- **Q10:** the licence pairs work, but the periods and places need a new UDF.
- **Q16:** fails. `ST_LocateBetween` returns a `MULTILINESTRING` (or a collection), and `ST_CPAWithin` only accepts a `LINESTRING`.
- **Q7:** parked.

## Notes

- Q7 (single-visit version):
  ```sql
  SELECT P.id, MIN(ST_M(ST_LineInterpolatePoint(T.trip, ST_LineLocatePoint(T.trip, P.geom)))) AS first_m
  FROM Trips T, Points P
  WHERE ST_Intersects(T.trip, P.geom)
  GROUP BY P.id;
  ```
  `ST_LineLocatePoint` returns one location, so a trip that passes the same point more than once may not give the earliest visit. The per-segment version fixes that.
- Q10 in PostGIS can only give the licence pairs (`ST_DWithin` prefilter plus `ST_CPAWithin`), not the periods or places.
- The query list came from a summary of the doc page, because the full SQL script URL returned a 404. Some per-query function lists come from knowledge of BerlinMOD, not the verbatim SQL.
- Q16 fails with `Input to ST_CPAWithin must be a trajectory (a linestring with M values)`. Options: let `ST_CPAWithin` accept a single-part `MULTILINESTRING`, or return a `LINESTRING` from `ST_LocateBetween` when there is only one part. A result with several parts (a gap in the range) can't be a trajectory either way.
- The test data is tiny and synthetic. Nothing was measured for performance, and the real BerlinMOD data was not used.

## Layout and how to run

- `benchmarks/berlinmod/` holds only scripts: `process.sql` (raw CSVs to processed CSVs), `load.sql` (creates the tables), `sedona_queries.sql` (the 17 queries, one result CSV each), `compare.py` (checks the results against MobilityDB).
- `submodules/sedona-testing/berlinmod/` holds the data, which is not committed to this repo:
  - `raw/`: the BerlinMOD downloads (`BerlinMOD_0_005_CSV_new`, `BerlinMOD_0_005_Geo_CSV`)
  - `processed/`: the CSVs written by `process.sql`
  - `out/sedona`, `out/mobilitydb`: query results, read by `compare.py`

Run from the repository root:

```sh
sedona-cli -q -f benchmarks/berlinmod/process.sql                                  # once
sedona-cli -q -f benchmarks/berlinmod/load.sql benchmarks/berlinmod/sedona_queries.sql
python3 benchmarks/berlinmod/compare.py                                            # needs out/mobilitydb
```
