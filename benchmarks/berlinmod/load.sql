-- Loads the processed BerlinMOD CSVs in submodules/sedona-testing/berlinmod/processed into SedonaDB tables, with the
-- geometries parsed. Run from the repository root, for example:
--   target/debug/sedona-cli -f benchmarks/berlinmod/load.sql -c "SELECT COUNT(*) FROM Trips"
--
-- All times (Trips.tstart, Trips.tend, Instants.instant, Periods.pstart, Periods.pend) are
-- epoch seconds, and the M value of every trip is the time, so they can be compared directly.

CREATE EXTERNAL TABLE vehicles_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/vehicles.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE trips_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/trips.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE licences_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/licences.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE instants_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/instants.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE periods_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/periods.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE points_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/points.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE regions_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/regions.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');
CREATE EXTERNAL TABLE streets_csv STORED AS CSV LOCATION 'submodules/sedona-testing/berlinmod/processed/streets.csv'
  OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '10000000');

CREATE TABLE Vehicles AS SELECT * FROM vehicles_csv;
CREATE TABLE Trips AS
  SELECT vehicleid, tripid, tstart, tend, ST_GeomFromWKT(trip) AS trip FROM trips_csv;
CREATE TABLE Licences AS SELECT * FROM licences_csv;
CREATE TABLE Instants AS SELECT * FROM instants_csv;
CREATE TABLE Periods AS SELECT * FROM periods_csv;
CREATE TABLE Points AS SELECT id, ST_GeomFromWKT(geom) AS geom FROM points_csv;
CREATE TABLE Regions AS SELECT id, ST_GeomFromWKT(geom) AS geom FROM regions_csv;
CREATE TABLE Streets AS SELECT id, vmax, ST_GeomFromWKT(geom) AS geom FROM streets_csv;

-- The "1" and "2" subsets used by the queries: the first 10, and the next 10 of the 100
-- query rows (as in the MobilityDB BerlinMOD scripts)
CREATE VIEW Licences1 AS SELECT * FROM Licences WHERE id <= 10;
CREATE VIEW Licences2 AS SELECT * FROM Licences WHERE id > 10 AND id <= 20;
CREATE VIEW Instants1 AS SELECT * FROM Instants WHERE id <= 10;
CREATE VIEW Periods1 AS SELECT * FROM Periods WHERE id <= 10;
CREATE VIEW Points1 AS SELECT * FROM Points WHERE id <= 10;
CREATE VIEW Regions1 AS SELECT * FROM Regions WHERE id <= 10;
