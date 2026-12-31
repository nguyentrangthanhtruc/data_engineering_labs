-- =====================================================================================
-- L11 worksheet (STARTER). Work through it in the interactive Spark SQL shell:
--     docker compose exec spark /opt/spark/bin/spark-sql
-- and in the Trino CLI for the Trino parts:
--     docker compose exec trino trino --catalog lake --schema nyc
-- Solutions: solutions/01_*.sql ... 06_*.sql
-- =====================================================================================

-- ---------- Step 2: create + load (Spark) ----------
CREATE NAMESPACE IF NOT EXISTS lake.nyc;

CREATE TEMPORARY VIEW raw_trips
USING parquet OPTIONS (path '/data/taxi/yellow_tripdata_2024-01.parquet');

-- TODO 2.1: CREATE TABLE lake.nyc.trips (...) USING iceberg with columns
--   vendor_id INT, pickup_ts TIMESTAMP_NTZ, dropoff_ts TIMESTAMP_NTZ, passenger_count BIGINT,
--   trip_distance DOUBLE, pu_location_id INT, do_location_id INT, payment_type BIGINT,
--   fare_amount DOUBLE, tip_amount DOUBLE, total_amount DOUBLE
--   partitioned by DAY of pickup_ts using a *partition transform* (hidden partitioning),
--   TBLPROPERTIES ('format-version' = '2')
CREATE TABLE lake.nyc.trips (
    vendor_id        INT,
    pickup_ts        TIMESTAMP_NTZ,
    dropoff_ts       TIMESTAMP_NTZ,
    passenger_count  BIGINT,
    trip_distance    DOUBLE,
    pu_location_id   INT,
    do_location_id   INT,
    payment_type     BIGINT,
    fare_amount      DOUBLE,
    tip_amount       DOUBLE,
    total_amount     DOUBLE
)
USING iceberg
PARTITIONED BY (days(pickup_ts))
TBLPROPERTIES ('format-version' = '2');

-- TODO 2.2: INSERT INTO lake.nyc.trips SELECT ... FROM raw_trips
--   (source columns: VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance,
--    PULocationID, DOLocationID, payment_type, fare_amount, tip_amount, total_amount)
INSERT INTO lake.nyc.trips
SELECT
    VendorID,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    PULocationID,
    DOLocationID,
    payment_type,
    fare_amount,
    tip_amount,
    total_amount
FROM raw_trips;

-- TODO 2.3: how many rows? how many partitions? (hint: the metadata table lake.nyc.trips.partitions)
SELECT count(*) FROM lake.nyc.trips;
SELECT count(*) AS partition_count FROM lake.nyc.trips.partitions;
SELECT partition, record_count, file_count FROM lake.nyc.trips.partitions ORDER BY partition;


-- ---------- Step 3: query from Trino ----------
-- TODO 3.1 (Trino): count rows; top 5 days by number of trips in January 2024
SELECT count(*) FROM trips;
SELECT CAST(pickup_ts AS date) AS day, count(*) AS trips, round(sum(total_amount)) AS revenue
FROM trips
WHERE pickup_ts >= TIMESTAMP '2024-01-01' AND pickup_ts < TIMESTAMP '2024-02-01'
GROUP BY 1 ORDER BY trips DESC LIMIT 5;

-- TODO 3.2 (Trino): EXPLAIN ANALYZE a query for ONE day. How many files/rows were read? (partition pruning)
EXPLAIN ANALYZE SELECT count(*) FROM trips
WHERE pickup_ts >= TIMESTAMP '2024-01-15' AND pickup_ts < TIMESTAMP '2024-01-16';

-- TODO 3.3 (Trino): list the snapshots:  SELECT * FROM "trips$snapshots";
SELECT snapshot_id, operation, committed_at FROM "trips$snapshots";


-- ---------- Step 4: schema evolution (Spark) ----------
-- TODO 4.1: add a column congestion_surcharge DOUBLE
ALTER TABLE lake.nyc.trips ADD COLUMN congestion_surcharge DOUBLE COMMENT 'added in step 4';

-- TODO 4.2: rename trip_distance -> trip_distance_mi
ALTER TABLE lake.nyc.trips RENAME COLUMN trip_distance TO trip_distance_mi;

-- TODO 4.3: widen vendor_id INT -> BIGINT
ALTER TABLE lake.nyc.trips ALTER COLUMN vendor_id TYPE BIGINT;

-- TODO 4.4 (Trino): DESCRIBE trips - does Trino see the changes without any refresh? Were data files rewritten?
DESCRIBE trips;


-- ---------- Step 5: partition evolution (Spark) ----------
-- TODO 5.1: ALTER TABLE ... ADD PARTITION FIELD vendor_id
ALTER TABLE lake.nyc.trips ADD PARTITION FIELD vendor_id;

-- TODO 5.2: insert the trips of 2024-01-31 23:00-24:00 again (from raw_trips) - careful with the column ORDER
INSERT INTO lake.nyc.trips
SELECT
    VendorID,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    PULocationID,
    DOLocationID,
    payment_type,
    fare_amount,
    tip_amount,
    total_amount,
    NULL AS congestion_surcharge
FROM raw_trips
WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-31 23:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP '2024-02-01 00:00:00';

-- TODO 5.3: SELECT spec_id, count(*) FROM lake.nyc.trips.files GROUP BY spec_id   -- what do you see?
SELECT spec_id, count(*) AS files, sum(record_count) AS rows FROM lake.nyc.trips.files GROUP BY spec_id;


-- ---------- Step 6: MERGE INTO (Spark) ----------
-- TODO 6.1: create lake.nyc.zone_daily (trip_date DATE, pu_location_id INT, trips BIGINT, revenue DOUBLE,
--           updated_at TIMESTAMP) partitioned by months(trip_date); fill it with Jan 1-15 aggregates
CREATE TABLE lake.nyc.zone_daily (
    trip_date       DATE,
    pu_location_id  INT,
    trips           BIGINT,
    revenue         DOUBLE,
    updated_at      TIMESTAMP
)
USING iceberg
PARTITIONED BY (months(trip_date));

INSERT INTO lake.nyc.zone_daily
SELECT
    CAST(pickup_ts AS DATE) AS trip_date,
    pu_location_id,
    count(*) AS trips,
    round(sum(total_amount), 2) AS revenue,
    current_timestamp() AS updated_at
FROM lake.nyc.trips
WHERE pickup_ts >= TIMESTAMP '2024-01-01' AND pickup_ts < TIMESTAMP '2024-01-16'
GROUP BY 1, 2;

-- TODO 6.2: MERGE the re-computed aggregates of Jan 10-20: update changed rows, insert new ones
MERGE INTO lake.nyc.zone_daily t
USING (
    SELECT
        CAST(pickup_ts AS DATE) AS trip_date,
        pu_location_id,
        count(*) AS trips,
        round(sum(total_amount), 2) AS revenue,
        current_timestamp() AS updated_at
    FROM lake.nyc.trips
    WHERE pickup_ts >= TIMESTAMP '2024-01-10' AND pickup_ts < TIMESTAMP '2024-01-21'
    GROUP BY 1, 2
) s
ON t.trip_date = s.trip_date AND t.pu_location_id = s.pu_location_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- TODO 6.3: run the MERGE again. What changed? (look at lake.nyc.zone_daily.snapshots summary)
SELECT snapshot_id, operation, summary FROM lake.nyc.zone_daily.snapshots;

-- TODO 6.4: DELETE the trips whose pickup_ts is outside January 2024
DELETE FROM lake.nyc.trips
WHERE pickup_ts < TIMESTAMP '2024-01-01' OR pickup_ts >= TIMESTAMP '2024-02-01';


-- ---------- Step 7-8: metadata tables + time travel (Spark and Trino) ----------
-- TODO 7.1: list snapshots, history, files of lake.nyc.trips
SELECT committed_at, snapshot_id, parent_id, operation, summary['total-records'] FROM lake.nyc.trips.snapshots;
SELECT * FROM lake.nyc.trips.history;
SELECT file_path, partition, record_count FROM lake.nyc.trips.files LIMIT 5;

-- TODO 7.2: count rows AS OF the first snapshot (VERSION AS OF <id>) and now
SELECT count(*) FROM lake.nyc.trips VERSION AS OF 7624722956560461405; -- replace with your first snapshot_id
SELECT count(*) FROM lake.nyc.trips;

-- TODO 7.3 (Trino): same with  SELECT count(*) FROM trips FOR VERSION AS OF <id>;
SELECT count(*) FROM trips FOR VERSION AS OF 7624722956560461405; -- replace with your first snapshot_id


-- ---------- Step 9: maintenance (Spark) ----------
-- TODO 9.1: 8 tiny INSERTs into zone_daily for 2024-02-01 -> check file_count in .partitions
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 1, 10, 100.0, current_timestamp());
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 2, 10, 100.0, current_timestamp());
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 3, 10, 100.0, current_timestamp());
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 4, 10, 100.0, current_timestamp());
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 5, 10, 100.0, current_timestamp());
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 6, 10, 100.0, current_timestamp());
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 7, 10, 100.0, current_timestamp());
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 8, 10, 100.0, current_timestamp());
SELECT partition, file_count FROM lake.nyc.zone_daily.partitions;

-- TODO 9.2: CALL lake.system.rewrite_data_files(...)       -> file_count again
CALL lake.system.rewrite_data_files(table => 'lake.nyc.zone_daily');
SELECT partition, file_count FROM lake.nyc.zone_daily.partitions;

-- TODO 9.3: CALL lake.system.expire_snapshots(...) keeping only the last snapshot
CALL lake.system.expire_snapshots(table => 'lake.nyc.zone_daily', retain_last => 1);

-- TODO 9.4: time travel to an expired snapshot - what happens?
SELECT count(*) FROM lake.nyc.zone_daily VERSION AS OF <expired_snapshot_id>; -- fails because snapshot expired
