# L11 - Lakehouse with Apache Iceberg: Spark writes, Trino reads
## Họ và tên: Nguyễn Trang Thanh Trúc
# ---------------------------------------------------------------

## Step 1:
- Start SeaweedFS, Iceberg REST catalog & Spark (`docker compose up -d`).
- Check bucket & REST catalog:
```
created bucket warehouse
curl -s localhost:8181/v1/config  ->  {"defaults":{},"overrides":{},"endpoints":[...]}
```
=> Object store (SeaweedFS :8333, UI :8888), Iceberg REST catalog (:8181) và Spark SQL đều đã sẵn sàng.

## Step 2: Create a partitioned Iceberg table and load a month (Spark)
### TODO 2.1:
```
CREATE NAMESPACE IF NOT EXISTS lake.nyc;

CREATE TEMPORARY VIEW raw_trips
USING parquet OPTIONS (path '/data/taxi/yellow_tripdata_2024-01.parquet');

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
```

### TODO 2.2: 
```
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
```

### TODO 2.3: Đếm số dòng & kiểm tra partitions
```
SELECT count(*) FROM lake.nyc.trips;
SELECT partition, record_count, file_count FROM lake.nyc.trips.partitions ORDER BY partition LIMIT 10;
```
- **Result:**
```
2964624
{"pickup_ts_day":2002-12-31}    2       1
{"pickup_ts_day":2009-01-01}    3       1
{"pickup_ts_day":2023-12-31}    10      1
{"pickup_ts_day":2024-01-01}    81013   1
{"pickup_ts_day":2024-01-02}    75519   1
```
=> Đã load 2,964,624 dòng vào Iceberg v2 table với hidden partitioning theo ngày. Dữ liệu thô TLC có lẫn một số chuyến lỗi từ năm 2002, 2009, 2023 (sẽ xóa ở Step 6).

## Step 3: Query the same table from Trino
### TODO 3.1
```
SELECT count(*) FROM trips;
SELECT CAST(pickup_ts AS date) AS day, count(*) AS trips, round(sum(total_amount)) AS revenue
FROM trips
WHERE pickup_ts >= TIMESTAMP '2024-01-01' AND pickup_ts < TIMESTAMP '2024-02-01'
GROUP BY 1 ORDER BY trips DESC LIMIT 5;
```

### TODO 3.2
```
EXPLAIN ANALYZE SELECT count(*) FROM trips
WHERE pickup_ts >= TIMESTAMP '2024-01-15' AND pickup_ts < TIMESTAMP '2024-01-16';
```
- **Result:** `Input: 77,033 rows` (chỉ đọc đúng **1 partition** thay vì quét cả ~3 triệu dòng).

### TODO 3.3
```
SELECT snapshot_id, operation, committed_at FROM "trips$snapshots";
```
=> Hai engine (Spark ghi, Trino đọc) dùng chung 1 bảng Iceberg qua REST catalog mà không cần copy dữ liệu.

## Step 4: Schema evolution (Spark -> Trino)
### TODO 4.1, 4.2, 4.3 (Spark)
```
ALTER TABLE lake.nyc.trips ADD COLUMN congestion_surcharge DOUBLE COMMENT 'added in step 4';
ALTER TABLE lake.nyc.trips RENAME COLUMN trip_distance TO trip_distance_mi;
ALTER TABLE lake.nyc.trips ALTER COLUMN vendor_id TYPE BIGINT;
DESCRIBE TABLE lake.nyc.trips;
```
### TODO 4.4 (Trino)
```
DESCRIBE trips;
```
=> Trino thấy ngay schema mới mà không cần refresh. Không có data file nào bị viết lại vì Iceberg quản lý cột theo **column ID** (thay đổi chỉ ở tầng metadata). Các file cũ tự trả về `NULL` cho `congestion_surcharge`.

## Step 5: Partition evolution (Spark)
### TODO 5.1, 5.2, 5.3
```
ALTER TABLE lake.nyc.trips ADD PARTITION FIELD vendor_id;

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

SELECT spec_id, count(*) AS files, sum(record_count) AS rows
FROM lake.nyc.trips.files
GROUP BY spec_id;
```
- **Result:**
```
1       2       3061          <- file mới: partition theo day VÀ vendor_id
0       35      2964624       <- file cũ: giữ nguyên layout cũ (chỉ day), không viết lại
```
=> Iceberg hỗ trợ partition evolution không cần rewrite dữ liệu cũ; query tự plan riêng theo từng `spec_id`.

## Step 6: MERGE INTO (upserts) and DELETE (Spark)
### TODO 6.1: 
```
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
```

### TODO 6.2 & 6.3
```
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
```
- **Result:**
```
rows_before_merge: 3351  max_day 2024-01-15
rows_after_merge:  4484  max_day 2024-01-20
snapshots:  append (added 3351) | overwrite (added 4484, deleted 3351)
```
=> `overwrite` snapshot thể hiện cơ chế **copy-on-write** (viết lại data file của partition tháng 1). Chạy lại `MERGE` lần 2 không phát sinh thêm dòng mới (idempotent).

### TODO 6.4:
```
DELETE FROM lake.nyc.trips
WHERE pickup_ts < TIMESTAMP '2024-01-01' OR pickup_ts >= TIMESTAMP '2024-02-01';
```

## Step 7: Metadata tables and time travel (Spark & Trino)
### TODO 7.1, 7.2 
```
SELECT committed_at, snapshot_id, parent_id, operation, summary['total-records']
FROM lake.nyc.trips.snapshots;
SELECT * FROM lake.nyc.trips.history;
SELECT file_path, partition, record_count FROM lake.nyc.trips.files LIMIT 5;

SELECT count(*) FROM lake.nyc.trips;                                    -- 2967667
SELECT count(*) FROM lake.nyc.trips VERSION AS OF 7624722956560461405;  -- 2964624 (thay bằng snapshot_id thật)
```
### TODO 7.3 
```
SELECT count(*) FROM trips FOR VERSION AS OF 7624722956560461405;
```
=> Time travel đọc lại chính xác trạng thái bảng ở snapshot cũ mà không tốn thêm thao tác khôi phục vật lý.

## Step 8: Maintenance (Spark)
### TODO 9.1, 9.2, 9.3, 9.4 (trong `worksheet.sql`)
```
-- 9.1: 8 tiny INSERTs vào zone_daily ngày 2024-02-01 -> file_count = 8 ("small files problem")
INSERT INTO lake.nyc.zone_daily VALUES (DATE '2024-02-01', 1, 10, 100.0, current_timestamp());
-- ... (lặp lại 8 lần)
SELECT partition, file_count FROM lake.nyc.zone_daily.partitions;

-- 9.2: Compaction
CALL lake.system.rewrite_data_files(table => 'lake.nyc.zone_daily');
-- Result: rewritten_data_files_count = 8, added_data_files_count = 1

-- 9.3: Expire snapshots (chỉ giữ lại snapshot mới nhất)
CALL lake.system.expire_snapshots(table => 'lake.nyc.zone_daily', retain_last => 1);
-- Result: deleted_data_files_count ..., deleted_manifest_lists_count ...
```
=> Sau `expire_snapshots`, **time travel về snapshot đã hết hạn sẽ báo lỗi** vì metadata và data file cũ đã bị dọn dẹp để tiết kiệm dung lượng.

----------------------------------------------------------------------------------
## Checkpoint
1. Catalog lưu **con trỏ (pointer)** tới file `metadata.json` hiện tại của bảng. Khi 2 writer race, commit dùng **atomic swap (compare-and-swap)**: writer nào commit sau bị xung đột phải đọc lại `metadata.json` mới nhất, rebase/retry hoặc fail nếu xung đột dữ liệu.
2.  Iceberg tự áp transform `days(pickup_ts)` ở tầng metadata nên khi user filter `pickup_ts` nó vẫn tự prune partition. Với Hive (`PARTITIONED BY (pickup_date)`), user filter theo `pickup_ts` sẽ **không prune được partition** (full table scan).
3.  Iceberg theo dõi cột bằng **column ID** bất biến; còn Hive/Parquet thường dựa vào **tên hoặc vị trí cột**, nên rename làm dữ liệu cũ bị đọc sai hoặc biến thành `NULL`.
4. Iceberg plan riêng từng `spec_id`: với file `spec_id = 0` (chỉ partition theo `day`) sẽ lọc partition theo ngày rồi filter `vendor_id = 2` bên trong; với file `spec_id = 1` (`day + vendor_id`) sẽ prune trực tiếp theo cả ngày và `vendor_id = 2`.
5. * Do mặc định dùng **copy-on-write (CoW)** nên Iceberg viết lại nguyên file Parquet của partition tháng 1. Nếu đổi sang **`merge-on-read` (MoR)**, Iceberg chỉ ghi thêm file dữ liệu mới và file **delete files** nhỏ (tối ưu cho ghi nhanh, đọc sẽ phải merge khi query).
6. ** `expire_snapshots` xóa các **snapshot cũ** (kèm metadata/data file chỉ thuộc snapshot đó) để giới hạn lịch sử time travel. `remove_orphan_files` xóa các **file rác (mồ côi)** trên storage không còn được bất kỳ metadata/snapshot nào tham chiếu tới (ví dụ do job bị crash giữa chừng).
7. ** Mọi ghi chép đều viết file mới xong xuôi rồi mới **chuyển con trỏ `metadata.json` một cách nguyên tử (atomic pointer swap)** trên REST catalog. Trino luôn đọc đúng 1 snapshot nhất quán đã commit.
