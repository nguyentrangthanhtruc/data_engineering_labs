# L09 - Spark Structured Streaming: Wikimedia edits -> Kafka -> windowed counts -> Parquet
## Họ và tên: Nguyễn Trang Thanh Trúc
# ---------------------------------------------------------------

## Step 1:
- Start Kafka & Spark, create topic `wikimedia.recentchange` (3 partitions, RF=1)
```
Created topic wikimedia.recentchange.
```
=> Kafka & Spark container đã sẵn sàng, topic `wikimedia.recentchange` tạo thành công với 3 partitions.

## Step 2 (2a live / 2b offline fallback):
- Result (producer log):
```
100 events sent (26.7/s), last wiki=enwiki
```
- Peek 1 message từ topic:
```json
{
  "id": ...,
  "type": "edit",
  "wiki": "enwiki",
  "bot": false,
  "timestamp": 1790181300,
  "length": {"old": 1200, "new": 1250}
}
```
=> Stream event đã đổ vào Kafka ổn định (~25-45 events/s), `timestamp` là epoch seconds (event time).

## Step 3:
### TODO 1 & TODO 2: Parse JSON + filter null + `event_time` & `bytes_changed`
```python
events = (raw
          .select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
          .select("e.*")
          .filter(F.col("wiki").isNotNull() & F.col("timestamp").isNotNull())
          .withColumn("event_time", F.timestamp_seconds("timestamp"))
          .withColumn(
              "bytes_changed",
              F.coalesce(F.col("length.new"), F.lit(0)) - F.coalesce(F.col("length.old"), F.lit(0))
          ))
```

### TODO 3: Watermark 2 minutes + 1-minute tumbling window by `wiki`
```python
counts = (events
          .withWatermark("event_time", "2 minutes")
          .groupBy(
              F.window("event_time", "1 minute"),
              F.col("wiki")
          )
          .agg(
              F.count("*").alias("edits"),
              F.sum(F.when(F.col("bot") == True, 1).otherwise(0)).alias("bot_edits"),
              F.sum("bytes_changed").alias("bytes_changed")
          )
          .select(
              F.col("window.start").alias("window_start"),
              F.col("window.end").alias("window_end"),
              "wiki", "edits", "bot_edits", "bytes_changed"
          ))
```

### TODO 4: Parquet sink (`append`, trigger 30s, partition by `dt`)
```python
parquet_q = (counts
             .withColumn("dt", F.to_date("window_start"))
             .writeStream
             .format("parquet")
             .outputMode("append")
             .option("path", OUT)
             .option("checkpointLocation", f"{CKPT}/wiki_counts_parquet")
             .partitionBy("dt")
             .trigger(processingTime="30 seconds")
             .start())
```

### TODO 5: Console sink (`update`, `edits >= 20`, `truncate=false`, trigger 30s)
```python
console_q = (counts
             .filter(F.col("edits") >= 20)
             .writeStream
             .format("console")
             .outputMode("update")
             .option("truncate", "false")
             .option("checkpointLocation", f"{CKPT}/wiki_counts_console")
             .trigger(processingTime="30 seconds")
             .start())
```

*Result* (console output mỗi 30s):
```
-------------------------------------------
Batch: 0
-------------------------------------------
+-------------------+-------------------+------------+-----+---------+-------------+
|window_start       |window_end         |wiki        |edits|bot_edits|bytes_changed|
+-------------------+-------------------+------------+-----+---------+-------------+
|2026-09-23 16:35:00|2026-09-23 16:36:00|zhwikisource|238  |238      |152557       |
|2026-09-23 16:35:00|2026-09-23 16:36:00|enwiki      |94   |8        |8336         |
|2026-09-23 16:35:00|2026-09-23 16:36:00|wikidatawiki|153  |73       |35692        |
+-------------------+-------------------+------------+-----+---------+-------------+
```
=> Spark đọc từ Kafka, gom window 1 phút theo `event_time` và in kết quả mỗi 30 giây.

## Step 4:
- Result (`find output -name "*.parquet" | head`):
```
# ~3 phút đầu: trống
# Sau ~3-4 phút:
output/wiki_counts/dt=2026-09-23/part-00000-...c000.snappy.parquet
```
=> Do dùng `append` mode, Spark chỉ ghi Parquet khi watermark (`max_event_time - 2m`) vượt qua `window_end` (đảm bảo window không còn thay đổi). Còn console dùng `update` mode nên in ngay mỗi khi count thay đổi.

## Step 5:
- Result (`cat checkpoints/wiki_counts_parquet/offsets/...`):
```
v1
{"batchWatermarkMs":1790181329000,"batchTimestampMs":1790181480013,"conf":{...}}
{"wikimedia.recentchange":{"0":2992,"1":2054,"2":2074}}
```
=> `offsets/N` ghi trước khi chạy batch N, `commits/N` ghi sau khi batch thành công, `state/` lưu trạng thái window chưa chốt.

## Step 6:
- Kill & restart Spark (`docker compose restart spark`), chạy lại job → batch tiếp theo **không phải** `Batch: 0` (mà là `Batch: 6`, v.v.) và vẫn nhận đủ event trong lúc downtime.
- Result (`check_output.py`):
```
rows: 83   files: 7
Top 10 wikis by edits:
|wiki        |edits|bot_edits|bot_pct|
|commonswiki |660  |440      |66.7   |
|zhwikisource|419  |419      |100.0  |
|wikidatawiki|288  |146      |50.7   |
|enwiki      |177  |10       |5.6    |
duplicate (window_start, wiki) rows: 0
```
=> Không mất dữ liệu, không trùng lặp (`duplicate = 0`, exactly-once nhờ `_spark_metadata`).

----------------------------------------------------------------------------------
## Checkpoint
1. **Kafka record `timestamp` vs event's `timestamp`:** Kafka timestamp là lúc message **tới broker** (processing/ingestion time); event's `timestamp` là lúc sự kiện **thực sự xảy ra** (event time). Dùng event's `timestamp` để gom window đúng thời điểm phát sinh.
2. **Watermark 2 phút: edit lúc 16:31:10 đến lúc 16:36:00 khi max event time = 16:35:50:** **Không được đếm** vì watermark = `16:35:50 - 2p = 16:33:50 > 16:31:10` (dữ liệu đến quá trễ). Nếu watermark là **10 phút** (`16:25:50`) thì **có** được đếm.
3. **Tại sao windowed aggregation không có watermark không dùng được `append` mode:** Vì không có watermark thì window không bao giờ "đóng/chốt" được, Spark không biết khi nào kết quả cuối cùng mới sẵn sàng để ghi.
4. **Dùng chung checkpoint directory cho 2 query / đổi aggregation giữ checkpoint cũ:** Sẽ bị lỗi/xung đột offset và state vì mỗi query phải có checkpoint riêng. Đổi aggregation (thêm/bớt cột) dùng checkpoint cũ sẽ lỗi mismatch state schema.
5. **`startingOffsets=earliest` có đọc lại từ đầu khi restart không:** **Không.** `startingOffsets` chỉ có tác dụng ở lần chạy **đầu tiên**; khi restart, checkpoint luôn được ưu tiên dùng trước.
6. **Tại sao Parquet sink đạt exactly-once dù Kafka chỉ at-least-once:** Spark ghi log `_spark_metadata` kèm các file Parquet đã commit thành công; khi reader đọc sẽ bỏ qua mọi file rác/dở dang không nằm trong log.
7. **`maxOffsetsPerTrigger` bảo vệ khỏi điều gì sau downtime dài:** Chống **quá tải bộ nhớ (OOM) / nghẽn micro-batch** khi dồn quá nhiều message tồn đọng trong Kafka cùng một lúc bằng cách giới hạn số record đọc mỗi batch.
