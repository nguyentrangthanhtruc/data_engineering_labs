# L10 - Orchestration with Apache Airflow 3
## Họ và tên: Nguyễn Trang Thanh Trúc
# ---------------------------------------------------------------

## Step 1:
- Build, start Airflow 3.3.2 & kiểm tra health (`curl -s localhost:8080/api/v2/monitor/health`):
```
{
  "metadatabase": { "status": "healthy" },
  "scheduler": { "status": "healthy" },
  "dag_processor": { "status": "healthy" },
  "triggerer": { "status": null }
}
```
- CLI check (`af version`, `af dags list`, `af dags list-import-errors`):
```
3.3.2
taxi_monthly, taxi_report (paused)
No data found
```
=> Hệ thống Airflow 3.3.2 (LocalExecutor) đã sẵn sàng, không có import errors.

## Step 2:
### `dags/taxi_monthly.py`
#### TODO 1:
```
    default_args={
        "owner": "de-course",
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
    },
```

#### TODO 2:
```
        failures = []
        if stats["raw_rows"] < 100_000:
            failures.append(f"raw_rows too low: {stats['raw_rows']} (< 100,000)")
        if stats["rejected_pct"] > 10:
            failures.append(f"rejected_pct too high: {stats['rejected_pct']}% (> 10%)")
        if stats["days"] != stats["expected_days"]:
            failures.append(f"missing days: got {stats['days']}, expected {stats['expected_days']}")
        if not (5 <= stats["min_daily_avg_fare"] <= 100) or not (5 <= stats["max_daily_avg_fare"] <= 100):
            failures.append(
                f"daily avg fare out of range [5, 100]: "
                f"min={stats['min_daily_avg_fare']}, max={stats['max_daily_avg_fare']}"
            )
```

#### TODO 3:
```
    @task(outlets=[TAXI_DAILY_AGG])
    def publish(stats: dict) -> str:
```

#### TODO 4:
```
    month = "{{ logical_date.strftime('%Y-%m') }}"
```

#### TODO 5:
```
    raw_path = download()
    stats = aggregate(raw_path, month)
    checked = quality_check(stats)
    publish(checked)
```

### `dags/taxi_report.py`
#### TODO 6:
```
    schedule=[TAXI_DAILY_AGG],
```

## Step 3:
- Result (`af dags test taxi_monthly 2024-01-01`):
```
{'month': '2024-01', ..., 'raw_rows': 2964624, 'kept_rows': 2870091, 'rejected_pct': 3.19, 'days': 31, 'expected_days': 31, ...}
```
=> Chạy thử 1 lần độc lập thành công, `aggregate` và `quality_check` đều pass.

## Step 4:
- Unpause `taxi_report` và `taxi_monthly` → lần chạy đầu cho tháng chưa publish bị `skipped` (do exit code 99).
- Trigger thủ công `2024-01-01` (`af dags trigger taxi_monthly --logical-date 2024-01-01T00:00:00+00:00`) → `taxi_monthly` `success`, tự động kích hoạt `taxi_report` (`asset_triggered__...`).
- Result (`cat data/reports/monthly_summary.csv`):
```
month,trips,revenue_musd,revenue_per_trip,busiest_day
2024-01,2870091,78.48,27.35,2024-01-27
```
=> Data-aware scheduling qua Asset `taxi_daily_agg` hoạt động đúng.

## Step 5:
- Result (`af backfill create --dag-id taxi_monthly --from-date 2024-01-01 --to-date 2024-03-31 --reprocess-behavior completed`):
```
backfill__2024-02-01...   success
backfill__2024-03-01...   success
```
=> Cả 3 tháng (01, 02, 03/2024) chạy tuần tự (`max_active_runs=1`) và `monthly_summary.csv` có đủ 3 dòng.

## Step 6:
 DQ gate fail ngay lập tức không retry, `data/published/` không bị chạm tới và `taxi_report` không chạy.

## Step 7:
- Trigger với `{"simulate_transient_error": true}`:
```
aggregate: try 1 FAILED (RuntimeError) -> up_for_retry (20s) -> try 2 SUCCESS
```
=> Lỗi tạm thời được retry thành công theo cấu hình `retries=2, retry_delay=20s` (khác với `AirflowFailException` bỏ qua retry).

----------------------------------------------------------------------------------
## Checkpoint
1. **Component parse DAG & chạy task (LocalExecutor):** **`dag-processor`** parse file DAG mỗi 30s; **`scheduler`** chạy task dưới dạng sub-process với LocalExecutor.
2. **Tại sao dùng `logical_date` thay vì `datetime.now()`:** Để đảm bảo tính deterministic (chạy lại/backfill ra đúng dữ liệu tháng đó). Nếu dùng `now()` thì backfill toàn bộ lịch sử sẽ tải nhầm dữ liệu của tháng hiện tại.
3. **`schedule="@monthly"` trong Airflow 3 (tháng 3/2024):** Logical date là **`2024-03-01`**. Khác Airflow 2 ở chỗ Airflow 3 không còn ép ràng buộc data interval cứng theo kiểu cũ (`interval_start`/`interval_end`), mà nhấn mạnh vào `logical_date` của chính run đó.
4. **Tại sao `quality_check` raise `AirflowFailException`:** Để **fail ngay lập tức (bỏ qua retry)** vì dữ liệu bẩn retry bao nhiêu lần vẫn bẩn.
5. **`skipped` vs `upstream_failed`:** `skipped` là task chủ động bỏ qua (ví dụ exit code 99 khi tháng chưa có dữ liệu) nên không coi là lỗi; `upstream_failed` là bị chặn không chạy do task trước đó **fail**.
6. **3 run backfill xong nhanh nhưng `taxi_report` chạy ít hơn 3 lần:** Do cơ chế gom/coalescing event của Asset — nếu nhiều Asset event mới tới gần nhau khi consumer chưa kịp chạy/đang bận, Airflow có thể gom lại thành 1 lần trigger.
7. **Tại sao `publish` ghi vào file `.tmp` rồi rename:** Để đảm bảo **atomic write** — tránh trường hợp downstream đọc phải file đang ghi dở dang/hỏng.
8. **2 thứ cần đổi khi lên production:** (1) Tách computation ra cluster riêng (Spark/EMR/Databricks/Spark Connect) thay vì chạy DuckDB trong scheduler; (2) Dùng authentication thật (RBAC/OAuth) + executor phân tán (Celery/KubernetesExecutor) thay vì SimpleAuthManager không login.
