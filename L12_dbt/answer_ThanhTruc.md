# L12 - Dimensional modeling with dbt: an Olist star schema
## Họ và tên: Nguyễn Trang Thanh Trúc
# ---------------------------------------------------------------

## Step 1:
- Start Postgres (Olist) & cài `dbt-core` + `dbt-postgres` trong `.venv`:
```
docker compose up -d
docker compose exec postgres psql -U olist -c "\dt"   # 6 tables: customers ... order_payments
dbt --version                                         # Core 1.12.x, postgres 1.11.x
```
=> Postgres và môi trường dbt đã sẵn sàng.

## Step 2:
- Explore project (`cd olist_dbt && dbt debug`):
```
All checks passed!
```
=> Đã đọc `dbt_project.yml`, `profiles.yml`, `macros/generate_schema_name.sql` và `models/staging/_sources.yml`.

## Step 3:
- Seeds & source freshness (`dbt seed && dbt source freshness`):
  - Lần đầu: 2 seeds load vào schema `seeds`; tất cả source báo **ERROR STALE** vì dữ liệu gốc có `updated_at` từ 2016–2018.
  - Sau khi `UPDATE orders SET order_status='shipped' ...`:
```
PASS freshness of olist.orders
```
=> Trigger cập nhật `updated_at` của `orders` về hiện tại nên `olist.orders` chuyển sang `PASS`, các bảng còn lại vẫn stale.

## Step 4: Staging models
Hoàn thành 3 file TODO trong `models/staging/`:

### `stg_olist__sellers.sql`
```
select
    seller_id,
    lpad(seller_zip_code_prefix::text, 5, '0') as seller_zip_code_prefix,
    initcap(trim(seller_city))                 as seller_city,
    upper(trim(seller_state))                  as seller_state,
    updated_at
from {{ source('olist', 'sellers') }}
```

### `stg_olist__order_items.sql`
```
select
    order_id || '-' || order_item_id as order_item_key,
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date              as shipping_limit_at,
    price::numeric(12, 2)            as price,
    freight_value::numeric(12, 2)    as freight_value,
    updated_at
from {{ source('olist', 'order_items') }}
```

### `stg_olist__order_payments.sql`
```
select
    order_id || '-' || payment_sequential as order_payment_key,
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value::numeric(12, 2)         as payment_value,
    updated_at
from {{ source('olist', 'order_payments') }}
```

- Build (`dbt build --select staging`):
=> Tạo xong các view chuẩn hóa trong schema `staging` (chỉ rename/cast/clean, không join, không aggregate).

## Step 5: Intermediate models
Hoàn thành `models/intermediate/int_order_payments_summary.sql` (materialized: `ephemeral`):

```
select
    order_id,
    count(*)                                                   as payment_count,
    sum(payment_value)                                         as payment_value,
    max(payment_installments)                                  as max_installments,
    (array_agg(payment_type order by payment_value desc))[1]   as main_payment_type
from {{ ref('stg_olist__order_payments') }}
group by 1
```
=> Không tạo bảng vật lý trong DB mà được inline thành CTE tại các model `ref()` tới nó.

## Step 6: Marts (star schema)
Hoàn thành 2 file TODO trong `models/marts/`:

### `dim_sellers.sql`
```
select
    s.seller_id              as seller_key,
    s.seller_zip_code_prefix,
    s.seller_city,
    s.seller_state,
    b.state_name             as seller_state_name,
    b.region                 as seller_region
from {{ ref('stg_olist__sellers') }} s
left join {{ ref('brazil_states') }} b
    on s.seller_state = b.state_code
```

### `fact_orders.sql`
```
select
    o.order_id,
    o.customer_id                                                              as customer_key,
    to_char(o.purchased_at, 'YYYYMMDD')::int                                   as order_date_key,
    o.order_status,
    o.purchased_at,
    o.approved_at,
    o.delivered_to_customer_at,
    o.estimated_delivery_at,
    coalesce(i.item_count, 0)                                                  as item_count,
    coalesce(i.seller_count, 0)                                                as seller_count,
    coalesce(i.items_value, 0)                                                 as items_value,
    coalesce(i.freight_value, 0)                                               as freight_value,
    coalesce(p.payment_value, 0)                                               as payment_value,
    coalesce(p.payment_count, 0)                                               as payment_count,
    p.main_payment_type,
    coalesce(p.max_installments, 0)                                            as max_installments,
    case
        when o.delivered_to_customer_at is not null
        then round((extract(epoch from (o.delivered_to_customer_at - o.purchased_at)) / 86400.0)::numeric, 2)
    end                                                                        as delivery_days,
    case
        when o.delivered_to_customer_at is not null
        then o.delivered_to_customer_at::date > (o.estimated_delivery_at::date + {{ var('late_threshold_days') }})
    end                                                                        as is_late
from {{ ref('stg_olist__orders') }} o
left join {{ ref('int_order_items_summary') }} i
    on o.order_id = i.order_id
left join {{ ref('int_order_payments_summary') }} p
    on o.order_id = p.order_id
```

- Result (`dbt build`):
```
Finished running 2 seeds, 1 snapshot, 6 table models, 61 data tests, 6 view models
Done. PASS=76 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=76
```
=> Star schema đầy đủ (`fact_orders`, `fact_order_items`, `dim_customers`, `dim_products`, `dim_sellers`, `dim_date`) build và pass toàn bộ 76 node.

## Step 7: Tests (custom generic & singular)
### `tests/generic/positive_value.sql` (custom generic test)
```
{% test positive_value(model, column_name, allow_zero=true) %}
select *
from {{ model }}
where {{ column_name }} is not null
  and (
      {% if allow_zero %}
          {{ column_name }} < 0
      {% else %}
          {{ column_name }} <= 0
      {% endif %}
  )
{% endtest %}
```

### `tests/assert_payments_match_order_value.sql` (singular test)
```
{{ config(warn_if='>0', error_if='>50') }}

select
    order_id,
    items_value,
    freight_value,
    payment_value,
    abs(payment_value - (items_value + freight_value)) as diff
from {{ ref('fact_orders') }}
where item_count > 0
  and abs(payment_value - (items_value + freight_value)) > 0.05
```

- Test bắt lỗi dữ liệu âm (`UPDATE order_items SET price = -price ...` rồi `dbt build --select stg_olist__order_items+`):
```
FAIL 2 positive_value_stg_olist__order_items_price ....... [FAIL 2]
SKIP relation marts.fact_order_items ..................... [SKIP]
SKIP relation marts.fact_orders due to ephemeral model status 'skipped'
```
=> `dbt build` chặn ngay khi test fail nên dữ liệu bẩn không lọt xuống `marts`. Sau đó sửa lại `abs(price)` để dữ liệu sạch.

## Step 8: Documentation and lineage
- Chạy `dbt docs generate && dbt docs serve --port 8081` (http://localhost:8081).
=> Xem được mô tả từng model/column/test và biểu đồ lineage DAG từ `sources` -> `staging` -> `intermediate` -> `marts`.

## Step 9: CI target
- Chạy `dbt build --target ci`:
```
Done. PASS=76 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=76
```
=> Nhờ nhánh `target.name == 'ci'` trong `macros/generate_schema_name.sql`, các bảng được build vào `ci_staging`, `ci_marts`, `ci_seeds`, `ci_snapshots` mà không ghi đè schema production.

----------------------------------------------------------------------------------
## Checkpoint
1.** `fact_orders` có grain là **1 dòng / đơn hàng (order)**; `fact_order_items` có grain là **1 dòng / dòng sản phẩm trong đơn (order line)**. Cần cả hai để vừa trả lời các câu hỏi cấp đơn hàng (doanh thu thực trả, giao trễ, số lần thanh toán) không bị nhân bản, vừa phân tích chi tiết theo sản phẩm/người bán.
2. ** Nếu join trực tiếp `orders -> order_items -> order_payments` (hai quan hệ 1-N cùng lúc) sẽ bị **fan-out / Cartesian product**, khiến doanh thu (`payment_value` / `items_value`) bị nhân lên sai lệch.
3. 
   - `staging` dùng **view** vì chỉ rename/cast nhẹ, luôn phản ánh dữ liệu mới và không tốn dung lượng lưu trữ.
   - `intermediate` dùng **ephemeral** để chia nhỏ logic cho dễ đọc mà không làm rác DB bằng bảng trung gian.
   - `marts` dùng **table** để BI/người dùng cuối query nhanh. Khi bảng fact quá lớn (hàng trăm triệu dòng) khiến full refresh chậm/tốn kém thì chuyển sang **`incremental`**.
4. ** `ref()` giúp dbt tự xây **DAG (thứ tự chạy)**, vẽ lineage graph, và tự đổi tên schema theo môi trường/target (`dev`, `ci`, `prod`) mà không cần sửa SQL.
5. ** Trong Olist mỗi đơn tạo ra một `customer_id` mới, nên để đếm người mua duy nhất (unique shoppers) phải dùng **`customer_unique_id`**. Muốn dựng customer dimension cấp con người thì `group by customer_unique_id` (lấy thông tin mới nhất/đại diện).
6. ** Pipeline **không hẳn bị hỏng** — bảng tham chiếu/thay đổi chậm (`customers`, `products`, `sellers`) ít có bản ghi mới nên dễ quá ngưỡng freshness ngắn. Cần cấu hình ngưỡng `warn_after` / `error_after` dài hơn (hoặc tắt freshness check chặt) cho các bảng thay đổi chậm.
7. ** **Generic test** là test tái sử dụng được cho nhiều model/cột qua YAML (`unique`, `not_null`, `positive_value`). **Singular test** là 1 câu SQL kiểm tra nghiệp vụ đặc thù chỉ dùng cho 1 tình huống cụ thể. Kiểm tra `payments = items + freight` là logic riêng của `fact_orders` nên viết **singular test** (`assert_payments_match_order_value.sql`).
8. ** Giải quyết bài toán **SCD Type 2 (lưu lịch sử thay đổi theo thời gian)** của thông tin khách hàng. dbt tự thêm các cột metadata như **`dbt_scd_id`**, **`dbt_updated_at`**, **`dbt_valid_from`**, **`dbt_valid_to`**.
