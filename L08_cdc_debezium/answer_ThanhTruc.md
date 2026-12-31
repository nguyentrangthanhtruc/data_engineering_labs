# L08 - Change Data Capture with Debezium: Postgres -> Kafka
## Họ và tên: Nguyễn Trang Thanh Trúc
# ---------------------------------------------------------------

## Step 1:
- Result
=> `wal_level = logical`, `count = 5000` (Postgres đã sẵn sàng cho logical decoding)

## Step 2:
- Result
"class": "io.debezium.connector.postgresql.PostgresConnector"
[]
=> Thấy `io.debezium.connector.postgresql.PostgresConnector` trong `/connector-plugins`; `/connectors` ban đầu trả về `[]`

## Step 3:
- Connector status & topic offsets:

```json
{
    "name": "olist-postgres",
    "connector": {
        "state": "RUNNING",
        "worker_id": "connect:8083"
    },
    "tasks": [
        {
            "id": 0,
            "state": "RUNNING",
            "worker_id": "connect:8083"
        }
    ],
    "type": "source"
}
```

```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic olist.public.orders
```
**Result**:

olist.public.customers
olist.public.order_items
olist.public.order_payments
olist.public.orders
olist.public.products
olist.public.sellers

olist.public.orders:0:5000

max message: 
```{"order_id":"183e77f7..."}   {"before":null,"after":{"order_id":"183e77f7...","order_status":"delivered","order_purchase_timestamp":1493929206000000},"source":{"connector":"postgresql","snapshot":"first_in_data_collection","table":"orders","txId":829,"lsn":40271424},"op":"r","ts_ms":1767187200000}```

## Step 4
### TODO 3: subscribe to `topic`
    consumer.subscribe([topic])
### TODO 1: a DELETE is followed by a *tombstone* (msg.value() is None). Count it in ops["tombstone"], print it, and `continue`
 (json.loads(None) would crash).
```
            if msg.value() is None:
                ops["tombstone"] += 1
                print(f"  TOMBSTONE key={key}")
                continue
```
# TODO 2: apply the change to `mirror` (dict key -> row):
            #   op r/c/u -> store the `after` image;  op d -> remove the key
            if op in ("r", "c", "u"):
                mirror[key] = after
            elif op == "d":
                mirror.pop(key, None)

=> **Result**:
```
[CREATE        ] lsn=44054472 txId=837 key={"order_id":"4332..."}
    after : {order_id=4332..., order_status=created, ...}
[UPDATE        ] lsn=44072536 txId=838 key={"order_id":"4332..."}
    before: null
    after : {..., order_status=approved, ...}
[UPDATE        ] lsn=44089120 txId=839 key={"order_id":"4332..."}
    before: {..., order_status=approved, ...}
    after : {..., order_status=invoiced, ...}
[DELETE        ] lsn=44102448 txId=840 key={"order_id":"4332..."}
    before: {..., order_status=invoiced, ...}
  TOMBSTONE key={"order_id":"4332..."}
```

## Step 5
- Replica result:
```
   slot_name    | active | retained_wal 
----------------+--------+--------------
 debezium_olist | f      | 16 kB
(1 row)
```
- Consumer log
```
[UPDATE        ] ... key={"order_id":"..."} (order_status=canceled)
[UPDATE        ] ... key={"order_id":"..."} (order_status=canceled)
[UPDATE        ] ... key={"order_id":"..."} (order_status=canceled)
```

## Step 6
```
{
    "offsets": [
        {
            "partition": { "server": "olist" },
            "offset": { "lsn": 44102448, "txId": 840 }
        }
    ]
}
```
-----------------------------------------------------------------------
## Checkpoint
1. **Log-based CDC vs `updated_at` polling (L04):** Bắt được `DELETE` (hard delete), bắt được mọi thay đổi trung gian, và giảm tải source DB / giữ đúng thứ tự giao dịch.
2. **Ý nghĩa `op` (`r`, `c`, `u`, `d`):** `r` = snapshot (chỉ xuất hiện lúc đầu), `c` = `INSERT`, `u` = `UPDATE`, `d` = `DELETE`.
3. **`before` null ở UPDATE 1, có ở UPDATE 2 & chi phí `REPLICA IDENTITY FULL`:** Mặc định chỉ ghi PK nên `before: null`; đổi sang `FULL` ghi cả dòng cũ. Chi phí: tăng dung lượng WAL, tốn I/O đĩa & băng thông.
4. **Tombstone:** Message có `key` = PK và `value = null` gửi sau `DELETE` để phục vụ **log compaction** (báo Kafka xóa các bản ghi cũ của key đó).
5. **Offset lưu ở đâu:** Debezium lưu trong topic **`_connect_offsets`**; Postgres theo dõi qua **replication slot** (`debezium_olist`).
6. **Xóa connector nhưng quên drop slot:** Postgres giữ WAL mãi mãi không dọn → đầy ổ cứng/crash DB.
7. **Mỗi bảng 1 topic & key là PK:** Tách topic để dễ quản lý schema/retention/scale; key là PK để giữ thứ tự theo dòng và hỗ trợ log compaction.
8. **`DELETE` có `ON DELETE CASCADE`:** Tạo **`1 + N_items + N_payments`** cặp delete event (`d` + tombstone) ở đúng 3 topic: `orders`, `order_items`, `order_payments`.



    
 




