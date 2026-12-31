# L07 - Apache Kafka: KRaft cluster, producers, consumer groups, failures
## Họ và tên: Nguyễn Trang Thanh Trúc
# ---------------------------------------------------------------

## Step 1:
- Result

```
Topic: orders   TopicId: 3vf4XevcSlyREPJb_ZWUig PartitionCount: 6       ReplicationFactor: 3    Configs: min.insync.replicas=2
        Topic: orders   Partition: 0    Leader: 3       Replicas: 3,1,2 Isr: 3,1,2      Elr:    LastKnownElr:
        Topic: orders   Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 1,2,3      Elr:    LastKnownElr:
        Topic: orders   Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,3,1      Elr:    LastKnownElr:
        Topic: orders   Partition: 3    Leader: 3       Replicas: 3,2,1 Isr: 3,2,1      Elr:    LastKnownElr:
        Topic: orders   Partition: 4    Leader: 2       Replicas: 2,1,3 Isr: 2,1,3      Elr:    LastKnownElr:
        Topic: orders   Partition: 5    Leader: 1       Replicas: 1,3,2 Isr: 1,3,2      Elr:    LastKnownElr:
```

## Step 2
- Terminal B (message):

```
>user1:NguyenTrang, user2:Thanh, user3:Truc
>user1:NguyenTrang, user2:ThanhTruc, user1:Truc
>user1:NguyenTrang
>user2:ThanhTruc
>user1:again
```
- Terminal A (log):

```
Partition:0     Offset:0        user1   NguyenTrang, user2:Thanh, user3:Truc
Partition:0     Offset:1        user1   NguyenTrang, user2:ThanhTruc, user1:Truc
Partition:0     Offset:2        user1   NguyenTrang
Partition:2     Offset:0        user2   ThanhTruc
Partition:0     Offset:3        user1   again
```
=> All user1 is on partition 0

## Step 3
###  TODO 1: set "acks" from the function argument (0, 1 or all)
       "acks: acks, 
###  TODO 2: enable idempotence ("enable.idempotence") - only valid with acks=all
        "enable.idempotence" : acks=="all",
### TODO 3: set "partitioner" to "murmur2_random" so keys map to the same partitions as the Java client / kafka-console-producer
        "partitioner":"murmur2_random",
### TODO 4: produce the event to args.topic
                #   - key   = customer id (bytes)  -> decides the partition
                #   - value = JSON-encoded event (bytes)
                #   - on_delivery = delivery_report
                producer.produce(
                    topic=args.topic,
                    key=customer.encode(),
                    value=json.dumps(event).encode(),
                    on_delivery=delivery_report)
                break

=> *Result:* **done, 60 produced, 0 still undelivered**

## Step 4
### TODO 1: set "group.id" to args.group (all members of a group share partitions)
        "group.id": args.group,
### TODO 2: subscribe to args.topic and register the on_assign / on_revoke callbacks
    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
### TODO 3: detect ordering violations per key:
            #   if we've seen run_key before and seq <= last_seq[run_key] -> increment
            #   out_of_order and set flag = "  <-- OUT OF ORDER / DUPLICATE?"
            #   then remember last_seq[run_key] and key_partition[key]
            if run_key in last_seq and seq <= last_seq[run_key]:
                out_of_order += 1
                flag = "  <-- OUT OF ORDER / DUPLICATE?"
            last_seq[run_key] = seq
            key_partition[key] = msg.partition()

*Result*: ^Cclosing consumer (out-of-order events seen: 0)
** REBALANCE: revoked  [0, 1, 2, 3, 4, 5]
=> **Valid with todo 2**

## Step 5
```  docker compose exec kafka1 /opt/kafka/bin/kafka-consumer-groups.sh
 --bootstrap-server kafka1:19092 --describe --group orders-app
 ```
 
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                              HOST            CLIENT-ID
orders-app      orders          1          -               0               -               orders-app-consumer-ee6c7fa9-4a7e-4e98-86ec-d1087d82947e /172.18.0.1     orders-app-consumer
orders-app      orders          4          458             458             0               orders-app-consumer-ee6c7fa9-4a7e-4e98-86ec-d1087d82947e /172.18.0.1     orders-app-consumer
orders-app      orders          5          171             171             0               orders-app-consumer-ee6c7fa9-4a7e-4e98-86ec-d1087d82947e /172.18.0.1     orders-app-consumer
orders-app      orders          0          648             653             5               orders-app-consumer-504f9930-c7ad-4a50-aecd-2c4d55cef3cd /172.18.0.1     orders-app-consumer
orders-app      orders          2          141             142             1               orders-app-consumer-504f9930-c7ad-4a50-aecd-2c4d55cef3cd /172.18.0.1     orders-app-consumer
orders-app      orders          3          147             148             1               orders-app-consumer-504f9930-c7ad-4a50-aecd-2c4d55cef3cd /172.18.0.1     orders-app-consumer

``` docker compose exec kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:19092 --describe --group orders-app --members ```

GROUP           CONSUMER-ID                                              HOST            CLIENT-ID           #PARTITIONS
orders-app      orders-app-consumer-ee6c7fa9-4a7e-4e98-86ec-d1087d82947e /172.18.0.1     orders-app-consumer 3          
orders-app      orders-app-consumer-504f9930-c7ad-4a50-aecd-2c4d55cef3cd /172.18.0.1     orders-app-consumer 3  
=> *Result*: **After terminal B out, terminal A and C from 2 partitions inscrease to 3 partitions**
*Predict*: 7th consumer will do nothing, because there are only 6 partitions divided into 6 terminal before

----------------------------------------------------------------------------------
## Checkpoint
- 1. ZooKeeper replacement & active controller: KRaft thay ZooKeeper; active controller là node leader trong quorum (xem bằng kafka-metadata-quorum.sh --describe --status).
- 2. Partition trống với 6 partitions, 10 keys: Có (như Partition 1 có LOG-END-OFFSET = 0), vì Kafka chia theo hash(key) % 6 nên có thể lệch.
- 3. 8 consumers trên 6 partitions: 6 consumer mỗi đứa giữ 1 partition, 2 đứa dư ngồi không (idle) làm dự bị.
- 4. 2 group đọc chung topic: Không ảnh hưởng nhau, vì mỗi group có bộ offset riêng và message không bị xóa sau khi đọc.
- 5. RF=3, min.insync.replicas=2, acks=all: Ghi chịu tối đa 1 broker chết, đọc chịu tối đa 2 broker chết.
- 6. Tại sao cần murmur2_random: Để Python băm key giống thuật toán Murmur2 của Java client, giúp cùng key luôn vào đúng 1 partition.
- 7. enable.idempotence=true: Chống trùng lặp và đảo thứ tự do retry mạng (1 phiên, 1 partition); không chống trùng do chạy lại producer hoặc lỗi phía consumer.
- 8. auto.offset.reset=earliest vs --reset-offsets --to-earliest: Một cái là config tự đọc từ đầu khi group chưa có offset; cái kia là lệnh CLI ép đặt lại offset của group đã có về đầu.

