from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "orders-partitioned",
    bootstrap_servers='localhost:9092',
    group_id='partition-demo',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    auto_offset_reset='earliest',
    consumer_timeout_ms=1000  # prevents blocking forever on Windows
)

print("👂 Listening on orders-partitioned...")

while True:
    try:
        for message in consumer:
            print(f"  Partition {message.partition} | "
                  f"Offset {message.offset:>3} | "
                  f"Key: {message.key:<8} | "
                  f"Order: {message.value['order_id']} "
                  f"({message.value['customer']})")
    except ValueError:
        continue  # Windows socket bug fix
    except StopIteration:
        continue  # consumer_timeout_ms triggers this, just keep polling
    except KeyboardInterrupt:
        print("\n Shutting down consumer...")
        break

consumer.close()