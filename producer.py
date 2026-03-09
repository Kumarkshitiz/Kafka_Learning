from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8')       # keys are also bytes
)

customers = ["Alice", "Bob", "Carlos", "Diana"]

print("🚀 Partitioned producer started...")

while True:
    customer = random.choice(customers)
    order = {
        "order_id": random.randint(1000, 9999),
        "customer": customer,
        "item": random.choice(["Pizza", "Burger", "Sushi", "Tacos"]),
        "amount": round(random.uniform(10, 100), 2),
        "status": "PLACED"
    }

    # KEY = customer name → same customer always hits same partition
    producer.send("orders-partitioned", key=customer, value=order)

    print(f"✅ Sent [{customer}]: Order {order['order_id']}")
    time.sleep(1)