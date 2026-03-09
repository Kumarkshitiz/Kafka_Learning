from kafka import KafkaConsumer, KafkaProducer
import json
import random

# ---- CONSUMER — reads from "orders" ----
consumer = KafkaConsumer(
    "orders-partitioned",
    bootstrap_servers='localhost:9092',
    group_id='enrichment-service',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    auto_offset_reset='earliest'
)

# ---- PRODUCER — writes to "orders-enriched" ----
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8')
)

# Fake enrichment data
restaurants = {
    "Pizza":  {"name": "Mario's Pizzeria",   "location": "Downtown"},
    "Burger": {"name": "Burger Palace",      "location": "Midtown"},
    "Sushi":  {"name": "Tokyo Garden",       "location": "Uptown"},
    "Tacos":  {"name": "El Rancho",          "location": "Eastside"},
}

def enrich(order):
    restaurant = restaurants.get(order['item'], {"name": "Unknown", "location": "Unknown"})
    
    # Determine priority based on amount
    if order['amount'] > 70:
        priority = "HIGH"
    elif order['amount'] > 40:
        priority = "NORMAL"
    else:
        priority = "LOW"

    # Return enriched order
    return {
        **order,                                        # everything from original order
        "restaurant_name":     restaurant['name'],
        "restaurant_location": restaurant['location'],
        "delivery_mins":       random.randint(20, 60),
        "priority":            priority,
        "status":              "CONFIRMED"              # status updated
    }

print("⚙️  Enrichment service started...")
print("    Reading from : orders-partitioned")
print("    Writing to   : orders-enriched\n")

for message in consumer:
    raw_order = message.value
    
    # 1. Enrich the order
    enriched_order = enrich(raw_order)
    
    # 2. Publish to next topic (same key = same partition routing)
    producer.send("orders-enriched", key=message.key, value=enriched_order)
    
    print(f"✅ Enriched order {raw_order['order_id']} "
          f"[{raw_order['item']}] "
          f"→ {enriched_order['restaurant_name']} "
          f"| {enriched_order['delivery_mins']} mins "
          f"| Priority: {enriched_order['priority']}")