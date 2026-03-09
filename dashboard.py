from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "orders-enriched",
    bootstrap_servers='localhost:9092',
    group_id='dashboard',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest'
)

print("📊 Dashboard started. Listening on orders-enriched...\n")

for message in consumer:
    o = message.value
    priority_icon = {"HIGH": "🔴", "NORMAL": "🟡", "LOW": "🟢"}

    print(f"""
  {priority_icon[o['priority']]} [{o['priority']}] Order #{o['order_id']}
  ┌─────────────────────────────────────┐
  │ Customer   : {o['customer']:<24}│
  │ Item       : {o['item']:<24}│
  │ Amount     : ${str(o['amount']):<23}│
  │ Restaurant : {o['restaurant_name']:<24}│
  │ Location   : {o['restaurant_location']:<24}│
  │ Delivery   : {str(o['delivery_mins']) + ' mins':<24}│
  │ Status     : {o['status']:<24}│
  └─────────────────────────────────────┘""")
