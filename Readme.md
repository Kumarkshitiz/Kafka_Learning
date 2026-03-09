# Real-Time Order Streaming Pipeline

A real-time data pipeline built with Apache Kafka and Python.

## Architecture
producer → [orders-partitioned] → enrichment_service → [orders-enriched] → dashboard

## Files
- `producer_partitioned.py` — simulates order events
- `enrichment_service.py`   — enriches orders (consumer + producer)
- `dashboard.py`            — displays enriched orders
- `consumer_partitioned.py` — partition/rebalancing demo

## Setup
1. Start Kafka: `docker run ...`
2. Install deps: `pip install -r requirements.txt`
3. Run pipeline: start producer → enrichment → dashboard