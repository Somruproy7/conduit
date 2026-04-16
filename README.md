# Kafka Demo — Producer / Consumer

A minimal Python Kafka project: one producer sending to three topics,
one consumer processing each message type.

## Structure

```
kafka-demo/
├── config/
│   └── kafka_config.py   # broker address, topic names, consumer group
├── producer/
│   └── producer.py       # sends orders, payments, and logs every second
├── consumer/
│   └── consumer.py       # subscribes to all three topics, routes by topic
├── docker-compose.yml    # Kafka + Zookeeper, one command to start
└── requirements.txt
```

## Quick start

```bash
# 1 — start Kafka
docker-compose up -d

# 2 — install deps
pip install -r requirements.txt

# 3 — open two terminals

# terminal A (consumer first)
python -m consumer.consumer

# terminal B (producer)
python -m producer.producer
```

## Topics

| Topic    | Key        | Payload fields                       |
|----------|------------|--------------------------------------|
| orders   | order_id   | order_id, user, amount, timestamp    |
| payments | payment_id | payment_id, order_id, method, status |
| logs     | —          | level, message, timestamp            |

## Concepts demonstrated

- Offset tracking — consumer commits offsets per partition
- Consumer groups — run multiple consumer instances to scale out
- Topic routing — one consumer handles all topics via a handler map
- Callbacks — producer uses add_callback/add_errback for ack handling
