import json
from kafka import KafkaConsumer

from config.kafka_config import KAFKA_BOOTSTRAP_SERVERS, TOPICS, CONSUMER_GROUP_ID

consumer = KafkaConsumer(
    *TOPICS.keys(),
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id=CONSUMER_GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)


def process_order(msg):
    d = msg.value
    print(f"[ORDER] id={d['order_id']} user={d['user']} amount=${d['amount']} @ {d['timestamp']}")


def process_payment(msg):
    d = msg.value
    icon = {"success": "OK", "pending": "..", "failed": "XX"}.get(d["status"], "??")
    print(f"[PAYMENT] {icon} id={d['payment_id']} order={d['order_id']} method={d['method']}")


def process_log(msg):
    d = msg.value
    print(f"[LOG] {d['level']}: {d['message']}")


HANDLERS = {
    "orders": process_order,
    "payments": process_payment,
    "logs": process_log,
}

if __name__ == "__main__":
    print(f"Consumer started — group={CONSUMER_GROUP_ID}, topics={list(TOPICS.keys())}")
    try:
        for msg in consumer:
            handler = HANDLERS.get(msg.topic)
            if handler:
                handler(msg)
            else:
                print(f"[UNKNOWN] topic={msg.topic} value={msg.value}")
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    finally:
        consumer.close()
