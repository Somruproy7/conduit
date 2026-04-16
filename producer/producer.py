import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

from config.kafka_config import KAFKA_BOOTSTRAP_SERVERS, TOPICS

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
)


def on_send_success(record_metadata):
    print(
        f"[OK] topic={record_metadata.topic} "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )


def on_send_error(exc):
    print(f"[ERR] {exc}")


def send_order(order_id: int):
    payload = {
        "order_id": order_id,
        "user": f"user_{random.randint(1, 100)}",
        "amount": round(random.uniform(5.0, 500.0), 2),
        "timestamp": datetime.utcnow().isoformat(),
    }
    producer.send("orders", key=str(order_id), value=payload) \
            .add_callback(on_send_success).add_errback(on_send_error)
    print(f"-> Sent order: {payload}")


def send_payment(payment_id: int):
    payload = {
        "payment_id": payment_id,
        "order_id": random.randint(1, 1000),
        "method": random.choice(["card", "upi", "netbanking"]),
        "status": random.choice(["success", "pending", "failed"]),
        "timestamp": datetime.utcnow().isoformat(),
    }
    producer.send("payments", key=str(payment_id), value=payload) \
            .add_callback(on_send_success).add_errback(on_send_error)
    print(f"-> Sent payment: {payload}")


def send_log(level: str, message: str):
    payload = {
        "level": level,
        "message": message,
        "timestamp": datetime.utcnow().isoformat(),
    }
    producer.send("logs", value=payload) \
            .add_callback(on_send_success).add_errback(on_send_error)
    print(f"-> Sent log: {payload}")


HANDLERS = {
    "order": send_order,
    "payment": send_payment,
    "log": send_log,
}

if __name__ == "__main__":
    print("Starting producer — sending to orders, payments, logs...")
    order_id, payment_id = 1, 1
    try:
        while True:
            send_order(order_id); order_id += 1
            if order_id % 2 == 0:
                send_payment(payment_id); payment_id += 1
            send_log("INFO", f"Processed order #{order_id - 1}")
            producer.flush()
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nProducer stopped.")
    finally:
        producer.close()
