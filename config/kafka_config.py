KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]

TOPICS = {
    "orders": {"partitions": 3, "replication_factor": 1},
    "payments": {"partitions": 3, "replication_factor": 1},
    "logs": {"partitions": 1, "replication_factor": 1},
}

CONSUMER_GROUP_ID = "demo-consumer-group"
