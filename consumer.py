import json
from confluent_kafka import Consumer, KafkaException

config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "shipment-processing-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

consumer = Consumer(config)

TOPIC = "shipment-events"
consumer.subscribe([TOPIC])

print("Waiting for shipment events...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        raw_value = msg.value().decode("utf-8").strip()

        if not raw_value:
            print("Skipped empty message")
            consumer.commit(msg)
            continue

        try:
            event = json.loads(raw_value)
        except json.JSONDecodeError:
            print(f"Skipped bad message (not JSON): {raw_value}")
            consumer.commit(msg)
            continue

        print("\nReceived shipment event:")
        print(json.dumps(event, indent=4))
        print(f"Partition: {msg.partition()} | Offset: {msg.offset()}")

        # Manual commit - Maine padh liya, ab isko done mark kar do
        consumer.commit(msg)

except KeyboardInterrupt:
    print("\nStopping consumer...")

finally:
    consumer.close()
    print("Consumer closed.")