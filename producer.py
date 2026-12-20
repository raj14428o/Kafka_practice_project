import json
import time
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

config = {
    "bootstrap.servers": "localhost:9092",
    "client.id": "shipment-producer",
}

producer = Producer(config)

TOPIC = "shipment-events"

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered to {msg.topic()} | "
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()}"
        )

def generate_event(shipment_id, status):
    return {
        "event_id": str(uuid.uuid4()),
        "shipment_id": shipment_id,
        "status": status,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

if __name__ == "__main__":
    shipment_id = "SHIP-123"
    statuses = ["CREATED", "PICKED_UP", "IN_TRANSIT", "DELIVERED"]

    for status in statuses:
        event = generate_event(shipment_id, status)
        
        print(f"Produced: {event}")

        producer.produce(
            TOPIC,
            key=shipment_id,
            value=json.dumps(event),
            callback=delivery_report
        )

        # Delivery report ko chalne ka time do
        producer.poll(0)

        time.sleep(1)

    # Saare bache hue message bhej ke band karo
    producer.flush()
    print("All done!")