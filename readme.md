# **What we're going to build**

Imagine a shipment service generating shipment status updates.

Whenever a shipment changes status, the producer publishes an event to Kafka.

A consumer reads those events and processes them.

## **Shipment event pipeline**

**Python Producer**

Generates shipment events

Docker container

**Kafka Broker**

Topic: shipment-events

P0

P1

P2

**Python Consumer**

Processes shipment events

Our event might look like this:

```
{
  "shipment_id": "SHP1001",
  "status": "IN_TRANSIT",
  "location": "Delhi",
  "timestamp": "2026-12-19T10:30:00Z"
}
```

# **2. Prerequisites**

You'll need:

- Docker Desktop

- Docker Compose

- Python 3.10+

- VS Code


Check installations:

```
docker --version
docker compose version
python --version
```

We'll run Kafka inside Docker, so you don't need to install Kafka directly on Windows.

# **3. Create the project**

Create this folder structure:

```
kafka-shipment-demo/
│
├── docker-compose.yml
├── producer.py
├── consumer.py
├── requirements.txt
└── .env
```

Open the project in VS Code.

Install the Python Kafka client.

Install the dependency:

```
pip install confluent-kafka
```

`requirements.txt`:

```
confluent-kafka
```

We'll run the Python producer and consumer on your host machine, while Kafka runs inside Docker.

This is a useful setup because you'll understand both Docker networking and Kafka client connections.

# **4. Run Kafka without ZooKeeper (KRaft)**

Recommended

Modern architecture

KRaft is Kafka's built-in metadata management and consensus architecture. It eliminates the need for ZooKeeper.

Create `docker-compose.kraft.yml`:

```

services:
  broker:
    image: apache/kafka:latest
    container_name: kafka-broker
    hostname: broker

    ports:
      - "9092:9092"

    environment:
      # Node configuration
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller

      # Listeners
      KAFKA_LISTENERS: CONTROLLER://:29093,PLAINTEXT_HOST://:9092,PLAINTEXT://:19092

      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT_HOST://localhost:9092,PLAINTEXT://broker:19092

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT

      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT

      # KRaft configuration
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@broker:29093

      CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw

      # Single broker development settings
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

    volumes:
      - kafka_data:/tmp/kraft-combined-logs

volumes:
  kafka_data:
```

### **Start Kafka**

```
docker compose -f docker-compose.kraft.yml up -d
```

Check running containers:

```
docker ps
```

Check Kafka logs:

```
docker logs kafka-broker
```

Follow logs continuously/live logs:

```
docker logs -f kafka-broker
```

Check whether Kafka responds:

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092
```

### **Understand the important configurations**

|Configuration|Meaning|
|---|---|
|`KAFKA_NODE_ID`|Unique ID of Kafka node|
|`KAFKA_PROCESS_ROLES`|Whether node is broker/controller|
|`KAFKA_LISTENERS`|Addresses on which Kafka listens|
|`KAFKA_ADVERTISED_LISTENERS`|Addresses Kafka tells clients to use|
|`KAFKA_CONTROLLER_QUORUM_VOTERS`|Controller quorum members|
|`CLUSTER_ID`|Unique Kafka cluster identifier|
|`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`|Replication factor for consumer offset topic|

**Important networking concept:**

We have two advertised addresses:

- `localhost:9092` → For Python clients running on your Windows machine.

- `broker:19092` → For clients running inside the Docker network.


This distinction is important because `localhost` inside a container refers to that container itself, not your host machine.

# **5. Create a Kafka topic**

A topic is where messages are stored.

We'll create:

```
shipment-events
```

Run:

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic shipment-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

We have created:

- Topic: `shipment-events`

- Partitions: 3

- Replication factor: 1


Why replication factor 1?

Because we currently have only one broker. You cannot have three replicas on three separate brokers when you only have one broker.

### **List topics**

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server localhost:9092
```

### **Describe topic**

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic shipment-events \
  --bootstrap-server localhost:9092
```

You'll see partition information, leader, replicas and ISR.

# **6. Create your first producer**

The producer in `producer.py` generates shipment events and publishes them to Kafka.

### **Run producer**

```
python producer.py
```

Expected output (partition and offset values may differ):

```
Produced: {... "status": "CREATED"}
Delivered to shipment-events | Partition: 1 | Offset: 0

Produced: {... "status": "PICKED_UP"}
Delivered to shipment-events | Partition: 1 | Offset: 1

Produced: {... "status": "IN_TRANSIT"}
Delivered to shipment-events | Partition: 1 | Offset: 2
```

### **Understand what happened**

Each message is sent with these properties:

- `topic`: Where the message goes.
- `key`: Used for partition selection.
- `value`: Actual message payload.
- `callback`: Called when delivery succeeds or fails.

Why are we using `SHP1001` as the key?

Because we want all events for the same shipment to go to the same partition, preserving their order.

For example:

```
SHP1001 → Partition 1
SHP1001 → Partition 1
SHP1001 → Partition 1

SHP2001 → Partition 2
SHP2001 → Partition 2
```

The exact partition depends on the key and partitioner.

Also, `produce()` is asynchronous. `flush()` waits for outstanding messages before the program exits.

# **7. Create your first consumer**

The consumer in `consumer.py` reads and processes shipment events.

### **Run consumer**

Open a second terminal:

```
python consumer.py
```

You'll see the shipment events being consumed.

**Consumer output**

Example

```
Waiting for shipment events...

Received shipment event:
{
    "shipment_id": "SHP1001",
    "status": "CREATED"
}

Partition: 1 | Offset: 0
Processing shipment...
Offset committed successfully!
```

The consumer uses the following settings:

- `group.id`: Identifies the consumer group.
- `auto.offset.reset`: Where to start if there is no previously committed offset.
- `enable.auto.commit=False`: We manually commit after processing.

One important detail: `earliest` does not mean start from the beginning every time. It applies when the group has no valid committed offset.

This example demonstrates at-least-once processing, not exactly-once processing.

# **8. Experiment with Kafka CLI commands**

You don't always need Python to produce and consume messages. Kafka provides command-line utilities.

These are particularly useful for debugging.

### **A. Start a console producer**

```
docker exec -it kafka-broker \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic shipment-events
```

Now type:

```
SHP1001:CREATED
SHP1001:PICKED_UP
SHP1001:IN_TRANSIT
SHP2001:CREATED
```

Each line becomes a message.

Press `Ctrl+C` to exit.

### **B. Start a console consumer**

```
docker exec -it kafka-broker \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic shipment-events \
  --from-beginning
```

It will show previously published messages.

`--from-beginning` is useful for understanding Kafka's replay functionality.

### **C. Show consumer groups**

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list
```

### **D. Describe a consumer group**

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group shipment-processing-group
```

You'll see:

|Field|Meaning|
|---|---|
|GROUP|Consumer group|
|TOPIC|Topic being consumed|
|PARTITION|Assigned partition|
|CURRENT-OFFSET|Current committed offset|
|LOG-END-OFFSET|Latest available offset|
|LAG|Difference between log end and committed progress|

This is one of the most useful commands for understanding consumer lag.

### **E. Delete a topic**

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --delete \
  --topic shipment-events \
  --bootstrap-server localhost:9092
```

### **F. Change partition count**

```
docker exec kafka-broker \
  /opt/kafka/bin/kafka-topics.sh \
  --alter \
  --topic shipment-events \
  --partitions 5 \
  --bootstrap-server localhost:9092
```

Important: Kafka allows increasing partition count, but not decreasing it through this command. Increasing partitions can also change key-to-partition mapping for future records.

# **9. Understand consumer groups practically**

Let's perform an interesting experiment.

Currently, you have:

```
Topic: shipment-events
Partitions: 3
```

Start the same consumer twice, using the same group ID.

Terminal 1:

```
python consumer.py
```

Terminal 2:

```
python consumer.py
```

Now you have:

```
Consumer Group: shipment-processing-group

Consumer 1 → Some assigned partitions
Consumer 2 → Remaining assigned partitions
```

Kafka automatically distributes partitions among consumers in the group.

### **Experiment 1: Same group ID**

Both consumers use:

```
"group.id": "shipment-processing-group"
```

They share the workload. Each partition is assigned to at most one consumer in the group at a time.

### **Experiment 2: Different group IDs**

Change the second consumer:

```
"group.id": "shipment-analytics-group"
```

Now both groups independently receive the shipment events.

**Fan-out experiment**

**shipment-events**

**Processing group**

Consumer 1, Consumer 2

Independent offsets

**Analytics group**

Consumer 1

Independent offsets

This is the foundation of Kafka's fan-out architecture.