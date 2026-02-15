# Distributed Image Processing Pipeline with Kafka

A scalable, fault-tolerant distributed system for parallel image processing using Apache Kafka as the message broker. The system splits images into tiles, processes them concurrently across multiple workers, and reconstructs the final result.

## Features

- Parallel image processing with automatic load balancing
- Real-time progress tracking and worker monitoring
- Sepia filter transformation on image tiles
- Web-based interface for upload, result viewing and worker health monitoring via heartbeats
- SQLite metadata storage for job tracking
- Fault-tolerant processing with at-least-once delivery

## System Architecture

#### 4-Node Distributed System:
- **Node 1 :** Client UI + Master Node
- **Node 2 :** Kafka Broker
- **Node 3 & 4 :** Workers  (can be extended to any number of workers)

#### Processing Flow

Client uploads an image → master splits it into **512×512 tiles** → tiles are distributed via **Kafka** → workers **process in parallel (any image filter)** → results return through **Kafka** → master **reconstructs** the image → UI displays **original vs. processed** output side-by-side.

## Technology Stack

- **Message Broker:** Apache Kafka
- **Backend:** Python, FastAPI
- **Image Processing:** OpenCV, NumPy
- **Frontend:** HTML, CSS, JavaScript
- **Database:** SQLite
- **Network:** ZeroTier


## Installation and Configuration

#### All Nodes
```bash
# Install Python dependencies
pip install -r requirements.txt
```

#### Network Settings
Update IP addresses in code if using different network:
- `master.py`: Line 17 - `KAFKA_BROKER = '<zerotier_ip>:9092'`
- `worker.py`: Line 17 - `KAFKA_BROKER = '<zerotier_ip>:9092'`


#### Kafka Broker (Node 2 )
```bash
# Configure Kafka
cd /opt/kafka
sudo nano config/server.properties
```

**Edit configuration:**
```properties
listeners=PLAINTEXT://<zerotier_ip>:9092
advertised.listeners=PLAINTEXT://<zerotier_ip>:9092
log.dirs=/tmp/kafka-logs
default.replication.factor=1
message.max.bytes=10485760
num.partitions=2  #adjust as per no of workers
```

## Setup Instructions

#### 1. Start Kafka Broker (Node 2)

```bash
# Terminal 1: Start Zookeeper
cd /opt/kafka
bin/zookeeper-server-start.sh config/zookeeper.properties

# Terminal 2: Start Kafka
cd /opt/kafka
bin/kafka-server-start.sh config/server.properties

# Terminal 3: Create topics (increase partitions as per no of workers)
bin/kafka-topics.sh --create --topic tasks --bootstrap-server <zerotier_ip>:9092 --partitions 2 --replication-factor 1
bin/kafka-topics.sh --create --topic results --bootstrap-server <zerotier_ip>:9092 --partitions 1 --replication-factor 1
bin/kafka-topics.sh --create --topic heartbeats --bootstrap-server <zerotier_ip>:9092 --partitions 1 --replication-factor 1
```

#### 2. Start Workers (Node 3 & 4)

```bash
# On each worker machine
cd KafkaCanvas
python worker.py
```

Wait 10 seconds between starting workers for proper partition assignment.

#### 3. Start Master & Client (Node 1)

```bash
cd KafkaCanvas/clientUI
python app.py
```
And acess web interface.

## Monitoring

#### Check Active Workers
```bash
bin/kafka-consumer-groups.sh --bootstrap-server <zerotier_ip>:9092 --group image-workers --describe
```

#### Monitor Live Messages
```bash
# Watch tasks
bin/kafka-console-consumer.sh --bootstrap-server <zerotier_ip>:9092 --topic tasks

# Watch results
bin/kafka-console-consumer.sh --bootstrap-server <zerotier_ip>:9092 --topic results

# Watch heartbeats
bin/kafka-console-consumer.sh --bootstrap-server <zerotier_ip>:9092 --topic heartbeats
```

## Performance

Example (2048x2048 image, 16 tiles):
- Sequential processing: ~2.4 seconds
- Parallel processing (2 workers): ~1.2 seconds
- Speedup: 2x with 2 workers

