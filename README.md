# System Metrics Kafka Visualization

Real-time system metrics (CPU, RAM, DISK) producer and consumer using Kafka and matplotlib.

## Setup

1. Start Kafka container:
```
docker-compose up -d
```

2. Create topic:
```
docker exec kafka kafka-topics --create --topic metrics --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

3. Install dependencies:
```
pip install confluent-kafka matplotlib psutil
```

## Usage

Run producer (sends metrics every second):
```
python producer.py
```

Run consumer (live graph visualization):
```
python consumer.py
```
<img width="1188" height="843" alt="Snimka zaslona 2026-03-30 195525" src="https://github.com/user-attachments/assets/b8bd4545-fdc6-45f6-a8a5-b9f5510cae53" />


## Partition Balancing Demo

Run multiple consumer instances in a single consumer group to demonstrate Kafka's partition balancing:

```
python run_multi_consumer_demo.py
```

This script automatically starts 2 consumer instances that join the same consumer group. Kafka automatically assigns partitions to each instance
Example:
- **Instance 0**: Receives 2 partitions (CPU + RAM metrics)
- **Instance 1**: Receives 1 partition (DISK metric)

This demonstrates how Kafka distributes partitions across multiple consumers for load balancing. Each instance displays only its assigned metrics - unassigned metrics show blank graphs with 0% usage in the title.
<img width="1405" height="860" alt="Snimka zaslona 2026-03-30 200822" src="https://github.com/user-attachments/assets/72704e60-1dc2-4ed1-81fb-6672d78715c3" />

## Files

- `producer.py` - Collects system metrics and sends to Kafka
- `consumer.py` - Reads metrics and displays live graphs
- `docker-compose.yaml` - Kafka broker configuration

## Features

- Real-time CPU, RAM, DISK usage graphs
- Displays current values in plot titles
- 60-point rolling window
