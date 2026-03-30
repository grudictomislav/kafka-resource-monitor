import json
import time
import psutil
from confluent_kafka import Producer

producer_config = {"bootstrap.servers": "localhost:9092"}
producer = Producer(producer_config)

TOPIC = "metrics"


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        message = json.loads(msg.value().decode('utf-8'))
        print(f"Delivered {message['metric']}={message['value']:.2f} to partition {msg.partition()} at offset {msg.offset()}")


def get_metrics_data():
    return {
        "cpu": psutil.cpu_percent(interval=1),
        "ram": psutil.virtual_memory().percent,
        "disk": psutil.disk_usage("/").percent,
    }


if __name__ == "__main__":
    print("Producer is running")
    try:
        while True:
            metrics = get_metrics_data()
            for key, value in metrics.items():
                message = {"metric": key, "value": value, "timestamp": time.time()}
                producer.produce(
                    TOPIC,
                    key=key.encode("utf-8"),
                    value=json.dumps(message).encode("utf-8"),
                    callback=delivery_report,
                )
            producer.poll(0)
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping producer")
    finally:
        producer.flush()
