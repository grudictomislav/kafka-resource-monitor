import json
import time
import os
from collections import deque
from confluent_kafka import Consumer
import matplotlib.pyplot as plt
import matplotlib.animation as animation
import sys

KAFKA_BROKER = "localhost:9092"
TOPIC = "metrics"
INSTANCE = os.environ.get("INSTANCE", "0")
GROUP_ID = "metrics-group"
MAX_POINTS = 60

PARTITION_TO_METRIC = {0: "CPU", 1: "RAM", 2: "DISK"}

metrics_history = {
    "CPU": deque(maxlen=MAX_POINTS),
    "RAM": deque(maxlen=MAX_POINTS),
    "DISK": deque(maxlen=MAX_POINTS),
}
timestamps = deque(maxlen=MAX_POINTS)
base_time = None
fig = None
ax1 = None
ax2 = None
ax3 = None
line_artists = {}
assigned_partitions = []
assigned_metrics = []


def create_consumer():
    consumer_config = {
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": GROUP_ID,
        "auto.offset.reset": "latest",
        "enable.auto.commit": "false",
        "session.timeout.ms": 6000,
        "group.instance.id": f"consumer-{INSTANCE}",
    }
    return Consumer(consumer_config)


def consume_messages(consumer):
    global base_time
    current_time = time.time()
    if base_time is None:
        base_time = current_time

    batch_data = {"CPU": None, "RAM": None, "DISK": None}

    for i in range(3):
        timeout = 0.2 if i == 0 else 0.05
        msg = consumer.poll(timeout)
        if msg is None:
            break
        if msg.error():
            continue

        partition = msg.partition()
        key = msg.key().decode("utf-8").upper()
        value = json.loads(msg.value().decode("utf-8"))

        if key in batch_data and partition in assigned_partitions:
            batch_data[key] = round(value["value"], 2)
            consumer.commit(asynchronous=True)

    if any(v is not None for v in batch_data.values()):
        metrics_history["CPU"].append(
            batch_data["CPU"]
            if batch_data["CPU"] is not None
            else (metrics_history["CPU"][-1] if metrics_history["CPU"] else 0)
        )
        metrics_history["RAM"].append(
            batch_data["RAM"]
            if batch_data["RAM"] is not None
            else (metrics_history["RAM"][-1] if metrics_history["RAM"] else 0)
        )
        metrics_history["DISK"].append(
            batch_data["DISK"]
            if batch_data["DISK"] is not None
            else (metrics_history["DISK"][-1] if metrics_history["DISK"] else 0)
        )
        timestamps.append(current_time - base_time)


def update_plot(frame, consumer):
    import sys

    current_module = sys.modules[__name__]

    consume_messages(consumer)

    latest_cpu = metrics_history["CPU"][-1] if metrics_history["CPU"] else "N/A"
    latest_ram = metrics_history["RAM"][-1] if metrics_history["RAM"] else "N/A"
    latest_disk = metrics_history["DISK"][-1] if metrics_history["DISK"] else "N/A"

    if len(timestamps) > 0:
        time_points = list(timestamps)

        for metric_key, line in current_module.line_artists.items():
            data = list(metrics_history[metric_key])
            line.set_data(time_points, data)

        if len(time_points) > 1:
            x_min = min(time_points) - 1
            x_max = max(time_points) + 1
            current_module.ax1.set_xlim(x_min, x_max)
            current_module.ax2.set_xlim(x_min, x_max)
            current_module.ax3.set_xlim(x_min, x_max)

    current_module.ax1.set_title(
        f"CPU Usage: {latest_cpu}% (Instance {INSTANCE})", fontsize=12, fontweight="bold"
    )
    current_module.ax2.set_title(
        f"RAM Usage: {latest_ram}% (Instance {INSTANCE})", fontsize=12, fontweight="bold"
    )
    current_module.ax3.set_title(
        f"DISK Usage: {latest_disk}% (Instance {INSTANCE})", fontsize=12, fontweight="bold"
    )

    return list(current_module.line_artists.values())


if __name__ == "__main__":
    consumer = create_consumer()
    print(f"Instance {INSTANCE} with group {GROUP_ID}")
    print(f"Connecting to Kafka at {KAFKA_BROKER}...")
    
    try:
        consumer.subscribe([TOPIC])
        print(f"Subscribed to topic: {TOPIC}")
    except Exception as e:
        print(f"ERROR subscribing to topic: {e}")
        sys.exit(1)
    
    print("Waiting for partition assignment...")
    for i in range(30):
        msg = consumer.poll(timeout=0.3)
        if msg and msg.error():
            print(f"Poll error: {msg.error()}")
        assigned = consumer.assignment()
        if assigned:
            break
        if i % 5 == 0:
            print(f"  Polling... {i}/30")
    
    assigned_partitions = consumer.assignment()
    assigned_metrics = [PARTITION_TO_METRIC.get(p.partition, "UNKNOWN") for p in assigned_partitions]
    
    print(f"Assigned partitions: {[p.partition for p in assigned_partitions]}")
    print(f"Assigned metrics: {assigned_metrics}")
    
    if not assigned_partitions:
        print("ERROR: No partitions assigned! Check if producer is running and Kafka is accessible.")
        sys.exit(1)
    
    import sys
    current_module = sys.modules[__name__]
    current_module.assigned_partitions = [p.partition for p in assigned_partitions]

    fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(12, 8))

    current_module = sys.modules[__name__]
    current_module.fig = fig
    current_module.ax1 = ax1
    current_module.ax2 = ax2
    current_module.ax3 = ax3

    ax1.set_title("CPU Usage", fontsize=12, fontweight="bold")
    ax2.set_title("RAM Usage", fontsize=12, fontweight="bold")
    ax3.set_title("DISK Usage", fontsize=12, fontweight="bold")

    for ax in [ax1, ax2, ax3]:
        ax.set_ylabel("Usage (%)")
        ax.set_ylim(0, 100)
        ax.grid(True, alpha=0.3)

    ax3.set_xlabel("Time (seconds)")

    (line_cpu,) = ax1.plot([], [], linewidth=2, color="blue", marker="o", markersize=3)
    (line_ram,) = ax2.plot([], [], linewidth=2, color="green", marker="o", markersize=3)
    (line_disk,) = ax3.plot([], [], linewidth=2, color="red", marker="o", markersize=3)

    line_artists = {
        "CPU": line_cpu,
        "RAM": line_ram,
        "DISK": line_disk,
    }
    current_module.line_artists = line_artists

    ani = animation.FuncAnimation(
        fig,
        update_plot,
        fargs=(consumer,),
        interval=200,
        blit=False,
        cache_frame_data=False,
    )

    plt.tight_layout()
    plt.show()

    consumer.close()
