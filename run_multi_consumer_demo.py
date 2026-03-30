import subprocess
import os
import sys
import time

def run_consumer(instance_id):
    env = os.environ.copy()
    env["INSTANCE"] = str(instance_id)
    return subprocess.Popen(
        [sys.executable, "consumer.py"],
        env=env,
    )

if __name__ == "__main__":
    print("Starting 2 consumer instances with partition balancing...")
    processes = []
    
    for i in range(2):
        print(f"Starting Instance {i}...")
        p = run_consumer(i)
        processes.append(p)
        time.sleep(2)
    
    print("Both consumers running.")
    
    try:
        for p in processes:
            p.wait()
    except KeyboardInterrupt:
        print("\nStopping all consumers...")
        for p in processes:
            p.terminate()
            p.wait()
        print("Done.")
