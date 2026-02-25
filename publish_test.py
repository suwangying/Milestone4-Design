import json
import time
import random
from google.cloud import pubsub_v1

PROJECT_ID = "milestone1-485420"
TOPIC = "smartMeterReadings"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC)

for i in range(20):
    reading = {
        "meter_id": f"M{i % 3}",
        "timestamp": int(time.time()),
        "pressure_kpa": random.choice([200.0, 210.5, 220.2, None]),
        "temp_c": random.choice([18.0, 20.0, 21.2, None]),
    }

    publisher.publish(
        topic_path,
        json.dumps(reading).encode("utf-8"),
        stage="raw"
    )
    print("Sent raw:", reading)
    time.sleep(0.3)
