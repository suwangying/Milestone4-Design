import json
from google.cloud import pubsub_v1

PROJECT_ID = "milestone1-485420"
TOPIC = "smartMeterReadings"
SUBSCRIPTION = "smartmeter-filter-sub"

REQUIRED_FIELDS = ["pressure_kpa", "temp_c"]

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC)
sub_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION)


def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        data = json.loads(message.data.decode("utf-8"))

        # Drop if any required field is missing or None
        if any(data.get(k) is None for k in REQUIRED_FIELDS):
            print("Dropped (missing measurement):", data)
            message.ack()
            return

        publisher.publish(
            topic_path,
            json.dumps(data).encode("utf-8"),
            stage="filtered"
        )
        print("Published filtered:", data)
        message.ack()

    except Exception as e:
        print("FilterReading error:", e)
        message.nack()


streaming = subscriber.subscribe(sub_path, callback=callback)
print("FilterReading listening on:", sub_path)

try:
    streaming.result()
except KeyboardInterrupt:
    streaming.cancel()
    print("FilterReading stopped.")
