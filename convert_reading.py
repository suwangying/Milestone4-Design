import json
from google.cloud import pubsub_v1

PROJECT_ID = "milestone1-485420"
TOPIC = "smartMeterReadings"
SUBSCRIPTION = "smartmeter-convert-sub"

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC)
sub_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION)


def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        data = json.loads(message.data.decode("utf-8"))

        p_kpa = data["pressure_kpa"]
        t_c = data["temp_c"]

        data["pressure_psi"] = p_kpa / 6.895
        data["temp_f"] = t_c * 1.8 + 32

        publisher.publish(
            topic_path,
            json.dumps(data).encode("utf-8"),
            stage="converted"
        )
        print("Published converted:", data)
        message.ack()

    except Exception as e:
        print("ConvertReading error:", e)
        message.nack()


streaming = subscriber.subscribe(sub_path, callback=callback)
print("ConvertReading listening on:", sub_path)

try:
    streaming.result()
except KeyboardInterrupt:
    streaming.cancel()
    print("ConvertReading stopped.")
