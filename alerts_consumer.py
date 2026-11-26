import json

from kafka import KafkaConsumer

from configs import MY_NAME, TOPIC_ALERTS, json_deserializer, kafka_config


def main():
    consumer = KafkaConsumer(
        TOPIC_ALERTS,
        **kafka_config(),
        value_deserializer=json_deserializer,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id=f"{MY_NAME}_alerts_reader",
    )
    print(f"Subscribed to '{TOPIC_ALERTS}'.\n")

    try:
        for record in consumer:
            print(json.dumps(record.value, ensure_ascii=False, indent=2))
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
