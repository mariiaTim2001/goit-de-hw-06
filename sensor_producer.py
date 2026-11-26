import argparse
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from configs import TOPIC_SENSORS, json_serializer, kafka_config, key_serializer

TEMPERATURE_RANGE = (20.0, 50.0)
TEMPERATURE_STEP = 2.0
HUMIDITY_RANGE = (10.0, 90.0)
HUMIDITY_STEP = 6.0


def parse_args():
    parser = argparse.ArgumentParser(description="IoT sensor simulator")
    parser.add_argument("-i", "--interval", type=float, default=2.0, help="seconds between readings")
    parser.add_argument("-n", "--count", type=int, default=0, help="number of readings (0 = infinite)")
    return parser.parse_args()


def walk(value: float, step: float, bounds: tuple[float, float]) -> float:
    """Один крок випадкового блукання з відбиттям від меж діапазону."""
    low, high = bounds
    value += random.uniform(-step, step)
    if value < low:
        value = 2 * low - value
    elif value > high:
        value = 2 * high - value
    return value


def main():
    args = parse_args()
    sensor_id = random.randint(1000, 9999)
    temperature = random.uniform(*TEMPERATURE_RANGE)
    humidity = random.uniform(*HUMIDITY_RANGE)

    producer = KafkaProducer(
        **kafka_config(),
        key_serializer=key_serializer,
        value_serializer=json_serializer,
    )
    print(f"Sensor {sensor_id} started -> topic '{TOPIC_SENSORS}'")

    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            temperature = walk(temperature, TEMPERATURE_STEP, TEMPERATURE_RANGE)
            humidity = walk(humidity, HUMIDITY_STEP, HUMIDITY_RANGE)
            reading = {
                "id": sensor_id,
                "temperature": round(temperature, 2),
                "humidity": round(humidity, 2),
                "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            }
            producer.send(TOPIC_SENSORS, key=sensor_id, value=reading)
            producer.flush()
            sent += 1
            print(
                f"[sensor {sensor_id}] #{sent} sent: "
                f"t={reading['temperature']}°C, h={reading['humidity']}% at {reading['timestamp']}"
            )
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.close()
        print(f"Sensor {sensor_id}: {sent} readings sent.")


if __name__ == "__main__":
    main()
