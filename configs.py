import json
import os

MY_NAME = os.getenv("MY_NAME", "mariia_timofieieva")

TOPIC_SENSORS = f"{MY_NAME}_building_sensors"
TOPIC_ALERTS = f"{MY_NAME}_sensor_alerts"

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")


def kafka_config() -> dict:
    config = {
        "bootstrap_servers": BOOTSTRAP_SERVERS.split(","),
        "security_protocol": SECURITY_PROTOCOL,
    }
    if SECURITY_PROTOCOL.startswith("SASL"):
        config.update(
            sasl_mechanism=SASL_MECHANISM,
            sasl_plain_username=os.environ["KAFKA_USERNAME"],
            sasl_plain_password=os.environ["KAFKA_PASSWORD"],
        )
    return config


def spark_kafka_options() -> dict:
    options = {
        "kafka.bootstrap.servers": BOOTSTRAP_SERVERS,
        "kafka.security.protocol": SECURITY_PROTOCOL,
    }
    if SECURITY_PROTOCOL.startswith("SASL"):
        options.update({
            "kafka.sasl.mechanism": SASL_MECHANISM,
            "kafka.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'username="{os.environ["KAFKA_USERNAME"]}" '
                f'password="{os.environ["KAFKA_PASSWORD"]}";'
            ),
        })
    return options


def json_serializer(value) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def json_deserializer(raw: bytes):
    return json.loads(raw.decode("utf-8"))


def key_serializer(key) -> bytes:
    return str(key).encode("utf-8")
