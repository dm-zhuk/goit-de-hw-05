from kafka import KafkaConsumer
from configs import kafka_config
import json

consumer = KafkaConsumer(
    "dmytro_temperature_alerts",
    "dmytro_humidity_alerts",
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    sasl_mechanism=kafka_config["sasl_mechanism"],
    sasl_plain_username=kafka_config["username"],
    sasl_plain_password=kafka_config["password"],
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="monitoring_center",
)

print("Центр моніторингу активний. Очікування сповіщень...")

for message in consumer:
    topic = message.topic
    data = message.value
    print(
        f"[{topic}] ПОВІДОМЛЕННЯ: {data['msg']} | Sensor: {data['sensor_id']} | Value: {data.get('temperature') or data.get('humidity')}"
    )
