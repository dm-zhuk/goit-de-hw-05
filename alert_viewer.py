from kafka import KafkaConsumer
from configs import kafka_config
from datetime import datetime
import json

consumer = KafkaConsumer(
    "goit_temperature_alerts",
    "goit_humidity_alerts",
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    sasl_mechanism=kafka_config["sasl_mechanism"],
    sasl_plain_username=kafka_config["username"],
    sasl_plain_password=kafka_config["password"],
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="monitoring_center",
)

print("Центр моніторингу активований. Очікування сповіщень...")

try:
    for message in consumer:
        dt_object = datetime.fromtimestamp(message.value["timestamp"])
        print(f"[{dt_object.strftime('%Y-%m-%d %H:%M:%S')}] [{message.topic}]")
        print(f"[{message.topic}] ПОВІДОМЛЕННЯ: {message.value['msg']}")
        print(
            f"Дані: Sensor {message.value['sensor_id']}, Temp: {message.value.get('temperature', 'N/A')}, Hum: {message.value.get('humidity', 'N/A')}"
        )
        print("-" * 30)
except KeyboardInterrupt:
    print("Зупинка моніторингу...")
finally:
    consumer.close()
