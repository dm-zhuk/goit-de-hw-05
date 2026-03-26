from kafka import KafkaConsumer, KafkaProducer
from configs import kafka_config
import json

# Ініціалізація клієнтів Kafka
consumer = KafkaConsumer(
    "dmytro_building_sensors",
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    sasl_mechanism=kafka_config["sasl_mechanism"],
    sasl_plain_username=kafka_config["username"],
    sasl_plain_password=kafka_config["password"],
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    group_id="processor_group",
)

producer = KafkaProducer(
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    sasl_mechanism=kafka_config["sasl_mechanism"],
    sasl_plain_username=kafka_config["username"],
    sasl_plain_password=kafka_config["password"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

for message in consumer:
    data = message.value
    # Логіка алерту по температурі
    if data["temperature"] > 40:
        alert = {**data, "msg": "Перевищення температури!"}
        producer.send("dmytro_temperature_alerts", value=alert)
        print(f"ALERT: Temp {data['temperature']:.2f}")

    # Логіка алерту по вологості
    if data["humidity"] > 80 or data["humidity"] < 20:
        alert = {**data, "msg": "Критична вологість!"}
        producer.send("dmytro_humidity_alerts", value=alert)
        print(f"ALERT: Humidity {data['humidity']:.2f}")
