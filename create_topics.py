from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config

admin_client = KafkaAdminClient(
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    sasl_mechanism=kafka_config["sasl_mechanism"],
    sasl_plain_username=kafka_config["username"],
    sasl_plain_password=kafka_config["password"],
)

my_name = "dmytro"
topics = ["building_sensors", "temperature_alerts", "humidity_alerts"]
new_topics = [
    NewTopic(name=f"{my_name}_{t}", num_partitions=3, replication_factor=1)
    for t in topics
]

try:
    admin_client.create_topics(new_topics=new_topics, validate_only=False)
    print(f"Топіки успішно створені: {topics}")
except Exception as e:
    print(f"Помилка: {e}")
finally:
    admin_client.close()
