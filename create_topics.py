from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from configs import kafka_config, TOPIC_BUILDING_SENSORS, TOPIC_TEMPERATURE_ALERTS, TOPIC_HUMIDITY_ALERTS

admin_client = KafkaAdminClient(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password']
)

num_partitions = 3
replication_factor = 1

topics = [
    NewTopic(name=TOPIC_BUILDING_SENSORS, num_partitions=num_partitions, replication_factor=replication_factor),
    NewTopic(name=TOPIC_TEMPERATURE_ALERTS, num_partitions=num_partitions, replication_factor=replication_factor),
    NewTopic(name=TOPIC_HUMIDITY_ALERTS, num_partitions=num_partitions, replication_factor=replication_factor),
]

try:
    admin_client.create_topics(new_topics=topics, validate_only=False)
    print("Топіки створено успішно.")
except TopicAlreadyExistsError:
    print("Деякі топіки вже існують.")
except Exception as e:
    print(f"Помилка створення топіків: {e}")

# Перевіряємо список існуючих топіків
topics_all = []
try:
    topics_all = sorted(admin_client.list_topics())
    print("Наявні топіки:")
    print("\n".join(map(str, topics_all)))
finally:
    admin_client.close()
    
# Фільтруємо топіки, що містять "alona"
print([topic for topic in topics_all if "alona" in topic])