kafka_config = {
    "bootstrap_servers": ['77.81.230.104:9092'],
    "username": 'admin',
    "password": 'VawEzo1ikLtrA8Ug8THa',
    "security_protocol": 'SASL_PLAINTEXT',
    "sasl_mechanism": 'PLAIN'
}

# УНІКАЛЬНІ імена топіків (щоб не дублюватися з іншими)
TOPIC_BUILDING_SENSORS = "building_sensors_alona"
TOPIC_TEMPERATURE_ALERTS = "temperature_alerts_alona"
TOPIC_HUMIDITY_ALERTS = "humidity_alerts_alona"
