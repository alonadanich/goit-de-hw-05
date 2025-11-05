import json
from kafka import KafkaConsumer
from configs import kafka_config, TOPIC_TEMPERATURE_ALERTS, TOPIC_HUMIDITY_ALERTS

def main():
    consumer = KafkaConsumer(
        TOPIC_TEMPERATURE_ALERTS,
        TOPIC_HUMIDITY_ALERTS,
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        key_deserializer=lambda v: v.decode('utf-8') if v else None,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='alerts_reader_group_v1',
    )

    print(f"[reader] subscribed to: {TOPIC_TEMPERATURE_ALERTS}, {TOPIC_HUMIDITY_ALERTS}")

    try:
        for msg in consumer:
            topic = msg.topic
            key = msg.key
            val = msg.value
            print(f"[{topic}] sensor={key} → {val}")
    except KeyboardInterrupt:
        print("Зупинено користувачем.")
    except Exception as e:
        print(f"Помилка reader: {e}")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()