import json
from kafka import KafkaConsumer, KafkaProducer
from configs import (
    kafka_config,
    TOPIC_BUILDING_SENSORS,
    TOPIC_TEMPERATURE_ALERTS,
    TOPIC_HUMIDITY_ALERTS
)

TEMP_HIGH = 40
HUM_HIGH = 80
HUM_LOW  = 20

def make_producer():
    return KafkaProducer(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda v: v.encode('utf-8')
    )

def main():
    consumer = KafkaConsumer(
        TOPIC_BUILDING_SENSORS,
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        key_deserializer=lambda v: v.decode('utf-8') if v else None,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='alerts_processor_group_v1',
    )

    producer = make_producer()

    print(f"[processor] subscribed to: {TOPIC_BUILDING_SENSORS}")
    print(f"[processor] will publish to: {TOPIC_TEMPERATURE_ALERTS}, {TOPIC_HUMIDITY_ALERTS}")

    try:
        for msg in consumer:
            data = msg.value
            sensor_id = data.get("sensor_id")
            ts = data.get("timestamp")
            temp = data.get("temperature")
            hum  = data.get("humidity")

            # Перевірки порогів:
            if temp is not None and temp > TEMP_HIGH:
                alert = {
                    "sensor_id": sensor_id,
                    "timestamp": ts,
                    "temperature": temp,
                    "message": f"Температура перевищила {TEMP_HIGH}°C"
                }
                producer.send(TOPIC_TEMPERATURE_ALERTS, key=sensor_id or "", value=alert)
                producer.flush()
                print(f"→ temp alert: {alert}")

            if hum is not None and (hum > HUM_HIGH or hum < HUM_LOW):
                reason = "вище" if hum > HUM_HIGH else "нижче"
                alert = {
                    "sensor_id": sensor_id,
                    "timestamp": ts,
                    "humidity": hum,
                    "message": f"Вологість {reason} допустимого порогу ({HUM_LOW}–{HUM_HIGH})%"
                }
                producer.send(TOPIC_HUMIDITY_ALERTS, key=sensor_id or "", value=alert)
                producer.flush()
                print(f"→ humidity alert: {alert}")

    except KeyboardInterrupt:
        print("Зупинено користувачем.")
    except Exception as e:
        print(f"Помилка процесора: {e}")
    finally:
        producer.close()
        consumer.close()

if __name__ == "__main__":
    main()