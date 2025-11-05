import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from configs import kafka_config, TOPIC_BUILDING_SENSORS

def iso_now():
    return datetime.now(timezone.utc).isoformat()

def main():
    # Фіксуємо ID датчика на час одного запуску
    sensor_id = str(uuid.uuid4())[:8]  # короткий стабільний ID для цього процесу

    producer = KafkaProducer(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda v: v.encode('utf-8')
    )

    print(f"[producer] sensor_id={sensor_id}, topic={TOPIC_BUILDING_SENSORS}")

    try:
        # Імітуємо надсилання даних кожні 2 секунди 
        for i in range(30):
            payload = {
                "sensor_id": sensor_id,
                "timestamp": iso_now(),
                "temperature": random.randint(25, 45),
                "humidity": random.randint(15, 85)
            }
            # ключ візьмемо як sensor_id (зручно для партиціювання)
            producer.send(TOPIC_BUILDING_SENSORS, key=sensor_id, value=payload)
            producer.flush()
            print(f"→ [{i+1:02d}] sent: {payload}")
            time.sleep(2)
    except KeyboardInterrupt:
        print("Зупинено користувачем.")
    except Exception as e:
        print(f"Помилка відправки: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    main()