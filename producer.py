import json
import time
import random
from kafka import KafkaProducer

# Configuración del productor
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = 'datos-procesamiento'

print(f"Iniciando el envío de datos al topic '{topic_name}'...")

try:
    while True:
        # Generamos un payload simulado
        data = {
            'sensor_id': random.randint(1, 5),
            'temperatura': round(random.uniform(20.0, 35.0), 2),
            'timestamp': int(time.time())
        }
        
        # Enviamos el mensaje
        producer.send(topic_name, value=data)
        print(f"Mensaje enviado: {data}")
        
        # Pausa de 1 segundo entre envíos
        time.sleep(1)
except KeyboardInterrupt:
    print("\nDeteniendo el productor...")
finally:
    producer.close()