import json
from kafka import KafkaConsumer

# Configuración del consumidor
consumer = KafkaConsumer(
    'datos-procesamiento',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest', # Comienza a leer desde el principio si no hay offset guardado
    enable_auto_commit=True,
    group_id='mi-grupo-procesamiento',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Esperando mensajes... (Presiona Ctrl+C para salir)")

try:
    for message in consumer:
        datos = message.value
        print(f"Recibido -> Sensor: {datos['sensor_id']} | Temp: {datos['temperatura']}°C")
except KeyboardInterrupt:
    print("\nDeteniendo el consumidor...")
finally:
    consumer.close()