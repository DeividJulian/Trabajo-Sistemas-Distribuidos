"""
analytics_service - Consumidor de Kafka
Lee el log de auditoria y muestra estadisticas en consola
"""
import os
import json
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:29092")
KAFKA_TOPIC = "message_audit_log"

# Contador de mensajes por grupo
estadisticas = {}


def consumir_kafka():
    """Consume del topic message_audit_log y muestra estadisticas"""
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_BROKER],
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                group_id="analytics-group",
                auto_offset_reset="earliest"
            )
            print(f"[analytics_service] Leyendo topic '{KAFKA_TOPIC}'...")

            for mensaje in consumer:
                datos = mensaje.value
                group = datos.get("group", "Desconocido")
                user = datos.get("user", "?")
                text = datos.get("text", "")

                # Actualizar estadisticas
                if group not in estadisticas:
                    estadisticas[group] = 0
                estadisticas[group] += 1

                print(f"[analytics_service] Mensajes totales en {group}: {estadisticas[group]}")
                print(f"  -> {user}: {text}")

        except NoBrokersAvailable:
            print("[analytics_service] Kafka no disponible. Reintentando en 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[analytics_service] Error: {e}. Reintentando en 5s...")
            time.sleep(5)


if __name__ == "__main__":
    consumir_kafka()
