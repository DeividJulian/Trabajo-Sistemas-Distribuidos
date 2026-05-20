"""
audit_bridge - Puente RabbitMQ -> Kafka
Copia todos los mensajes de chat (chat.#) a Kafka para auditoria
"""
import os
import json
import time
import pika
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost:5672")
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:29092")
EXCHANGE_NAME = "chat_messages"
KAFKA_TOPIC = "message_audit_log"

producer_kafka = None


def conectar_kafka():
    """Conecta al productor de Kafka"""
    global producer_kafka
    while True:
        try:
            producer_kafka = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None
            )
            print(f"[audit_bridge] Conectado a Kafka en {KAFKA_BROKER}")
            return
        except NoBrokersAvailable:
            print("[audit_bridge] Kafka no disponible. Reintentando en 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[audit_bridge] Error Kafka: {e}. Reintentando en 5s...")
            time.sleep(5)


def al_recibir_mensaje(ch, method, properties, body):
    """Callback: reenviar mensaje de RabbitMQ a Kafka"""
    contenido = body.decode("utf-8")
    datos = json.loads(contenido)
    group = datos.get("group", "unknown").lower()

    print(f"[audit_bridge] Auditando mensaje de {datos.get('user')} en {datos.get('group')}")

    try:
        producer_kafka.send(
            KAFKA_TOPIC,
            key=group,
            value=datos
        )
        producer_kafka.flush()
    except Exception as e:
        print(f"[audit_bridge] Error enviando a Kafka: {e}")

    ch.basic_ack(delivery_tag=method.delivery_tag)


def consumir_rabbitmq():
    """Consume del Topic Exchange chat_messages suscrito a chat.#"""
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn = pika.BlockingConnection(params)
            ch = conn.channel()

            ch.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="topic", durable=True)

            # Cola duradera para auditoria
            ch.queue_declare(queue="audit_queue", durable=True)
            # chat.# = escucha TODOS los grupos
            ch.queue_bind(queue="audit_queue", exchange=EXCHANGE_NAME, routing_key="chat.#")

            print(f"[audit_bridge] Escuchando todos los mensajes de chat (chat.#)")
            ch.basic_consume(queue="audit_queue", on_message_callback=al_recibir_mensaje)
            ch.start_consuming()
        except Exception as e:
            print(f"[audit_bridge] Error RabbitMQ: {e}. Reintentando en 5s...")
            time.sleep(5)


if __name__ == "__main__":
    conectar_kafka()
    consumir_rabbitmq()
