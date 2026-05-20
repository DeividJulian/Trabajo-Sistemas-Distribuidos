"""
typing_processor - El Cerebro Stateful
Lee eventos de Kafka (typing_events), mantiene un mapa de estados
y solo publica en RabbitMQ cuando el estado CAMBIA.

Logica:
- Si (ahora - ultimo_timestamp) < 3 segundos -> TYPING
- Si (ahora - ultimo_timestamp) > 3 segundos -> STOPPED
"""
import os
import json
import time
import threading
import pika
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:29092")
RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost:5672")
TOPIC_NAME = "typing_events"
FANOUT_EXCHANGE = "status_updates"

# Mapa de estado: { "Ana_GrupoA": {"timestamp": ..., "status": "TYPING/STOPPED", "user": ..., "group": ...} }
user_status = {}
lock = threading.Lock()

channel_rabbit = None


def conectar_rabbitmq():
    """Conecta a RabbitMQ"""
    global channel_rabbit
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn = pika.BlockingConnection(params)
            channel_rabbit = conn.channel()
            # Fanout Exchange: envia a TODOS los consumidores suscritos
            channel_rabbit.exchange_declare(
                exchange=FANOUT_EXCHANGE,
                exchange_type="fanout",
                durable=True
            )
            print(f"[typing_processor] Conectado a RabbitMQ - Exchange '{FANOUT_EXCHANGE}' listo")
            return
        except Exception as e:
            print(f"[typing_processor] Error conectando RabbitMQ: {e}. Reintentando...")
            time.sleep(5)


def publicar_estado(user, group, status):
    """Publica un cambio de estado en RabbitMQ Fanout"""
    global channel_rabbit
    mensaje = json.dumps({"user": user, "group": group, "status": status})
    try:
        channel_rabbit.basic_publish(
            exchange=FANOUT_EXCHANGE,
            routing_key="",  # Fanout ignora la routing key
            body=mensaje,
            properties=pika.BasicProperties(delivery_mode=2)
        )
        print(f"[typing_processor] Estado publicado -> {user}: {status}")
    except Exception as e:
        print(f"[typing_processor] Error publicando estado: {e}")
        conectar_rabbitmq()


def revisar_estados():
    """Revisa cada segundo si algun usuario dejo de escribir"""
    while True:
        time.sleep(1)
        ahora = int(time.time() * 1000)
        with lock:
            for key, datos in list(user_status.items()):
                tiempo_transcurrido = ahora - datos["timestamp"]
                # Si pasaron mas de 3 segundos y sigue como TYPING -> cambiar a STOPPED
                if datos["status"] == "TYPING" and tiempo_transcurrido > 3000:
                    user_status[key]["status"] = "STOPPED"
                    publicar_estado(datos["user"], datos["group"], "STOPPED")


def consumir_kafka():
    """Consume eventos de Kafka y actualiza el mapa de estados"""
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC_NAME,
                bootstrap_servers=[KAFKA_BROKER],
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                group_id="typing-processor-group",
                auto_offset_reset="latest"
            )
            print(f"[typing_processor] Escuchando topic '{TOPIC_NAME}' en Kafka")

            for mensaje in consumer:
                datos = mensaje.value
                user = datos["user"]
                group = datos["group"]
                key = f"{user}_{group}"

                with lock:
                    estado_anterior = user_status.get(key, {}).get("status", "STOPPED")

                    # Actualizar timestamp
                    user_status[key] = {
                        "timestamp": int(time.time() * 1000),
                        "status": "TYPING",
                        "user": user,
                        "group": group
                    }

                    # Solo publicar si CAMBIO de STOPPED a TYPING
                    if estado_anterior != "TYPING":
                        publicar_estado(user, group, "TYPING")

        except NoBrokersAvailable:
            print("[typing_processor] Kafka no disponible. Reintentando en 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[typing_processor] Error en Kafka: {e}. Reintentando en 5s...")
            time.sleep(5)


if __name__ == "__main__":
    conectar_rabbitmq()

    # Hilo para revisar estados cada segundo
    hilo_revisor = threading.Thread(target=revisar_estados, daemon=True)
    hilo_revisor.start()

    # Consumir Kafka en el hilo principal
    consumir_kafka()
