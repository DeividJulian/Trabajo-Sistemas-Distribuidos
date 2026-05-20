"""
typing_api - Productor de Kafka
Recibe POST /typing y publica en el topic typing_events de Kafka
"""
import os
import json
import time
from flask import Flask, request, jsonify
from flask_cors import CORS
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

app = Flask(__name__)
CORS(app)

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:29092")
TOPIC_NAME = "typing_events"

producer = None


def conectar_kafka():
    """Conecta a Kafka con reintentos"""
    global producer
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None
            )
            print(f"[typing_api] Conectado a Kafka en {KAFKA_BROKER}")
            break
        except NoBrokersAvailable:
            print(f"[typing_api] Kafka no disponible. Reintentando en 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[typing_api] Error conectando a Kafka: {e}. Reintentando en 5s...")
            time.sleep(5)


@app.route("/typing", methods=["POST"])
def evento_typing():
    """Recibe evento de 'esta escribiendo' y lo publica en Kafka"""
    data = request.get_json()

    if not data or not all(k in data for k in ["user", "group"]):
        return jsonify({"error": "Se requieren: user, group"}), 400

    user = data["user"]
    group = data["group"]

    evento = {
        "user": user,
        "group": group,
        "timestamp": int(time.time() * 1000)
    }

    try:
        # Usar el grupo como KEY garantiza orden por particion
        producer.send(
            TOPIC_NAME,
            key=group.lower(),
            value=evento
        )
        producer.flush()
        print(f"[typing_api] Evento enviado a Kafka -> {user} esta escribiendo en {group}")
        return jsonify({"status": "Evento efimero enviado"}), 202
    except Exception as e:
        print(f"[typing_api] Error enviando a Kafka: {e}")
        return jsonify({"error": "Error al procesar evento"}), 500


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "service": "typing_api"}), 200


if __name__ == "__main__":
    conectar_kafka()
    print("[typing_api] Servidor corriendo en puerto 3002")
    app.run(host="0.0.0.0", port=3002)
