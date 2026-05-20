"""
chat_api - Productor de RabbitMQ
Recibe POST /message y publica en el Topic Exchange de RabbitMQ
"""
import os
import json
import time
import pika
from flask import Flask, request, jsonify
from flask_cors import CORS

app = Flask(__name__)
CORS(app)

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost:5672")
EXCHANGE_NAME = "chat_messages"

channel = None
connection = None


def conectar_rabbitmq():
    """Conecta a RabbitMQ con reintentos"""
    global channel, connection
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            # Declarar el Topic Exchange (durable=True para persistencia)
            channel.exchange_declare(
                exchange=EXCHANGE_NAME,
                exchange_type="topic",
                durable=True
            )
            print(f"[chat_api] Conectado a RabbitMQ - Exchange '{EXCHANGE_NAME}' listo")
            break
        except Exception as e:
            print(f"[chat_api] Error conectando a RabbitMQ: {e}. Reintentando en 5s...")
            time.sleep(5)


@app.route("/message", methods=["POST"])
def enviar_mensaje():
    """Recibe un mensaje de chat y lo publica en RabbitMQ"""
    data = request.get_json()

    if not data or not all(k in data for k in ["user", "group", "text"]):
        return jsonify({"error": "Se requieren: user, group, text"}), 400

    user = data["user"]
    group = data["group"]
    text = data["text"]

    # La routing key determina a que grupo va el mensaje
    routing_key = f"chat.{group.lower()}"

    mensaje = json.dumps({
        "user": user,
        "group": group,
        "text": text,
        "timestamp": int(time.time() * 1000)
    })

    try:
        # Publicar con delivery_mode=2 para que sea PERSISTENTE
        channel.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key=routing_key,
            body=mensaje,
            properties=pika.BasicProperties(delivery_mode=2)
        )
        print(f"[chat_api] Mensaje publicado -> routing_key: {routing_key} | {user}: {text}")
        return jsonify({"status": "Mensaje enviado", "routing_key": routing_key}), 200
    except Exception as e:
        print(f"[chat_api] Error publicando mensaje: {e}")
        conectar_rabbitmq()
        return jsonify({"error": "Error al enviar mensaje"}), 500


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "service": "chat_api"}), 200


if __name__ == "__main__":
    conectar_rabbitmq()
    print("[chat_api] Servidor corriendo en puerto 3001")
    app.run(host="0.0.0.0", port=3001)
