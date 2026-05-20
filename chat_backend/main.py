"""
chat_backend - Lector de RabbitMQ -> WebSocket
Lee mensajes del Topic Exchange de RabbitMQ y los envia
a todos los clientes conectados por WebSocket (puerto 8081)
"""
import os
import json
import time
import asyncio
import threading
import pika
import websockets

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost:5672")
EXCHANGE_NAME = "chat_messages"
QUEUE_NAME = "chat_group_a_queue"
BINDING_KEY = "chat.grupoa"

# Conjunto de clientes WebSocket conectados
clientes_ws = set()
loop = None


async def manejador_websocket(websocket):
    """Maneja cada cliente WebSocket que se conecta"""
    clientes_ws.add(websocket)
    print(f"[chat_backend] Cliente WebSocket conectado. Total: {len(clientes_ws)}")
    try:
        await websocket.wait_closed()
    finally:
        clientes_ws.discard(websocket)
        print(f"[chat_backend] Cliente desconectado. Total: {len(clientes_ws)}")


async def broadcast(mensaje):
    """Envia un mensaje a todos los clientes conectados"""
    if clientes_ws:
        desconectados = set()
        for ws in clientes_ws.copy():
            try:
                await ws.send(mensaje)
            except Exception:
                desconectados.add(ws)
        clientes_ws.difference_update(desconectados)


def al_recibir_mensaje(ch, method, properties, body):
    """Callback cuando llega un mensaje de RabbitMQ"""
    contenido = body.decode("utf-8")
    print(f"[chat_backend] Mensaje recibido de RabbitMQ: {contenido}")

    # Enviar a todos los clientes WebSocket conectados
    if loop and not loop.is_closed():
        asyncio.run_coroutine_threadsafe(broadcast(contenido), loop)

    ch.basic_ack(delivery_tag=method.delivery_tag)


def consumir_rabbitmq():
    """Hilo que consume mensajes de RabbitMQ"""
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn = pika.BlockingConnection(params)
            ch = conn.channel()

            # Declarar exchange y cola DURADERA
            ch.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="topic", durable=True)
            ch.queue_declare(queue=QUEUE_NAME, durable=True)
            ch.queue_bind(queue=QUEUE_NAME, exchange=EXCHANGE_NAME, routing_key=BINDING_KEY)

            print(f"[chat_backend] Escuchando cola '{QUEUE_NAME}' con key '{BINDING_KEY}'")
            ch.basic_consume(queue=QUEUE_NAME, on_message_callback=al_recibir_mensaje)
            ch.start_consuming()
        except Exception as e:
            print(f"[chat_backend] Error en RabbitMQ: {e}. Reintentando en 5s...")
            time.sleep(5)


async def main():
    global loop
    loop = asyncio.get_event_loop()

    # Iniciar consumidor de RabbitMQ en hilo separado
    hilo = threading.Thread(target=consumir_rabbitmq, daemon=True)
    hilo.start()

    # Iniciar servidor WebSocket
    print("[chat_backend] WebSocket escuchando en puerto 8081")
    async with websockets.serve(manejador_websocket, "0.0.0.0", 8081):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
