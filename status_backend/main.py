"""
status_backend - RabbitMQ Fanout -> WebSocket
Lee estados del Fanout Exchange de RabbitMQ y los envia
a todos los clientes conectados por WebSocket (puerto 8082)
"""
import os
import json
import time
import asyncio
import threading
import pika
import websockets

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost:5672")
FANOUT_EXCHANGE = "status_updates"

clientes_ws = set()
loop = None


async def manejador_websocket(websocket):
    """Maneja cada cliente WebSocket"""
    clientes_ws.add(websocket)
    print(f"[status_backend] Cliente conectado. Total: {len(clientes_ws)}")
    try:
        await websocket.wait_closed()
    finally:
        clientes_ws.discard(websocket)
        print(f"[status_backend] Cliente desconectado. Total: {len(clientes_ws)}")


async def broadcast(mensaje):
    """Envia estado a todos los clientes"""
    if clientes_ws:
        desconectados = set()
        for ws in clientes_ws.copy():
            try:
                await ws.send(mensaje)
            except Exception:
                desconectados.add(ws)
        clientes_ws.difference_update(desconectados)


def al_recibir_estado(ch, method, properties, body):
    """Callback cuando llega un estado de RabbitMQ"""
    contenido = body.decode("utf-8")
    datos = json.loads(contenido)
    print(f"[status_backend] Estado recibido: {datos['user']} -> {datos['status']}")

    if loop and not loop.is_closed():
        asyncio.run_coroutine_threadsafe(broadcast(contenido), loop)


def consumir_rabbitmq():
    """Hilo que consume del Fanout Exchange"""
    while True:
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            conn = pika.BlockingConnection(params)
            ch = conn.channel()

            ch.exchange_declare(exchange=FANOUT_EXCHANGE, exchange_type="fanout", durable=True)

            # Cola exclusiva y temporal (se elimina cuando el servicio se desconecta)
            result = ch.queue_declare(queue="", exclusive=True)
            cola = result.method.queue
            ch.queue_bind(queue=cola, exchange=FANOUT_EXCHANGE, routing_key="")

            print(f"[status_backend] Escuchando Fanout Exchange '{FANOUT_EXCHANGE}'")
            ch.basic_consume(queue=cola, on_message_callback=al_recibir_estado, auto_ack=True)
            ch.start_consuming()
        except Exception as e:
            print(f"[status_backend] Error en RabbitMQ: {e}. Reintentando en 5s...")
            time.sleep(5)


async def main():
    global loop
    loop = asyncio.get_event_loop()

    hilo = threading.Thread(target=consumir_rabbitmq, daemon=True)
    hilo.start()

    print("[status_backend] WebSocket escuchando en puerto 8082")
    async with websockets.serve(manejador_websocket, "0.0.0.0", 8082):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
