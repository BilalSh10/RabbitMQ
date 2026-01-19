import pika
import json

RABBITMQ_URL = "localhost"
QUEUE_NAME = "tasks_queue"

def callback(ch, method, properties, body):
    message = json.loads(body)
    print("Received:", message)
    
    msg_type = message.get("type")

    if msg_type == "PROCESS_TRUCK":
        print("Processing truck:", message.get("payload"))
    else:
        print("Unknown message type:", msg_type)

    ch.basic_ack(delivery_tag=method.delivery_tag)


def start_consumer():
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_URL)
    )
    channel = connection.channel()

    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue=QUEUE_NAME,
        on_message_callback=callback
    )

    print("Waiting for messages...")
    channel.start_consuming()
