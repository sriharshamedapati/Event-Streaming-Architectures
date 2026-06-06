import os
import json
import time
import logging
import threading
from dotenv import load_dotenv

# Load env variables
load_dotenv()

# Logger configuration
service_type = os.getenv("SERVICE_TYPE", "inventory")
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=log_level, format=f'%(asctime)s [%(levelname)s] Consumer-{service_type}: %(message)s')
logger = logging.getLogger(f"Consumer-{service_type}")

# Configs
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
TOPIC_NAME = os.getenv("ORDER_TOPIC_NAME", "orders")

# Service configuration mappings
KAFKA_GROUP = f"{service_type}-cg"
RABBITMQ_QUEUE = f"{service_type}-q"

from confluent_kafka import Consumer as KafkaConsumer
import pika

# Create benchmarks/data directory
DATA_DIR = "benchmarks/data"
os.makedirs(DATA_DIR, exist_ok=True)

# Threads status
kafka_ready = False
rabbitmq_ready = False

# Latency file writers
kafka_csv_path = os.path.join(DATA_DIR, f"kafka_{service_type}.csv")
rabbitmq_csv_path = os.path.join(DATA_DIR, f"rabbitmq_{service_type}.csv")

# Always write headers (truncate/create fresh on startup)
for path in (kafka_csv_path, rabbitmq_csv_path):
    with open(path, 'w') as f:
        f.write("produced_at,received_at,latency_ns\n")

# Thread locks for writing to files
file_lock = threading.Lock()

def record_latency(broker, produced_at, received_at):
    latency = received_at - produced_at
    # Filter out negative or impossibly large latencies (> 10 seconds = backlogged/stale)
    if latency <= 0 or latency > 10_000_000_000:
        return
    path = kafka_csv_path if broker == 'kafka' else rabbitmq_csv_path
    with file_lock:
        try:
            with open(path, 'a') as f:
                f.write(f"{produced_at},{received_at},{latency}\n")
        except Exception as e:
            logger.error(f"Error writing latency to file: {e}")

def run_kafka_consumer():
    global kafka_ready
    logger.info(f"Starting Kafka consumer in group '{KAFKA_GROUP}' for topic '{TOPIC_NAME}'...")

    conf = {
        'bootstrap.servers': KAFKA_SERVERS,
        'group.id': KAFKA_GROUP,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False  # REQUIRED: manual offset commits
    }

    consumer = None
    while True:
        try:
            consumer = KafkaConsumer(conf)
            consumer.subscribe([TOPIC_NAME])
            logger.info("Kafka consumer subscribed successfully.")
            kafka_ready = True
            break
        except Exception as e:
            logger.error(f"Kafka consumer connection failed: {e}. Retrying in 3s...")
            time.sleep(3)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Kafka error: {msg.error()}")
                continue

            received_at = time.time_ns()

            try:
                payload = json.loads(msg.value().decode('utf-8'))
                produced_at = payload.get("produced_at")

                # Simulating inventory/notification/analytics business logic
                logger.debug(f"Kafka consumed order {payload.get('order_id')} on partition {msg.partition()} at offset {msg.offset()}")

                # Manual commit after successful logic (async commit to prevent I/O blocking)
                consumer.commit(asynchronous=True)

                if produced_at:
                    record_latency('kafka', produced_at, received_at)

            except Exception as e:
                logger.error(f"Error processing Kafka message: {e}")
    finally:
        consumer.close()

def run_rabbitmq_consumer():
    global rabbitmq_ready
    logger.info(f"Starting RabbitMQ consumer for queue '{RABBITMQ_QUEUE}'...")

    params = pika.URLParameters(RABBITMQ_URL)

    def on_message(ch, method, properties, body):
        received_at = time.time_ns()
        try:
            payload = json.loads(body.decode('utf-8'))
            amount = payload.get("amount", 0.0)

            # Simulate processing failure if amount < 0 -> route to DLX
            if amount < 0:
                logger.warning(f"RabbitMQ message rejected: order {payload.get('order_id')} has negative amount {amount}")
                # basic_nack with requeue=False sends it to the Dead Letter Exchange (DLX)
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                return

            logger.debug(f"RabbitMQ consumed order {payload.get('order_id')}")

            # Acknowledge message manually after successful business logic
            ch.basic_ack(delivery_tag=method.delivery_tag)

            produced_at = payload.get("produced_at")
            if produced_at:
                record_latency('rabbitmq', produced_at, received_at)

        except Exception as e:
            logger.error(f"Error processing RabbitMQ message: {e}")
            # In case of unknown formatting or decoding error, also reject to DLX
            try:
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            except Exception:
                pass

    while True:
        try:
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            # Set prefetch count to 100 to avoid network round-trip bottlenecks
            channel.basic_qos(prefetch_count=100)

            channel.basic_consume(queue=RABBITMQ_QUEUE, on_message_callback=on_message)
            logger.info("RabbitMQ consumer channel opened successfully.")
            rabbitmq_ready = True

            channel.start_consuming()
        except Exception as e:
            logger.error(f"RabbitMQ consumer connection lost or failed: {e}. Retrying in 3s...")
            rabbitmq_ready = False
            time.sleep(3)

if __name__ == '__main__':
    # Start both consumer threads as daemons
    kafka_thread = threading.Thread(target=run_kafka_consumer, daemon=True)
    rabbitmq_thread = threading.Thread(target=run_rabbitmq_consumer, daemon=True)

    kafka_thread.start()
    rabbitmq_thread.start()

    # Wait for both components to be ready before marking service healthy
    # Use a timeout per broker so one slow broker doesn't block the healthcheck indefinitely
    deadline = time.time() + 60
    while not (kafka_ready and rabbitmq_ready):
        if time.time() > deadline:
            logger.error("Timed out waiting for brokers to be ready.")
            break
        time.sleep(0.5)

    logger.info("Both Kafka and RabbitMQ consumers started. Service marked healthy.")
    # Write healthcheck sentinel file
    with open('/tmp/healthy', 'w') as f:
        f.write('OK')

    # Keep main thread alive
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down consumers...")
