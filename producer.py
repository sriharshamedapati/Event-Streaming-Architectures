import os
import json
import time
import uuid
import random
import logging
from http.server import HTTPServer, BaseHTTPRequestHandler
from dotenv import load_dotenv

# Load env variables
load_dotenv()

# Logger configuration
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=log_level, format='%(asctime)s [%(levelname)s] %(name)s: %(message)s')
logger = logging.getLogger("Producer")

# Configs
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
TOPIC_NAME = os.getenv("ORDER_TOPIC_NAME", "orders")
EXCHANGE_NAME = os.getenv("ORDER_EXCHANGE_NAME", "order-exchange")

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Producer as KafkaProducer
import pika

# Global status flag used by the /health endpoint
initialized = False


def init_kafka():
    logger.info("Initializing Kafka components...")
    admin_client = AdminClient({'bootstrap.servers': KAFKA_SERVERS})
    topic_list = [NewTopic(TOPIC_NAME, num_partitions=3, replication_factor=1)]
    futures = admin_client.create_topics(topic_list)
    for topic, future in futures.items():
        try:
            future.result()
            logger.info(f"Kafka topic '{topic}' created successfully.")
        except Exception as e:
            if "TopicAlreadyExistsException" in str(e) or "already exists" in str(e).lower():
                logger.info(f"Kafka topic '{topic}' already exists.")
            else:
                logger.error(f"Failed to create Kafka topic '{topic}': {e}")
                raise


def init_rabbitmq():
    logger.info("Initializing RabbitMQ components...")
    params = pika.URLParameters(RABBITMQ_URL)
    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    # Dead Letter Exchange (DLX) — fanout so all failed messages land in failed-orders-q
    channel.exchange_declare(exchange='dlx-exchange', exchange_type='fanout', durable=True)
    channel.queue_declare(queue='failed-orders-q', durable=True)
    channel.queue_bind(exchange='dlx-exchange', queue='failed-orders-q')

    # Direct exchange for main order routing
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='direct', durable=True)

    # Declare main queues with DLX configured; bind to order-exchange via routing key order.created
    queues = ['inventory-q', 'notification-q', 'analytics-q']
    for queue_name in queues:
        channel.queue_declare(
            queue=queue_name,
            durable=True,
            arguments={'x-dead-letter-exchange': 'dlx-exchange'}
        )
        channel.queue_bind(
            exchange=EXCHANGE_NAME,
            queue=queue_name,
            routing_key='order.created'
        )
        logger.info(
            f"RabbitMQ queue '{queue_name}' bound to exchange '{EXCHANGE_NAME}' "
            f"with routing key 'order.created'"
        )

    connection.close()
    logger.info("RabbitMQ components initialized.")


def initialize_infrastructure():
    global initialized
    max_retries = 10
    retry_delay = 5

    for attempt in range(1, max_retries + 1):
        try:
            init_kafka()
            break
        except Exception as e:
            logger.warning(f"Kafka init attempt {attempt}/{max_retries} failed: {e}. Retrying in {retry_delay}s...")
            if attempt == max_retries:
                logger.error("Failed to initialize Kafka after max retries.")
                raise
            time.sleep(retry_delay)

    for attempt in range(1, max_retries + 1):
        try:
            init_rabbitmq()
            break
        except Exception as e:
            logger.warning(f"RabbitMQ init attempt {attempt}/{max_retries} failed: {e}. Retrying in {retry_delay}s...")
            if attempt == max_retries:
                logger.error("Failed to initialize RabbitMQ after max retries.")
                raise
            time.sleep(retry_delay)

    initialized = True
    with open('/tmp/healthy', 'w') as f:
        f.write('OK')
    logger.info("Infrastructure initialization complete. Service marked healthy.")


class MessagePublisher:
    def __init__(self):
        self.kafka_p = KafkaProducer({
            'bootstrap.servers': KAFKA_SERVERS,
            'acks': 'all',
            'linger.ms': 0,
        })
        self.rmq_conn = None
        self.rmq_chan = None
        self._connect_rabbitmq()

    def _connect_rabbitmq(self):
        try:
            params = pika.URLParameters(RABBITMQ_URL)
            self.rmq_conn = pika.BlockingConnection(params)
            self.rmq_chan = self.rmq_conn.channel()
            logger.info("RabbitMQ publisher connection established.")
        except Exception as e:
            logger.error(f"Failed to connect to RabbitMQ for publishing: {e}")

    def publish_kafka(self, key, value):
        try:
            self.kafka_p.produce(
                topic=TOPIC_NAME,
                key=key,
                value=value,
                callback=self._kafka_delivery_report
            )
            self.kafka_p.poll(0)
        except Exception as e:
            logger.error(f"Failed to publish to Kafka: {e}")

    def _kafka_delivery_report(self, err, msg):
        if err is not None:
            logger.error(f"Kafka Delivery failed: {err}")

    def publish_rabbitmq(self, routing_key, value):
        for attempt in range(2):
            try:
                if (self.rmq_conn is None or self.rmq_conn.is_closed
                        or self.rmq_chan is None or self.rmq_chan.is_closed):
                    logger.info("Reconnecting to RabbitMQ...")
                    self._connect_rabbitmq()

                self.rmq_chan.basic_publish(
                    exchange=EXCHANGE_NAME,
                    routing_key=routing_key,
                    body=value,
                    properties=pika.BasicProperties(delivery_mode=2)  # persistent
                )
                return
            except Exception as e:
                logger.warning(f"RabbitMQ publish failed on attempt {attempt}: {e}")
                self.rmq_conn = None
                self.rmq_chan = None
        logger.error("Failed to publish to RabbitMQ after retry.")

    def flush(self):
        self.kafka_p.flush()


def generate_order(size_bytes=0, force_fail=False):
    """Build an order payload.

    ``produced_at`` is set to 0 here and MUST be overwritten by the caller
    immediately before serialization to get the most accurate send-time timestamp.
    Setting it here just ensures the field is always present in the JSON schema.
    """
    order_id = str(uuid.uuid4())
    user_id = f"user_{random.randint(1000, 9999)}"
    product_id = f"prod_{random.randint(100, 999)}"
    amount = -10.0 if force_fail else round(random.uniform(5.0, 500.0), 2)
    timestamp = int(time.time() * 1000)

    payload = {
        "order_id": order_id,
        "user_id": user_id,
        "product_id": product_id,
        "amount": amount,
        "timestamp": timestamp,
        "produced_at": 0,   # placeholder — must be overwritten before serialize
    }

    if size_bytes > 0:
        # Use a real nanosecond timestamp for size-calculation to get accurate padding
        payload["produced_at"] = time.time_ns()
        serialized = json.dumps(payload)
        current_len = len(serialized.encode('utf-8'))
        needed_padding = size_bytes - current_len - 14  # 14 bytes for ,"padding":""
        if needed_padding > 0:
            payload["padding"] = "x" * needed_padding
        # Reset to 0 — the caller will overwrite with the real timestamp before send
        payload["produced_at"] = 0

    return order_id, payload


class HTTPHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # suppress per-request noise

    def do_GET(self):
        if self.path == '/health':
            code = 200 if initialized else 503
            body = json.dumps({"status": "healthy" if initialized else "starting"}).encode()
            self.send_response(code)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        if self.path == '/produce':
            content_length = int(self.headers['Content-Length'])
            post_data = self.rfile.read(content_length)
            params = json.loads(post_data.decode('utf-8'))

            count = params.get('count', 1)
            broker = params.get('broker', 'both')   # 'kafka', 'rabbitmq', 'both'
            size = params.get('size', 0)
            delay_ms = params.get('delay_ms', 0)
            fail_ratio = params.get('fail_ratio', 0.0)

            logger.info(
                f"Received request to produce {count} messages to {broker} "
                f"(size: {size}B, fail_ratio: {fail_ratio})"
            )

            sent_kafka = 0
            sent_rabbitmq = 0

            for _ in range(count):
                force_fail = (random.random() < fail_ratio)
                order_id, payload = generate_order(size_bytes=size, force_fail=force_fail)

                if broker in ('kafka', 'both'):
                    # Stamp produced_at as late as possible for accuracy
                    payload["produced_at"] = time.time_ns()
                    raw_val = json.dumps(payload)
                    publisher.publish_kafka(key=order_id, value=raw_val)
                    sent_kafka += 1

                if broker in ('rabbitmq', 'both'):
                    payload["produced_at"] = time.time_ns()
                    raw_val = json.dumps(payload)
                    publisher.publish_rabbitmq(routing_key='order.created', value=raw_val)
                    sent_rabbitmq += 1

                if delay_ms > 0:
                    time.sleep(delay_ms / 1000.0)

            publisher.flush()

            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({
                "status": "success",
                "sent_kafka": sent_kafka,
                "sent_rabbitmq": sent_rabbitmq,
            }).encode())
        else:
            self.send_response(404)
            self.end_headers()


if __name__ == '__main__':
    initialize_infrastructure()
    publisher = MessagePublisher()

    server_address = ('', 8000)
    httpd = HTTPServer(server_address, HTTPHandler)
    logger.info("Producer API server listening on port 8000...")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        logger.info("Shutting down Producer API server...")
        httpd.server_close()
