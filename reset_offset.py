import os
import sys
import logging
import uuid
from dotenv import load_dotenv
from confluent_kafka.admin import AdminClient, ConsumerGroupTopicPartitions
from confluent_kafka import Consumer, TopicPartition

# Load environment variables
load_dotenv()

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] ResetOffset: %(message)s')
logger = logging.getLogger("ResetOffset")

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("ORDER_TOPIC_NAME", "orders")
GROUP = "analytics-cg"

def reset_offset():
    logger.info(f"Connecting to Kafka Admin Client at {KAFKA_SERVERS}...")
    admin_client = AdminClient({'bootstrap.servers': KAFKA_SERVERS})

    # 1. Fetch committed offsets for analytics-cg using Admin Client (decoupled from group join)
    try:
        req = [ConsumerGroupTopicPartitions(GROUP)]
        futures = admin_client.list_consumer_group_offsets(req)

        # Get offsets for our group
        offsets_res = futures[GROUP].result()
        committed_tps = offsets_res.topic_partitions

        # Build map of committed partition -> offset
        committed_map = {tp.partition: tp.offset for tp in committed_tps if tp.topic == TOPIC}

        # Instantiate a temporary consumer with a unique randomized group ID
        # to fetch topic metadata and watermarks without joining the target group
        temp_consumer = Consumer({
            'bootstrap.servers': KAFKA_SERVERS,
            'group.id': f"temp-reset-group-{uuid.uuid4()}",
            'enable.auto.commit': False
        })

        # Get metadata
        metadata = temp_consumer.list_topics(TOPIC, timeout=10.0)
        topic_metadata = metadata.topics.get(TOPIC)
        if not topic_metadata:
            logger.error(f"Topic '{TOPIC}' not found.")
            temp_consumer.close()
            sys.exit(1)

        partitions = list(topic_metadata.partitions.keys())
        logger.info(f"Partitions for topic '{TOPIC}': {partitions}")

        target_tps = []
        for p in partitions:
            tp = TopicPartition(TOPIC, p)
            # Query watermarks
            low, high = temp_consumer.get_watermark_offsets(tp, timeout=10.0)

            current_offset = committed_map.get(p, -1)
            # If no offset has been committed, default to the high watermark (end of log)
            if current_offset < 0:
                current_offset = high

            new_offset = max(low, current_offset - 100)
            logger.info(f"Partition {p}: current={current_offset}, earliest={low}, target={new_offset}")

            target_tps.append(TopicPartition(TOPIC, p, new_offset))

        temp_consumer.close()

    except Exception as e:
        logger.error(f"Error querying partitions or offsets: {e}")
        sys.exit(1)

    # 2. Use AdminClient to commit the new offsets to the group.
    #    alter_consumer_group_offsets requires a ConsumerGroupTopicPartitions wrapper.
    logger.info(f"Altering offsets for consumer group '{GROUP}'...")
    try:
        # Wrap target partitions in the required ConsumerGroupTopicPartitions object
        cgtp = ConsumerGroupTopicPartitions(GROUP, target_tps)
        fs = admin_client.alter_consumer_group_offsets([cgtp])

        # Wait for futures — keyed by group id
        result = fs[GROUP].result()
        for tp in result.topic_partitions:
            if tp.error:
                logger.error(f"Error altering offset for partition {tp.partition}: {tp.error}")
            else:
                logger.info(f"Successfully altered offset for {tp.topic} partition {tp.partition} to {tp.offset}")

        logger.info(f"Successfully reset offsets for group '{GROUP}'.")
    except Exception as e:
        logger.error(f"Failed to alter offsets: {e}")
        logger.error("Make sure that the consumer group has no active members (stop the 'analytics-service' container first).")
        sys.exit(1)

if __name__ == "__main__":
    reset_offset()
