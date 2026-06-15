# Importing necessary libraries and modules
import os
import requests
import json
import time
import hashlib
import logging
from confluent_kafka import Producer, admin
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logging.basicConfig(level=logging.INFO, format='%(asctime)s:%(funcName)s:%(levelname)s:%(message)s')
logger = logging.getLogger("kafka_producer")

API_ENDPOINT = "https://randomuser.me/api/?results=1"
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "names_topic")
KAFKA_DLQ_TOPIC = os.environ.get("KAFKA_DLQ_TOPIC", "names_topic_dlq")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka_broker_1:19092,kafka_broker_2:19093,kafka_broker_3:19094")
PAUSE_INTERVAL = int(os.environ.get("PAUSE_INTERVAL", "10"))
STREAMING_DURATION = int(os.environ.get("STREAMING_DURATION", "120"))
MAX_RETRIES = 3
REQUEST_TIMEOUT = 10

_client = None

def _get_admin_client():
    global _client
    if _client is None:
        _client = admin.AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    return _client

def ensure_topics_exist():
    admin_client = _get_admin_client()
    existing = admin_client.list_topics(timeout=10).topics.keys()
    topics_to_create = []
    for topic in [KAFKA_TOPIC, KAFKA_DLQ_TOPIC]:
        if topic not in existing:
            topics_to_create.append(admin.NewTopic(topic, 3, 1))
    if topics_to_create:
        admin_client.create_topics(topics_to_create, validate_only=False)
        logger.info(f"Created topics: {[t.topic for t in topics_to_create]}")

def _build_session():
    session = requests.Session()
    retry = Retry(total=MAX_RETRIES, backoff_factor=1.0, status_forcelist=[429, 500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session

def retrieve_user_data(url=API_ENDPOINT) -> dict:
    session = _build_session()
    try:
        response = session.get(url, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        results = response.json().get("results")
        if not results:
            raise ValueError("Empty results from API")
        return results[0]
    except requests.RequestException as e:
        logger.error(f"API request failed after {MAX_RETRIES} retries: {e}")
        raise

def transform_user_data(data: dict) -> dict:
    """Formats the fetched user data for Kafka streaming."""
    return {
        "name": f"{data['name']['title']}. {data['name']['first']} {data['name']['last']}",
        "gender": data["gender"],
        "address": f"{data['location']['street']['number']}, {data['location']['street']['name']}",  
        "city": data['location']['city'],
        "nation": data['location']['country'],  
        "zip": encrypt_zip(data['location']['postcode']),  
        "latitude": float(data['location']['coordinates']['latitude']),
        "longitude": float(data['location']['coordinates']['longitude']),
        "email": data["email"]
    }

def encrypt_zip(zip_code):  
    """Hashes the zip code using MD5 and returns its integer representation."""
    zip_str = str(zip_code)
    return int(hashlib.md5(zip_str.encode()).hexdigest(), 16)

def publish_to_kafka(producer, topic, data, key=None):
    try:
        producer.produce(topic, value=json.dumps(data).encode("utf-8"), key=key, callback=delivery_status)
        producer.flush()
    except Exception as e:
        logger.error(f"Failed to publish to Kafka topic {topic}: {e}")
        raise

def send_to_dlq(dlq_producer, data, error):
    try:
        dlq_payload = {"original_data": data, "error": str(error), "timestamp": time.time()}
        dlq_producer.produce(KAFKA_DLQ_TOPIC, value=json.dumps(dlq_payload).encode("utf-8"))
        dlq_producer.flush()
        logger.warning(f"Message sent to DLQ topic {KAFKA_DLQ_TOPIC}")
    except Exception as dlq_err:
        logger.error(f"Failed to write to DLQ: {dlq_err}")

def delivery_status(err, msg):
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(f"Message delivered to {msg.topic()} [Partition: {msg.partition()}]")

def initiate_stream():
    ensure_topics_exist()
    producer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "producer_instance",
        "retries": 3,
        "acks": "all"
    }
    kafka_producer = Producer(producer_config)
    dlq_producer = Producer(producer_config)

    start = time.time()
    while time.time() - start < STREAMING_DURATION:
        try:
            raw_data = retrieve_user_data()
            kafka_formatted_data = transform_user_data(raw_data)
            publish_to_kafka(kafka_producer, KAFKA_TOPIC, kafka_formatted_data)
            logger.info(f"Published record for {kafka_formatted_data['name']}")
        except Exception as e:
            logger.error(f"Stream cycle failed: {e}")
            try:
                if "kafka_formatted_data" in dir():
                    send_to_dlq(dlq_producer, kafka_formatted_data, e)
            except Exception:
                pass
        time.sleep(PAUSE_INTERVAL)

    kafka_producer.flush()
    dlq_producer.flush()
    logger.info("Streaming session complete")

if __name__ == "__main__":
    initiate_stream()
