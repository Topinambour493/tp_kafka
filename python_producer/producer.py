import time
import random
import json
import string
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaTimeoutError, KafkaConnectionError
import logging

# Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("weather-producer")

def create_producer():
    try:
        return KafkaProducer(
            bootstrap_servers=["kafka:9092"],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            retries=5
        )
    except NoBrokersAvailable as e:
        logger.error("Aucun broker Kafka disponible. Erreur : %s", e)
        return None

def main():
    producer = None
    while producer is None:
        logger.info("Tentative de connexion à Kafka...")
        producer = create_producer()
        if producer is None:
            logger.warning("Échec de connexion à Kafka. Nouvelle tentative dans 5s...")
            time.sleep(5)

    logger.info("Connexion au broker Kafka établie.")

    try:
        future = producer.send("weather_stream", {"msg": "Hello Kafka"})
        result = future.get(timeout=10)  # Optionnel : blocage pour obtenir confirmation
        logger.info("Message envoyé: %s", {"msg": "Hello Kafka"})
    except KafkaTimeoutError as e:
        logger.error("Timeout Kafka : %s", e)
    except KafkaConnectionError as e:
        logger.error("Perte de connexion à Kafka : %s", e)
    except Exception as e:
        logger.exception("Erreur inattendue : %s", e)


if __name__ == "__main__":
    main()
