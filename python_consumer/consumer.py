import os
import json
import time
import logging
from kafka import KafkaConsumer
from kafka.errors import  NoBrokersAvailable, KafkaConnectionError
import requests 
import json
from io import BytesIO
from hdfs import InsecureClient
 

# Initialisation des logs
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("weather_stream_consumer")


# Lecture config du broker
kafka_server = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

def upload_json_to_hdfs(json_obj, country, city, hdfs_host='http://localhost:9870', hdfs_user='root'):
    print(country, city)
    # Init WebHDFS client
    client = InsecureClient(hdfs_host, user=hdfs_user)
 

    # Construire le chemin HDFS
    hdfs_dir = f"/hdfs-data/{country}/{city}"
    hdfs_file_path = f"{hdfs_dir}/alerts.json"

    # Créer le dossier (si pas déjà là)
    client.makedirs(hdfs_dir)

    # Convertir l'objet JSON en string + BytesIO (flux mémoire)
    json_data = json.dumps(json_obj, indent=2)
    json_stream = BytesIO(json_data.encode('utf-8'))

    # Uploader dans HDFS
    client.write(hdfs_file_path, data=json_stream, overwrite=True)

    print(f"✅ Objet JSON uploadé vers : {hdfs_file_path}")


def create_consumer():
    try:
        return KafkaConsumer(
            'weather_transformed',
            bootstrap_servers=[kafka_server],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        )
    except NoBrokersAvailable as e:
        logger.error("Kafka non disponible : %s", e)
        return None
    except Exception as e:
        logger.exception("Erreur inattendue lors de la création du consumer : %s", e)
        return None
    



def main():
    consumer = None

    while consumer is None:
        logger.info("Tentative de connexion à Kafka à %s ...", kafka_server)
        consumer = create_consumer()
        if consumer is None:
            logger.warning("Connexion échouée. Nouvelle tentative dans 5s...")
            time.sleep(5)

    logger.info("Connexion à Kafka réussie.")
    logger.info("En attente de messages sur le topic 'weather_stream'...")

    while True:
        try:
            for message in consumer:
                logger.info("message reçu : %s", message.value)
                upload_json_to_hdfs(message.value, message.value["country"], message.value["city"])
        except KafkaConnectionError as e:
            logger.error("Connexion perdue à Kafka : %s", e)
            time.sleep(5)
            consumer = None
            while consumer is None:
                consumer = create_consumer()
                time.sleep(5)
        except Exception as e:
            logger.exception("Erreur inattendue pendant la lecture : %s", e)
            time.sleep(2)

if __name__ == "__main__":
    main()
