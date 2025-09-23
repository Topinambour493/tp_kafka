import sys
import json
import requests
from kafka import KafkaProducer

def fetch_weather_data(latitude, longitude):
    """
    Fetch current weather data from Open-Meteo API for the given latitude and longitude.
    """
    url = f"https://api.open-meteo.com/v1/forecast?latitude={latitude}&longitude={longitude}&current_weather=true"
    response = requests.get(url)
    if response.status_code == 200:
        return response.json()
    else:
        raise Exception(f"Failed to fetch weather data: {response.status_code}, {response.text}")

def send_to_kafka(producer, topic, data):
    """
    Send data to the specified Kafka topic.
    """
    producer.send(topic, value=data)
    producer.flush()

def main():
    if len(sys.argv) != 3:
        print("Usage: python current_weather.py <latitude> <longitude>")
        sys.exit(1)

    latitude = float(sys.argv[1])
    longitude = float(sys.argv[2])

    # Kafka configuration
    kafka_broker = 'localhost:9092'  
    kafka_topic = 'weather_stream'

    # Initialize Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=kafka_broker,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    try:
        # Fetch weather data
        weather_data = fetch_weather_data(latitude, longitude)
        print(f"Fetched weather data: {weather_data}")

        # Send data to Kafka
        send_to_kafka(producer, kafka_topic, weather_data)
        print(f"Weather data sent to Kafka topic '{kafka_topic}'")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    main()

