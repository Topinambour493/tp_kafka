import sys
import json
import requests
import time
from kafka import KafkaProducer

def fetch_weather_data(latitude, longitude):
    """
    Fetch current weather data from Open-Meteo API for the given latitude and longitude.
    """
    url = f"https://api.open-meteo.com/v1/forecast?latitude={latitude}&longitude={longitude}&current_weather=true&wind_speed_unit=ms"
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

def get_wind_alert_level(windspeed):
    if windspeed < 10:
        return "level_0"
    if windspeed <= 20:
        return "level_1"
    return "level_2"

def get_heat_alert_level(temperature):
    if temperature < 25:
        return "level_0"
    if temperature <= 35:
        return "level_1"
    return "level_2"

def transform_weather(weather_data, city, country):
    weather_transformed = weather_data
    weather_transformed["wind_alert_level"] = get_wind_alert_level(weather_transformed["current_weather"]["windspeed"])
    weather_transformed["heat_alert_level"] = get_heat_alert_level(weather_transformed["current_weather"]["temperature"])
    weather_transformed["event_time"] = time.time()
    weather_transformed["country"] = country
    weather_transformed["city"] = city
    return weather_transformed


def get_geo(city, country_code):
    url = f"https://geocoding-api.open-meteo.com/v1/search?name={city}&count=1&language=en&format=json&countryCode={country_code}"
    response = requests.get(url)
    if response.status_code == 200:
        res =  response.json()
        return res["results"][0]["latitude"], res["results"][0]["longitude"], res["results"][0]["country"]
    else:
        raise Exception(f"Failed to fetch geo data: {response.status_code}, {response.text}")
    

def main():
    if len(sys.argv) != 3:
        print("Usage: python current_weather.py <latitude> <longitude>")
        sys.exit(1)

    city = sys.argv[1]
    country_code = sys.argv[2]

    latitude, longitude, country = get_geo(city, country_code)

    # Kafka configuration
    kafka_broker = 'localhost:9092'  
    kafka_topic = 'weather_transformed'

    # Initialize Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=kafka_broker,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    try:
        while True:
            # Fetch weather data
            weather_data = fetch_weather_data(latitude, longitude)
            weather_transformed = transform_weather(weather_data, city, country)
            print(f"Fetched weather data: {weather_transformed}")

            # Send data to Kafka
            send_to_kafka(producer, kafka_topic, weather_transformed)
            print(f"Weather data sent to Kafka topic '{kafka_topic}'")
            time.sleep(10)
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    main()

