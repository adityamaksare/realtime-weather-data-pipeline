import os
import time
import json
import requests
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
from kafka import KafkaAdminClient

from logger_config import setup_logger

logger = setup_logger(__name__)

class WeatherProducer:
    def __init__(self):
        self.api_url = os.getenv("WEATHER_API_URL")
        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

        logger.info("Initializing Weather Producer")
        logger.info(f"Kafka servers: {self.bootstrap_servers}")

        # Wait for kafka to be ready
        self.wait_for_kafka()

        # configure producer
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8'),
            retries=3,
            acks="all"
        )

        logger.info("Kafka Producer Initialised...")


    def wait_for_kafka(self):
        """Wait for kafka to be available"""
        logger.info("Waiting for kafka to be available")
        max_retries = 30

        for i in range(max_retries):
            try:
                admin = KafkaAdminClient(
                    bootstrap_servers=self.bootstrap_servers,
                    request_timeout_ms=5000,
                )
                admin.close()
                logger.info("Kafka is ready..")
                return
            except Exception:
                logger.info(f"Kafka not ready, waiting...({i+1}/{max_retries})")
                time.sleep(2)

        logger.error("Kafka not available for 60 seconds")
        raise Exception("Kafka Connection Failed")
    
    def fetch_weather(self, city: str, lat: float, lon: float) -> dict:
        "Fetch weather from API"
        url = f"{self.api_url}?latitude={lat}&longitude={lon}&current_weather=true"

        response = requests.get(url, timeout=10)
        data = response.json()

        current = data['current_weather']

        weather = {
            "city": city,
            "temperature": current['temperature'],
            "windspeed": current['windspeed'],
            "weathercode": current['weathercode'],
            "event_time": datetime.utcnow().isoformat()
        }

        logger.info(f"{city}: {weather['temperature']}C")
        return weather
    
    def send_to_kafka(self, city: str, data: dict):
        """Send to kafka topic"""
        self.producer.send('raw-weather', key=city, value=data)
        logger.info(f"Sent {city} to Kafka..")

    def run(self, cities: dict, interval: int= 300):
        """Main loop, fetchs every 5 minutes"""
        logger.info(f"Starting producer for {len(cities)} cities")

        while True:
            for city_name, coords in cities.items():
                try:
                    weather = self.fetch_weather(city_name, coords['lat'], coords['lon'])
                    self.send_to_kafka(city_name, weather)
                except Exception as e:
                    logger.error(f"Error for {city_name}: {e}")

            logger.info(f"Sleeping {interval}s")
            time.sleep(interval)

if __name__ == "__main__":
    CITIES = {
        "Delhi": {"lat": 28.61, "lon": 77.21},
        "Mumbai": {"lat": 19.07, "lon": 72.87},
        "Bangalore": {"lat": 12.97, "lon": 77.59},
        "Chennai": {"lat": 13.08, "lon": 80.27},
        "Hyderabad": {"lat": 17.38, "lon": 78.47}
    }

    producer = WeatherProducer()
    producer.run(CITIES, interval=300)


