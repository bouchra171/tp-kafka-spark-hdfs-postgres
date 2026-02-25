import json
import time
import requests
from kafka import KafkaProducer

API_URL = "https://api.open-meteo.com/v1/forecast?latitude=48.85&longitude=2.35&current_weather=true"

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

while True:
    data = requests.get(API_URL).json()
    producer.send("events.api", data)
    producer.flush()
    print("Event envoyé :", data)
    time.sleep(5)