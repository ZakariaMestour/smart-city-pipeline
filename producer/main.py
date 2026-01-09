import time
import json
import random
import os
from datetime import datetime
from kafka import KafkaProducer

# Configuration Kafka (On récupère l'adresse depuis les variables d'environnement Docker)
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
TOPIC_NAME = 'traffic-events'

# Configuration de la simulation
ZONES = ["Centre-Ville", "Zone Industrielle", "Quartier Résidentiel", "Périphérique"]
ROAD_TYPES = ["autoroute", "avenue", "rue"]
NB_SENSORS = 10

sensors = []
for i in range(NB_SENSORS):
    sensors.append({
        "id": f"sensor_{i:03d}",
        "road_id": f"road_{random.randint(1, 20):03d}",
        "zone": random.choice(ZONES),
        "road_type": random.choice(ROAD_TYPES)
    })

def get_producer():
    """Essaie de se connecter à Kafka avec des tentatives répétées (car Kafka peut être lent à démarrer)"""
    producer = None
    while producer is None:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print("Connecté à Kafka avec succès !")
        except Exception as e:
            print(f"Erreur de connexion Kafka ({e}). Nouvelle tentative dans 5s...")
            time.sleep(5)
    return producer

def generate_traffic_event(sensor):
    # (Même logique de génération que précédemment pour respecter le réalisme [cite: 43, 56])
    current_time = datetime.now()
    hour = current_time.hour
    is_rush_hour = 7 <= hour <= 9 or 17 <= hour <= 19
    
    if sensor["road_type"] == "autoroute":
        base_speed = 110; base_count = 50 if is_rush_hour else 20
    elif sensor["road_type"] == "avenue":
        base_speed = 50; base_count = 30 if is_rush_hour else 10
    else:
        base_speed = 30; base_count = 10 if is_rush_hour else 5

    vehicle_count = max(0, int(random.gauss(base_count, 5)))
    congestion_factor = min(1.0, vehicle_count / (base_count * 2 + 1))
    average_speed = max(5, int(base_speed * (1 - congestion_factor * 0.8) + random.uniform(-5, 5)))
    occupancy_rate = round(min(100.0, congestion_factor * 100 + random.uniform(0, 5)), 2)

    return {
        "sensor_id": sensor["id"],
        "road_id": sensor["road_id"],
        "road_type": sensor["road_type"],
        "zone": sensor["zone"],
        "vehicle_count": vehicle_count,
        "average_speed": average_speed,
        "occupancy_rate": occupancy_rate,
        "event_time": current_time.isoformat()
    }

def run_simulation():
    producer = get_producer()
    print(f"Démarrage de l'envoi vers le topic '{TOPIC_NAME}'...")
    
    while True:
        sensor = random.choice(sensors)
        event = generate_traffic_event(sensor)
        
        # Envoi à Kafka
        producer.send(TOPIC_NAME, event)
        print(f"Envoyé : {event['sensor_id']} | {event['zone']}")
        
        time.sleep(1) # Fréquence d'envoi [cite: 68]

if __name__ == "__main__":
    run_simulation()