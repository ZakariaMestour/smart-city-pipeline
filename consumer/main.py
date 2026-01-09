import json
import os
import time
from kafka import KafkaConsumer
from hdfs import InsecureClient
from datetime import datetime

# Configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
HDFS_NAMENODE = os.getenv('HDFS_NAMENODE', 'http://namenode:9870')
TOPIC_NAME = 'traffic-events'
HDFS_ROOT_PATH = '/data/raw/traffic'

def get_hdfs_client():
    """Connexion résiliente à HDFS"""
    client = None
    while client is None:
        try:
            # Connexion via WebHDFS
            client = InsecureClient(HDFS_NAMENODE, user='root')
            client.status('/') # Test simple
            print("Connecté à HDFS !")
        except Exception as e:
            print(f"Attente de HDFS... ({e})")
            time.sleep(10)
    return client

def main():
    print("Démarrage du Consumer HDFS...")
    
    # 1. Connexion Kafka
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        auto_offset_reset='latest'
    )
    
    # 2. Connexion HDFS
    hdfs_client = get_hdfs_client()
    
    # 3. Boucle de traitement
    buffer = [] # On stocke un peu en mémoire avant d'écrire
    BATCH_SIZE = 10 # Nombre de messages à grouper avant écriture pour éviter trop de petits fichiers
    
    for message in consumer:
        event = message.value
        buffer.append(event)
        
        if len(buffer) >= BATCH_SIZE:
            # Traitement du batch
            for item in buffer:
                # Extraction pour le partitionnement
                event_date = item['event_time'][:10] # YYYY-MM-DD
                zone_clean = item['zone'].replace(" ", "_") # Pas d'espace dans les chemins HDFS
                
                # Construction du chemin : /data/raw/traffic/date=YYYY-MM-DD/zone=ZoneName/
                #  "Organiser les données par date et zone"
                dir_path = f"{HDFS_ROOT_PATH}/date={event_date}/zone={zone_clean}"
                file_name = f"{item['sensor_id']}_{datetime.now().timestamp()}.json"
                full_path = f"{dir_path}/{file_name}"
                
                # Écriture dans HDFS
                try:
                    # On s'assure que le dossier existe (équivalent mkdir -p)
                    # Note: hdfs library gère la création implicite souvent, mais c'est plus sûr ainsi
                    with hdfs_client.write(full_path, encoding='utf-8') as writer:
                        json.dump(item, writer)
                        
                    print(f"Stocké dans HDFS: {full_path}")
                except Exception as e:
                    print(f"Erreur écriture HDFS: {e}")
            
            # Vider le buffer
            buffer = []

if __name__ == "__main__":
    main()