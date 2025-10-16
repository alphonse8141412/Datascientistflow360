import os
import json
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

# --- Configuration Kafka ---
# Utilise localhost:9092 pour se connecter au conteneur Kafka depuis l'hôte
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092") 

PRODUCER = None
try:
    PRODUCER = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        api_version=(0, 10)
    )
    print(f"✅ Producteur Kafka initialisé sur {KAFKA_BROKER}")
except Exception as e:
    print(f"❌ Erreur lors de l'initialisation du producteur Kafka: {e}")

def send_message(topic: str, message: dict):
    """Envoie un message (dictionnaire Python) au topic Kafka spécifié."""
    if PRODUCER:
        try:
            PRODUCER.send(topic, value=message)
        except Exception as e:
            print(f"Erreur d'envoi à Kafka sur le topic {topic}: {e}")

def flush_producer():
    """Force l'envoi de tous les messages en attente et ferme la connexion."""
    if PRODUCER:
        PRODUCER.flush()
        PRODUCER.close()
        print("✅ Production Kafka terminée.")