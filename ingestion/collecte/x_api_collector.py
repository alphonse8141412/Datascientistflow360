import os
import sys
import tweepy
import json
from dotenv import load_dotenv
from typing import List, Dict

# --- Ajout du dossier parent au PATH pour l'importation relative ---
# Ceci est crucial pour que le script puisse trouver 'kafka_producer.py'
# Airflow le gèrera via les volumes, mais cette ligne est essentielle pour l'exécution locale/PoC.
# Assurez-vous que 'source/' est le dossier parent contenant 'kafka_producer.py'.

current_dir = os.path.dirname(os.path.abspath(__file__))
# L'importation se fait depuis 'source/' (deux niveaux au-dessus de 'collectors/')
# Si kafka_producer.py est dans 'source/', on remonte d'un niveau.
parent_dir = os.path.dirname(os.path.dirname(current_dir))

# Si kafka_producer.py est directement dans le dossier 'source' :
sys.path.append(parent_dir)

try:
    # Importation du module producteur Kafka du dossier parent
    from kafka_producer import send_message, flush_producer 
except ImportError:
    print("FATAL: Impossible d'importer kafka_producer.py. Vérifiez le chemin sys.path.")
    sys.exit(1)

load_dotenv()
MAX_TWEETS_PER_RUN = 50 
RAW_X_TOPIC = os.getenv("KAFKA_TOPIC_RAW_X", "raw_x_data")

def get_x_client() -> tweepy.Client:
    """Initialise le client Tweepy v2."""
    bearer_token = os.getenv("X_BEARER_TOKEN")
    if not bearer_token:
        # Affiche un avertissement, mais ne lève pas d'exception pour les tests sans token
        print("WARNING: X_BEARER_TOKEN non trouvé. La collecte échouera sans token.")
        return None
    return tweepy.Client(bearer_token)

def fetch_x_data() -> List[Dict]:
    """Récupère 50 tweets et extrait les champs pertinents."""
    client = get_x_client()
    if not client:
        return []
        
    # Requête pour des sujets pertinents pour l'analyse de sentiment
    query = "intelligence artificielle OR machine learning OR data science lang:fr -is:retweet" 
    
    print(f"🔍 Lancement de la requête X pour {MAX_TWEETS_PER_RUN} tweets...")

    try:
        response = client.search_recent_tweets(
            query=query,
            max_results=MAX_TWEETS_PER_RUN,
            tweet_fields=["created_at", "public_metrics"],
            expansions=["author_id"],
            user_fields=["username", "public_metrics"]
        )

        tweets_collected = []
        if response.data:
            users = {user.id: user for user in response.includes.get('users', [])}
            
            for tweet in response.data:
                user_info = users.get(tweet.author_id)
                
                tweets_collected.append({
                    "id": str(tweet.id),
                    "text": tweet.text,
                    "created_at": tweet.created_at.isoformat() if tweet.created_at else None,
                    "likes": tweet.public_metrics.get('like_count', 0),
                    "retweets": tweet.public_metrics.get('retweet_count', 0),
                    "author_username": user_info.username if user_info else None,
                    "source": "X_API_POC"
                })

            print(f"✅ {len(tweets_collected)} tweets récupérés.")
        return tweets_collected

    except tweepy.TweepyException as e:
        print(f"❌ Erreur API X (Tweepy): {e}")
        return []

def run_ingestion_poc():
    """Fonction principale appelée par Airflow ou par l'exécution directe."""
    print("--- Début du RUN PoC X API (Streaming) ---")
    tweets_to_stream = fetch_x_data()

    if not tweets_to_stream:
        print("Aucune donnée collectée. Arrêt.")
        return

    print(f"⚡ Envoi de {len(tweets_to_stream)} messages vers Kafka Topic '{RAW_X_TOPIC}'...")
    
    for tweet in tweets_to_stream:
        # Envoi synchrone de chaque tweet (simple pour le PoC)
        send_message(RAW_X_TOPIC, tweet)

    flush_producer()
    print("--- FIN du RUN PoC X API ---")


if __name__ == "__main__":
    # Exécution pour le test manuel
    run_ingestion_poc()