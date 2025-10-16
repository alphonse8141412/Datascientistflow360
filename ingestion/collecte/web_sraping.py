from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import sys

# Ajout du répertoire 'source' au PATH pour que Airflow puisse trouver les modules
# Cela est crucial car Airflow s'exécute dans son propre environnement.
# Assurez-vous que le chemin ci-dessous est celui de votre dossier "source" contenant ingestion/
SOURCE_DIR = "/home/alphonse/data_science360/Datascientistflow360/source"
if SOURCE_DIR not in sys.path:
    sys.path.append(SOURCE_DIR)

# Importation de la fonction principale du collector Batch
try:
    from ingestion.collectors.web_scraper import run_ingestion_batch 
except ImportError:
    # Ceci échouera si le chemin du PYTHONPATH d'Airflow n'est pas bon.
    print("FATAL: Impossible d'importer run_ingestion_batch. Vérifiez les volumes Docker.")


@dag(
    dag_id="batch_web_scraping_pipeline",
    start_date=datetime(2025, 10, 1),
    schedule=timedelta(days=1),  # Planification journalière
    catchup=False,
    tags=["ingestion", "batch", "web_scraping"],
    default_args={
        "owner": "alphonse",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    }
)
def batch_web_scraping_workflow():
    """
    DAG pour le pipeline Batch : Web Scraping des avis clients et stockage dans le Data Lake.
    """

    collect_reviews = PythonOperator(
        task_id="collect_customer_reviews",
        python_callable=run_ingestion_batch,
    )

    # La prochaine étape serait de charger cela dans PostgreSQL après nettoyage/transformation
    # load_to_staging = ...

    collect_reviews

# Instanciation du DAG
batch_web_scraping_workflow()