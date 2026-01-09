from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import docker
import time

def run_spark_job_on_container():
    # Connexion au socket Docker (le "cerveau" de Docker sur votre machine)
    client = docker.from_env()
    
    # On cherche le conteneur Spark Master
    container = client.containers.get('spark-master')
    
    # La commande EXACTE qui a fonctionné chez vous
    cmd = "/spark/bin/spark-submit --packages org.postgresql:postgresql:42.5.0 --master spark://spark-master:7077 /tmp/process_data.py"
    
    print(f"Lancement de la commande sur {container.name} : {cmd}")
    
    # Exécution de la commande
    exec_log = container.exec_run(cmd)
    
    # On affiche les logs (sortie standard)
    print("Logs Spark :")
    print(exec_log.output.decode('utf-8'))
    
    # Si le code de retour n'est pas 0, c'est une erreur
    if exec_log.exit_code != 0:
        raise Exception("Le job Spark a échoué !")

# Définition du DAG
default_args = {
    'owner': 'smartcity',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'smart_city_traffic_pipeline',
    default_args=default_args,
    description='Pipeline Smart City : Ingestion -> Stockage -> Spark -> Postgres',
    schedule_interval=timedelta(minutes=5), # Se lance toutes les 5 minutes
    start_date=datetime(2023, 1, 1),
    catchup=False, # Ne pas rattraper le retard passé
) as dag:

    # Tâche 1 : Simuler une attente (Ingestion en cours)
    wait_for_data = PythonOperator(
        task_id='wait_for_data_ingestion',
        python_callable=lambda: time.sleep(10) # Petite pause symbolique
    )

    # Tâche 2 : Lancer le job Spark via Docker
    process_traffic_data = PythonOperator(
        task_id='trigger_spark_submit',
        python_callable=run_spark_job_on_container
    )

    # Ordonnancement : Tâche 1 PUIS Tâche 2
    wait_for_data >> process_traffic_data