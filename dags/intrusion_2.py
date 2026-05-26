from airflow.sdk import DAG, Dataset
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator


intrusion_log_dataset = Dataset("file://intrusion_log")
intrusion_pays_dataset = Dataset("file://intrusion_pays")


def traitement_log():
    print("Traitement du fichier de log d'intrusion")
    print("Extraction et préparation des IP depuis les logs")


def traitement_pays():
    print("Traitement de l'inventaire IP/Pays")
    print("Correspondance entre les IP et les pays")


with DAG(
    dag_id="dag_intrusion_log",
    schedule=None,
    catchup=False,
):
    extract_log = PythonOperator(
        task_id="extract_intrusion_log",
        python_callable=traitement_log,
        outlets=[intrusion_log_dataset],
    )

    end_log = EmptyOperator(task_id="end_log")

    extract_log >> end_log


with DAG(
    dag_id="dag_intrusion_pays",
    schedule=[intrusion_log_dataset],
    catchup=False,
):
    extract_pays = PythonOperator(
        task_id="extract_intrusion_pays",
        python_callable=traitement_pays,
        outlets=[intrusion_pays_dataset],
    )

    end_pays = EmptyOperator(task_id="end_pays")

    extract_pays >> end_pays


with DAG(
    dag_id="dag_intrusion_db",
    schedule=[intrusion_pays_dataset],
    catchup=False,
):
    load_db = EmptyOperator(task_id="load_to_database")

    end_db = EmptyOperator(task_id="end_db")

    load_db >> end_db