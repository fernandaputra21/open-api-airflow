from airflow.decorators import dag, task
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


SCRIPTS_DIR = 'dags/src'

with DAG(
    dag_id = 'seismic_data_request',
    start_date = datetime().today(),
    schedule= "*/10 * * * *", # Every 10 minutes (:00, :10, ...)
    catchup= False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
) as dag:
    
    request = BashOperator(task_ids = 'request', bash_command=f"python {SCRIPTS_DIR}/seismic_request.py")
    remove_duplicate = BashOperator(task_ids = 'remove_duplicate', bash_command=f"python {SCRIPTS_DIR}/check_remove_duplicate.py")
    insert_to_db = BashOperator(task_ids = 'insert_db', bash_command=f"python {SCRIPTS_DIR}/insert_db.py")
    move_file = BashOperator(task_ids = 'move_file', bash_command=f"python {SCRIPTS_DIR}/move_file.py")

    request() >> remove_duplicate() >> insert_to_db() >> move_file

# @dag(start_date=datetime(2026,1,1), schedule=None, catchup=False)

# def pipeline():

#     @task
#     def request():
#         from src import seismic_request
#         seismic_request.main()

#     @task
#     def remove_duplicate():
#         from src import check_remove_duplicate
#         check_remove_duplicate.main()

#     @task
#     def insert_to_database():
#         from src import insert_db
#         insert_db.main()

#     @task
#     def move_file():
#         from src import move_file
#         move_file.main()

#     request() >> remove_duplicate() >> insert_to_database() >> move_file

# pipeline()    
