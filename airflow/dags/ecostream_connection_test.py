import pendulum

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="ecostream_connection_test",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["EcoStream", "R6", "Test"]
)
def connection_test():

    @task
    def test_postgres():

        hook = PostgresHook(
            postgres_conn_id="ecostream_postgres"
        )

        result = hook.get_first(
            "SELECT COUNT(*) FROM measurements;"
        )

        print("Connexion PostgreSQL reussie !")
        print(f"Nombre de mesures : {result[0]}")

    test_postgres()


connection_test()