"""Airflow 3 example. Emit this asset manually until the Glue detector is added."""

import subprocess

from airflow.sdk import Asset, dag, task

silver = Asset("iceberg://lake/payments/silver")


@dag(schedule=[silver], catchup=False, max_active_runs=1)
def publish_payments():
    @task
    def check_and_publish():
        # The worker needs the project, Java and the stream's local warehouse.
        subprocess.run(["python", "-m", "jobs.gold"], check=True)

    check_and_publish()


publish_payments()
