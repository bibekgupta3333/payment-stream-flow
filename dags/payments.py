"""Run the detector on a timer and publish gold only on asset events."""

from datetime import timedelta

from airflow.exceptions import AirflowSkipException
from airflow.sdk import Asset, Variable, dag, task

from shared.control import pending_snapshot, run_job

silver = Asset("iceberg://lake/payments/silver")
CURSOR = "payment_published_silver_snapshot"
RETRY = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
}


def unpublished() -> str:
    snapshot = pending_snapshot(Variable.get(CURSOR, default=None))
    if not snapshot:
        raise AirflowSkipException("No unpublished silver snapshot")
    return snapshot


@dag(schedule="*/2 * * * *", catchup=False, max_active_runs=1)
def detect_silver():
    @task(outlets=[silver])
    def detect(*, outlet_events):
        outlet_events[silver].extra = {"snapshot": unpublished()}

    detect()


@dag(schedule=[silver], catchup=False, max_active_runs=1)
def publish_payments():
    @task
    def select_snapshot():
        return unpublished()

    @task(**RETRY)
    def check_and_publish(snapshot: str):
        run_job("gold", snapshot)
        Variable.set(CURSOR, snapshot)

    check_and_publish(select_snapshot())


def maintenance(action: str, schedule: str):
    @dag(
        dag_id=f"payments_{action}", schedule=schedule, catchup=False, max_active_runs=1
    )
    def workflow():
        @task(pool="payment_maintenance", **RETRY)
        def maintain():
            if pending_snapshot(Variable.get(CURSOR, default=None)):
                raise AirflowSkipException("Wait for gold to catch up")
            run_job(action)

        maintain()

    return workflow()


detector = detect_silver()
publisher = publish_payments()
compact = maintenance("compact", "0 1 * * *")
expire = maintenance("expire", "0 3 * * 0")
orphans = maintenance("orphans", "0 5 * * 0")
