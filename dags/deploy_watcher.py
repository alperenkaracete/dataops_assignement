"""
deploy_watcher: CD trigger.

The Git DAG bundle follows the main branch (refresh_interval: 30 s). Every run of a DAG
is created with the newest commit that Airflow has pulled (dag_run.bundle_version).
This DAG runs every 2 minutes, compares that commit with the last one it deployed
(Airflow Variable "last_deployed_commit") and, if main has a new commit, i.e. a PR was
merged, triggers dirty_store_transactions_pipeline.

GitHub cannot call this Airflow (it runs on localhost), so Airflow watches the repo instead.
"""
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Variable, task

PIPELINE_DAG_ID = "dirty_store_transactions_pipeline"
STATE_VARIABLE = "last_deployed_commit"


def current_commit(context):
    # The Git bundle checks every commit out to .../dag_bundles/<bundle>/versions/<commit sha>/dags/
    repo_root = Path(__file__).resolve().parents[1]
    if repo_root.parent.name == "versions":
        return repo_root.name
    # fallback: ask git for the commit of the checked-out folder
    return subprocess.check_output(["git", "-C", str(repo_root), "rev-parse", "HEAD"], text=True).strip()


with DAG(
    dag_id="deploy_watcher",
    description="Triggers the pipeline when a new commit lands on main",
    start_date=datetime(2026, 12, 1),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"owner": "dataops", "retries": 0},
    dagrun_timeout=timedelta(minutes=5),
    tags=["dataops", "cd"],
) as dag:

    @task.short_circuit
    def new_commit_on_main(**context):
        sha = current_commit(context)
        last = Variable.get(STATE_VARIABLE, default=None)
        print(f"commit on main: {sha} | last deployed: {last}")
        if sha == last:
            print("No new commit, nothing to do")
            return False
        context["ti"].xcom_push(key="commit", value=sha)
        return True

    trigger_pipeline = TriggerDagRunOperator(
        task_id="trigger_pipeline",
        trigger_dag_id=PIPELINE_DAG_ID,
        conf={"commit": "{{ ti.xcom_pull(task_ids='new_commit_on_main', key='commit') }}"},
        wait_for_completion=False,
    )

    @task
    def remember_commit(**context):
        sha = context["ti"].xcom_pull(task_ids="new_commit_on_main", key="commit")
        Variable.set(STATE_VARIABLE, sha)
        print(f"{STATE_VARIABLE} = {sha}")

    new_commit_on_main() >> trigger_pipeline >> remember_commit()
