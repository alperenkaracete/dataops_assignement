"""
dirty_store_transactions_pipeline

RustFS (dataops-bronze/raw/dirty_store_transactions.csv)
    -> pandas cleaning in the spark_client container (SSHOperator)
    -> PostgreSQL traindb.public.clean_data_transactions (full load)

The application code is NOT copied by hand. Airflow reads this repository with the
Git DAG bundle; every run checks out the commit of the main branch, so the files in
dataops_app/ of that commit are next to this DAG file. The deploy task sends them to
spark_client over SFTP before the job starts.
"""
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG, task

# ------------------------------------------------------------------ settings
SSH_CONN_ID = "spark_ssh_conn"      # spark_client, user ssh_train
S3_CONN_ID = "rustfs_conn"          # RustFS
PG_CONN_ID = "postgres_traindb"     # PostgreSQL traindb

BRONZE_BUCKET = "dataops-bronze"
RAW_KEY = "raw/dirty_store_transactions.csv"
SOURCE_URL = "https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv"

# repo root = parent of the dags/ folder (inside the checked-out bundle version)
LOCAL_APP_DIR = Path(__file__).resolve().parents[1] / "dataops_app"
REMOTE_APP_DIR = "/home/ssh_train/dataops_app"
APP_FILES = ["clean_transactions.py", "requirements.txt"]

default_args = {
    "owner": "dataops",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="dirty_store_transactions_pipeline",
    description="RustFS bronze -> pandas cleaning on spark_client -> traindb.public.clean_data_transactions",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",              # daily load; deploy_watcher also triggers it after every merge to main
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["dataops", "assignment"],
) as dag:

    @task
    def upload_raw_to_bronze():
        """Data generator: puts the dataset into the bronze bucket if it is not there yet."""
        hook = S3Hook(aws_conn_id=S3_CONN_ID)
        if not hook.check_for_bucket(BRONZE_BUCKET):
            hook.create_bucket(bucket_name=BRONZE_BUCKET)
            print(f"Created bucket {BRONZE_BUCKET}")
        if hook.check_for_key(RAW_KEY, bucket_name=BRONZE_BUCKET):
            print(f"s3://{BRONZE_BUCKET}/{RAW_KEY} already exists, not uploaded again")
            return
        resp = requests.get(SOURCE_URL, timeout=60)
        resp.raise_for_status()
        hook.load_bytes(resp.content, key=RAW_KEY, bucket_name=BRONZE_BUCKET, replace=True)
        print(f"Uploaded {len(resp.content)} bytes to s3://{BRONZE_BUCKET}/{RAW_KEY}")

    @task
    def deploy_app_to_spark_client(**context):
        """Copy dataops_app/ of the current commit to spark_client (SFTP)."""
        print(f"Bundle version (commit): {context['dag_run'].bundle_version}")
        print(f"Local app dir: {LOCAL_APP_DIR}")
        ssh = SSHHook(ssh_conn_id=SSH_CONN_ID).get_conn()
        try:
            _, out, err = ssh.exec_command(f"mkdir -p {REMOTE_APP_DIR}")
            if out.channel.recv_exit_status() != 0:
                raise RuntimeError(err.read().decode())
            sftp = ssh.open_sftp()
            for name in APP_FILES:
                sftp.put(str(LOCAL_APP_DIR / name), f"{REMOTE_APP_DIR}/{name}")
                print(f"deployed {name} -> spark_client:{REMOTE_APP_DIR}/{name}")
            sftp.close()
        finally:
            ssh.close()

    # Python of spark_client. SSH sessions do not get the Docker ENV, so the path is
    # an Airflow Variable (default: python3). Check it with: which python3
    PY = "{{ var.value.get('spark_client_python', 'python3') }}"

    # Install the libraries into the app folder; only when requirements.txt changed.
    install_requirements = SSHOperator(
        task_id="install_requirements",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=900,
        command=f"""
set -e
cd {REMOTE_APP_DIR}
if ! cmp -s requirements.txt libs/.requirements.installed; then
  rm -rf libs
  {PY} -m pip install --quiet --disable-pip-version-check --target libs -r requirements.txt
  cp requirements.txt libs/.requirements.installed
  echo "requirements installed"
else
  echo "requirements unchanged, skipped"
fi
""",
    )

    run_cleaning = SSHOperator(
        task_id="clean_and_load_to_postgres",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=900,
        command=f"""
set -e
cd {REMOTE_APP_DIR}
export PYTHONPATH={REMOTE_APP_DIR}/libs
export S3_ENDPOINT_URL='{{{{ conn.{S3_CONN_ID}.extra_dejson.endpoint_url }}}}'
export S3_ACCESS_KEY='{{{{ conn.{S3_CONN_ID}.login }}}}'
export S3_SECRET_KEY='{{{{ conn.{S3_CONN_ID}.password }}}}'
export S3_BUCKET='{BRONZE_BUCKET}'
export S3_KEY='{RAW_KEY}'
export PG_HOST='{{{{ conn.{PG_CONN_ID}.host }}}}'
export PG_PORT='{{{{ conn.{PG_CONN_ID}.port }}}}'
export PG_USER='{{{{ conn.{PG_CONN_ID}.login }}}}'
export PG_PASSWORD='{{{{ conn.{PG_CONN_ID}.password }}}}'
export PG_DB='{{{{ conn.{PG_CONN_ID}.schema }}}}'
{PY} clean_transactions.py
""",
    )

    [upload_raw_to_bronze(), deploy_app_to_spark_client()] >> install_requirements >> run_cleaning
