"""
Clean dirty_store_transactions.csv and load it into PostgreSQL.

Source : s3://dataops-bronze/raw/dirty_store_transactions.csv  (RustFS)
Target : traindb.public.clean_data_transactions             (PostgreSQL, full load)

Runs in the spark_client container. The Airflow DAG starts it with SSHOperator and
passes the connection details as environment variables (see the DAG).
"""
import io
import logging
import os
import sys

import boto3
import pandas as pd
from sqlalchemy import create_engine, text

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("clean_transactions")

PRICE_COLS = ["mrp", "cp", "discount", "sp"]
TARGET_TABLE = "clean_data_transactions"

DDL = f"""
CREATE TABLE IF NOT EXISTS public.{TARGET_TABLE} (
    store_id          VARCHAR(10)   NOT NULL,
    store_location    VARCHAR(50)   NOT NULL,
    product_category  VARCHAR(50)   NOT NULL,
    product_id        VARCHAR(8)    NOT NULL,
    mrp               NUMERIC(10,2) NOT NULL,
    cp                NUMERIC(10,2) NOT NULL,
    discount          NUMERIC(10,2) NOT NULL,
    sp                NUMERIC(10,2) NOT NULL,
    date              DATE          NOT NULL
)
"""


def env(name, default=None):
    value = os.environ.get(name, default)
    if value is None:
        sys.exit(f"Missing environment variable: {name}")
    return value


# ---------------------------------------------------------------- extract
def read_from_s3():
    s3 = boto3.client(
        "s3",
        endpoint_url=env("S3_ENDPOINT_URL", "http://rustfs:9000"),
        aws_access_key_id=env("S3_ACCESS_KEY"),
        aws_secret_access_key=env("S3_SECRET_KEY"),
        region_name="us-east-1",
    )
    bucket = env("S3_BUCKET", "dataops-bronze")
    key = env("S3_KEY", "raw/dirty_store_transactions.csv")
    log.info("Reading s3://%s/%s", bucket, key)
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    # Read everything as text first; types are fixed during cleaning.
    return pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=True)


# ---------------------------------------------------------------- transform
def clean(df: pd.DataFrame) -> pd.DataFrame:
    n_raw = len(df)
    report = {"raw_rows": n_raw}

    # 1. Column names: STORE_ID -> store_id, Date -> date
    df = df.rename(columns=lambda c: c.strip().lower())

    # 2. Trim whitespace in every text cell; empty strings become missing
    df = df.apply(lambda s: s.str.strip())
    df = df.replace({"": pd.NA, "nan": pd.NA, "NaN": pd.NA, "null": pd.NA, "NULL": pd.NA})

    # 3. store_id: upper case, expected pattern AB1234
    df["store_id"] = df["store_id"].str.upper()
    df.loc[~df["store_id"].str.fullmatch(r"[A-Z]{2}\d{4}", na=False), "store_id"] = pd.NA

    # 4. store_location: "New York(" / "Miami%" -> keep letters and spaces only
    df["store_location"] = (
        df["store_location"]
        .str.replace(r"[^A-Za-z ]", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
        .str.title()
        .replace("", pd.NA)
    )

    # 5. product_category: consistent casing
    df["product_category"] = df["product_category"].str.replace(r"[^A-Za-z ]", "", regex=True).str.strip().str.title()

    # 6. product_id: 8 digits; a trailing junk character ("72619323C", "12345678[") is removed
    df["product_id"] = df["product_id"].str.extract(r"^(\d{8})", expand=False)

    # 7. Prices: "$29.14" -> 29.14
    for col in PRICE_COLS:
        df[col] = pd.to_numeric(df[col].str.replace(r"[^0-9.\-]", "", regex=True), errors="coerce")

    # 8. Missing prices that can be derived: sp = mrp - discount
    df["sp"] = df["sp"].fillna(df["mrp"] - df["discount"])
    df["discount"] = df["discount"].fillna(df["mrp"] - df["sp"])
    df["mrp"] = df["mrp"].fillna(df["sp"] + df["discount"])

    # 9. Date
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date

    # 10. store_location can be recovered from the other rows of the same store
    loc_by_store = df.dropna(subset=["store_id", "store_location"]).groupby("store_id")["store_location"].agg(
        lambda s: s.mode().iat[0]
    )
    df["store_location"] = df["store_location"].fillna(df["store_id"].map(loc_by_store))

    # 11. Rows that still miss a required value are dropped
    before = len(df)
    df = df.dropna()
    report["dropped_missing_or_invalid"] = before - len(df)

    # 12. Business rules: no negative prices, discount not larger than mrp,
    #     mrp = sp + discount (1 cent tolerance)
    before = len(df)
    valid = (
        (df[PRICE_COLS] >= 0).all(axis=1)
        & (df["discount"] <= df["mrp"])
        & ((df["mrp"] - df["discount"] - df["sp"]).abs() <= 0.01)
    )
    df = df[valid]
    report["dropped_business_rules"] = before - len(df)

    df[PRICE_COLS] = df[PRICE_COLS].round(2)

    # 13. Duplicates (after normalisation "New York(" and "New York" are the same row)
    before = len(df)
    df = df.drop_duplicates()
    report["dropped_duplicates"] = before - len(df)

    report["clean_rows"] = len(df)
    for k, v in report.items():
        log.info("%-28s %s", k, v)
    if df.empty:
        sys.exit("No rows left after cleaning, nothing is loaded")
    return df.reset_index(drop=True)


# ---------------------------------------------------------------- load
def pg_url(db):
    return (
        f"postgresql+psycopg2://{env('PG_USER')}:{env('PG_PASSWORD')}"
        f"@{env('PG_HOST', 'postgres')}:{env('PG_PORT', '5432')}/{db}"
    )


def ensure_database(db):
    engine = create_engine(pg_url("postgres"), isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        exists = conn.execute(text("SELECT 1 FROM pg_database WHERE datname = :d"), {"d": db}).scalar()
        if not exists:
            log.info("Creating database %s", db)
            conn.execute(text(f'CREATE DATABASE "{db}"'))
    engine.dispose()


def full_load(df, db):
    ensure_database(db)
    engine = create_engine(pg_url(db))
    # One transaction: readers see either the old or the new data, never an empty table.
    with engine.begin() as conn:
        conn.execute(text(DDL))
        conn.execute(text(f"TRUNCATE TABLE public.{TARGET_TABLE}"))
        df.to_sql(TARGET_TABLE, conn, schema="public", if_exists="append", index=False, method="multi", chunksize=5000)
        loaded = conn.execute(text(f"SELECT count(*) FROM public.{TARGET_TABLE}")).scalar()
    log.info("Loaded %s rows into %s.public.%s", loaded, db, TARGET_TABLE)
    if loaded != len(df):
        sys.exit(f"Row count mismatch: dataframe {len(df)}, table {loaded}")


def main():
    df = read_from_s3()
    df = clean(df)
    full_load(df, env("PG_DB", "traindb"))


if __name__ == "__main__":
    main()
