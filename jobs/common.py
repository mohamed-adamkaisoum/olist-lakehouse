import logging
import os
import re
import sys
from contextlib import contextmanager
from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession

ROOT = Path("/opt/airflow")
DATA = ROOT / "data"
LAKE = DATA / "lakehouse"
TABLES = ("orders", "order_items", "customers", "products")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


@contextmanager
def session():
    batch = sys.argv[1]
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", batch):
        raise ValueError("Expected YYYY-MM")
    logging.info("Starting %s batch %s", sys.argv[0], batch)
    spark = (SparkSession.builder.master("local[2]").appName(Path(sys.argv[0]).stem)
             .config("spark.jars", ",".join(map(str, sorted((ROOT / "jars").glob("*.jar")))))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        yield spark, batch
        logging.info("Completed %s", batch)
    except Exception:
        logging.exception("Failed batch %s", batch)
        raise
    finally:
        spark.stop()


def save_batch(df, path, batch):
    logging.info("Writing Delta %s", path)
    (df.write.format("delta").mode("overwrite").partitionBy("batch_id")
     .option("replaceWhere", f"batch_id = '{batch}'").save(str(path)))


def silver(spark):
    return spark.read.format("delta").load(str(LAKE / "silver"))


def publish(name, df):
    folder = DATA / "gold_exports"
    folder.mkdir(exist_ok=True)
    temp = folder / f".{name}.tmp"
    url = f"jdbc:postgresql://{os.environ['PGHOST']}/{os.environ['PGDATABASE']}"
    props = dict(user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"],
                 driver="org.postgresql.Driver")
    with psycopg2.connect("") as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS gold")
    df = df.coalesce(1)
    try:
        df.write.jdbc(url, f"gold.{name}_stage", "overwrite", props)
        with psycopg2.connect("") as conn:
            with conn.cursor() as cur:
                # Table names are internal constants.
                with temp.open("wb") as f:
                    cur.copy_expert(f"COPY gold.{name}_stage TO STDOUT WITH CSV HEADER", f)
                cur.execute(f"CREATE TABLE IF NOT EXISTS gold.{name} (LIKE gold.{name}_stage)")
                cur.execute(f"TRUNCATE gold.{name}")
                cur.execute(f"INSERT INTO gold.{name} SELECT * FROM gold.{name}_stage")
                logging.info("gold.%s : %d rows", name, cur.rowcount)
                cur.execute(f"DROP TABLE gold.{name}_stage")
        temp.replace(folder / f"{name}.csv")
    finally:
        temp.unlink(missing_ok=True)
