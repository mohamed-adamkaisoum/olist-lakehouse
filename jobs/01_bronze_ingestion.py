from pyspark.sql import functions as F
from common import DATA, LAKE, TABLES, save_batch, session


def ingest(spark, batch):
    for table in TABLES:
        path = DATA / "raw" / batch / f"{table}.csv"
        df = (spark.read.options(header=True, mode="FAILFAST", multiLine=True).csv(str(path))
              .withColumn("ingestion_timestamp", F.current_timestamp())
              .withColumn("batch_id", F.lit(batch)))
        save_batch(df, LAKE / "bronze" / table, batch)


if __name__ == "__main__":
    with session() as args:
        ingest(*args)
