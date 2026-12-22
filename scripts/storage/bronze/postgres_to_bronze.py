

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[3]))

from datetime import datetime
from pyspark.sql.functions import col

from scripts.storage.config.paths import get_path_builder, SourceSystem
from scripts.storage.config.spark import get_spark_session
from config import DB_HOST, DB_NAME, DB_USER, DB_PASSWORD, DB_PORT


today = datetime.now().strftime("%Y-%m-%d")

spark = get_spark_session(f"PostgresToMinIO_Bronze_{today}", env="development")

jdbc_url = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
connection_properties = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "driver": "org.postgresql.Driver"
}

def convert_uuid_columns(df, uuid_columns):
    for column in uuid_columns:
        if column in df.columns:
            df = df.withColumn(column, col(column).cast("string"))
    return df

builder = get_path_builder()

print(f"Running for ingestion_date={today}")
print(f"Bronze bucket: {builder.bronze_bucket}")

tables_config = [
    ("users", ["user_id"]),
    ("subscription", ["subscription_id", "user_id"]),
    ("payments", ["payment_id", "subscription_id"]),
    ("plan_pricing", [])
]

for table, uuid_cols in tables_config:
    path = builder.bronze_partitioned(SourceSystem.POSTGRES, today, table)
    print(f"Reading {table} -> Writing to {path}")
    
    df = spark.read.jdbc(url=jdbc_url, table=table, properties=connection_properties)
    df = convert_uuid_columns(df, uuid_cols)
    df.write.mode("overwrite").parquet(path)

spark.stop()
print("Done.")