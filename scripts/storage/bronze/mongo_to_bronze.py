

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[3]))

from datetime import datetime
from pyspark.sql.functions import col

from scripts.storage.config.paths import get_path_builder, SourceSystem
from scripts.storage.config.spark import get_spark_session
from config import DBM_HOST, DBM_PORT

today = datetime.now().strftime("%Y-%m-%d")


spark = get_spark_session(f"MongoToMinIO_Bronze_{today}", env="development")
builder = get_path_builder()

def convert_uuid_columns(df, uuid_columns):
    for column in uuid_columns:
        if column in df.columns:
            df = df.withColumn(column, col(column).cast("string"))
    return df

print(f"Running for ingestion_date={today}")
print(f"Bronze bucket: {builder.bronze_bucket}")


df_video = spark.read \
    .format("mongodb") \
    .option("spark.mongodb.read.connection.uri", f"mongodb://{DBM_HOST}:{DBM_PORT}") \
    .option("spark.mongodb.read.database", "platform_db") \
    .option("spark.mongodb.read.collection", "videos") \
    .load()

df_video = convert_uuid_columns(df_video, ["_id", "video_id", "user_id"])


path = builder.bronze_partitioned(SourceSystem.MONGO, today, "videos")
print(f"Reading videos -> Writing to {path}")

df_video.write.mode("overwrite").parquet(path)

spark.stop()
print("Done.")