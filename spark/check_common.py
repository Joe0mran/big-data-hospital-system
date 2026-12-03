import os

from pyspark.sql.functions import col

from config.settings import load_config
from spark.common import build_spark, read_kafka


cfg = load_config()
topic = cfg["kafka"]["topics"]["clean_patient_flow"]
checkpoint = os.path.join(
    cfg["spark"]["checkpoint_dir"],
    "m4_common_smoke",
)

spark = build_spark("job-a")
rows = read_kafka(spark, topic)

query = (
    rows.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
    )
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", checkpoint)
    .start()
)

query.awaitTermination()