from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from config.settings import load_config

DEPARTMENTS = [
    "EMERGENCY", "ICU", "CARDIOLOGY", "NEUROLOGY", "ONCOLOGY",
    "ORTHOPEDICS", "GENERAL_SURGERY", "GYNECOLOGY", "PEDIATRICS",
    "DERMATOLOGY",
]

# Shape of one clean wait event. Inside the repo, use M4's schema from
# spark/common.py so both jobs always agree. Outside the repo (testing
# with a sample file), use the identical copy below.
try:
    from spark.common import WAIT_TIMES_SCHEMA
except Exception:
    WAIT_TIMES_SCHEMA = StructType([
        StructField("event_id", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("department", StringType(), True),
        StructField("arrival_ts", StringType(), True),
        StructField("seen_ts", StringType(), True),
        StructField("wait_minutes", IntegerType(), True),
        StructField("processed_ts", StringType(), True),
    ])


# --- Task 1: parse wait events ---------------------------------------------
def parse_wait_times(df):
    """Text columns in, typed columns out, bad rows dropped.

    Input columns: event_id, patient_id, department, arrival_ts,
    seen_ts, wait_minutes, processed_ts (times still text).
    """
    # All contract times are UTC. Without this line, a PC in Cairo
    # shifts every window boundary by the local time offset.
    df.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")

    # try_to_timestamp, not to_timestamp: to_timestamp crashes the
    # whole batch on one bad time. try_ gives null instead, and the
    # filters below drop that row.
    parsed = (
        df.withColumn("arrival_ts", F.try_to_timestamp(F.col("arrival_ts")))
          .withColumn("seen_ts", F.try_to_timestamp(F.col("seen_ts")))
          .withColumn("processed_ts", F.try_to_timestamp(F.col("processed_ts")))
          .withColumn("wait_minutes", F.col("wait_minutes").cast(IntegerType()))
    )

    # Watermark, streaming only, set once here and nowhere else:
    # events further behind the newest seen_ts than the configured
    # watermark are dropped. Setting it again in Task 2 makes Spark
    # reject the query.
    if parsed.isStreaming:
        watermark = load_config()["spark"]["watermark"]
        parsed = parsed.withWatermark("seen_ts", watermark)

    # Keep only rows that follow the contract. Bad rows are dropped,
    # not sent to the rejected topic: rejecting raw rows is NiFi's job,
    # this job only reads clean data.
    valid = (
        parsed.filter(F.col("event_id").isNotNull() & (F.col("event_id") != ""))
              .filter(F.col("patient_id").isNotNull() & (F.col("patient_id") != ""))
              .filter(F.col("department").isin(DEPARTMENTS))
              .filter(F.col("arrival_ts").isNotNull())
              .filter(F.col("seen_ts").isNotNull())
              .filter(F.col("arrival_ts") <= F.col("seen_ts"))
              .filter(F.col("wait_minutes").isNotNull())
              .filter((F.col("wait_minutes") >= 0) & (F.col("wait_minutes") <= 1000))
    )
    # In a stream, only remember ids for as long as the watermark.
    if valid.isStreaming:
        valid = valid.dropDuplicatesWithinWatermark(["event_id"])
    else:
        valid = valid.dropDuplicates(["event_id"])

    return valid.select(
        "event_id", "patient_id", "department",
        "arrival_ts", "seen_ts", "wait_minutes", "processed_ts",
    )


def parse_wait_times_from_kafka_value(kafka_df):
    """Same as above, starting from M4's read_kafka() output.

    read_kafka gives columns key and value; value is the JSON text of
    one clean event. from_json turns that text into real columns.
    """
    events = kafka_df.select(
        F.from_json(F.col("value").cast(StringType()), WAIT_TIMES_SCHEMA).alias("e")
    ).select("e.*")
    return parse_wait_times(events)


# --- Task 2: windowed wait statistics ---------------------------------------
def wait_stats_stream(waits_df):
    """Average / max / p90 wait and patient count, per department,
    per 1-day window sliding 6 hours. Input must be parse_wait_times
    output. Output columns are exactly the wait_stats table columns.
    """
    thresholds = load_config()["thresholds"]
    window = f"{thresholds['wait_window_minutes']} minutes"
    slide = f"{thresholds['wait_slide_minutes']} minutes"

    return (
        waits_df
        # One group per (window, department). This is a wide
        # transformation: Spark shuffles rows to group them.
        .groupBy(
            F.window(F.col("seen_ts"), window, slide).alias("w"),
            F.col("department"),
        )
        .agg(
            F.avg("wait_minutes").alias("avg_wait_min"),
            F.max("wait_minutes").alias("max_wait_min"),
            # p90: 90% of patients waited this long or less.
            # percentile_approx is the streaming-safe approximate version.
            F.percentile_approx("wait_minutes", 0.9).alias("p90_wait_min"),
            F.count("*").alias("patients"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            F.col("department"),
            F.round(F.col("avg_wait_min"), 2).alias("avg_wait_min"),
            F.col("max_wait_min").cast(IntegerType()).alias("max_wait_min"),
            F.col("p90_wait_min").cast(IntegerType()).alias("p90_wait_min"),
            F.col("patients").cast(IntegerType()).alias("patients"),
        )
    )


# --- Task 3: long-wait alerts ------------------------------------------------
def wait_alerts_stream(wait_stats_df):
    """One alert row per window whose average wait passed the limit.

    Input is wait_stats_stream output. Output columns are exactly the
    alerts table columns, except alert_id which SQL Server fills in.
    Alert is on the window average, never per patient: 180 minutes
    would flag about 40% of single patients.
    """
    limits = load_config()["thresholds"]["wait_limit_minutes"]
    # Look up each row's limit by its department.
    limit = F.create_map(
        *[F.lit(item) for pair in limits.items() for item in pair]
    )[F.col("department")]

    # No filter: OK rows let the writer delete a partial-window alert
    # whose average later fell back under the limit. Only WARNING rows
    # are written to alerts (see run_job_b.make_wait_alert_writer).
    return (
        wait_stats_df
        .select(
            F.col("window_end").alias("alert_ts"),
            F.col("department"),
            F.lit("LONG_WAIT").alias("alert_type"),
            F.when(F.col("avg_wait_min") > limit, "WARNING")
            .otherwise("OK").alias("severity"),
            F.col("avg_wait_min").alias("value"),
            limit.alias("threshold"),
            F.concat(
                F.lit("Average wait "),
                F.format_number(F.col("avg_wait_min"), 1),
                F.lit(" minutes in "),
                F.col("department"),
                F.lit(" exceeded the limit of "),
                limit,
                F.lit(" minutes in the window starting "),
                F.date_format(F.col("window_start"), "yyyy-MM-dd HH:mm"),
            ).alias("message"),
        )
    )
