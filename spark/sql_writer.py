"""
Writes Spark micro-batches to SQL Server without duplicates. Owner: M6.
Put this code in: spark/sql_writer.py  (replace the whole stub)

How it works, in 3 steps, for every micro-batch:
  1. Write the micro-batch into its own staging table over JDBC.
     The staging name is unique per call, so Job A and Job B
     writing alerts at the same time cannot collide.
  2. MERGE staging into the target: update the row if its key
     already exists, insert it if it does not.
  3. Drop the staging table. Steps 2+3 run in one transaction.

Why: streaming replays happen (restarts, retries). A plain INSERT
would duplicate rows. MERGE on the contract key makes replaying
the same batch harmless: rows update instead of duplicating.

Password rule: the password comes ONLY from the environment
variable HOSPITAL_DB_PASSWORD. It is never written in code.
"""

import os
import re
import uuid

# The contract tables and their exact columns (contract section 6).
# Spark column names equal SQL column names, so no renaming here.
TABLE_COLUMNS = {
    "department_ref": ["department", "total_beds", "starting_occupied"],
    "bed_occupancy_current": [
        "department", "occupied", "total_beds", "available",
        "occupancy_pct", "status", "clamp_count", "updated_at",
    ],
    "wait_stats": [
        "window_start", "window_end", "department", "avg_wait_min",
        "max_wait_min", "p90_wait_min", "patients",
    ],
    "flow_by_hour": [
        "day_of_week", "hour_of_day", "department",
        "admissions", "discharges",
    ],
    # Unique key: alert_ts + department + alert_type.
    "alerts": [
        "alert_ts", "department", "alert_type", "severity",
        "value", "threshold", "message",
    ],
}

# Only plain snake_case names may reach the SQL text below.
# Table and column names cannot be SQL parameters, so we check
# them against this pattern instead of trusting the caller.
_SAFE_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


def jdbc_settings():
    """Return (jdbc_url, properties) for HospitalDB.

    Inside the repo, use M1's shared settings (config/settings.py),
    which read config.yaml and the HOSPITAL_DB_PASSWORD variable.
    Outside the repo, fall back to the contract defaults, with the
    password still only from the environment.
    """
    try:
        from config.settings import jdbc_properties, jdbc_url, load_config

        cfg = load_config()
        return jdbc_url(cfg), jdbc_properties(cfg)
    except ImportError:
        password = os.environ.get("HOSPITAL_DB_PASSWORD")
        if not password:
            raise RuntimeError(
                "Set the environment variable HOSPITAL_DB_PASSWORD "
                "to the spark_user password before running a Spark job."
            )
        url = (
            "jdbc:sqlserver://localhost:1433;databaseName=HospitalDB;"
            "encrypt=true;trustServerCertificate=true"
        )
        properties = {
            "user": "spark_user",
            "password": password,
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        }
        return url, properties


def staging_table(table, suffix=None):
    """Staging table name, e.g. staging_wait_stats_a1b2c3d4.
    Unique per write_upsert call: Job A and Job B both write
    alerts, and a shared staging table would let their batches
    mix. JDBC creates it, the writer drops it after the MERGE."""
    return "staging_" + table + ("_" + suffix if suffix else "")


def check_names(table, columns, keys):
    """Refuse anything that is not a contract table/column/key."""
    if table not in TABLE_COLUMNS:
        raise ValueError(f"Unknown table {table!r}; contract tables are "
                         f"{sorted(TABLE_COLUMNS)}")
    if list(columns) != TABLE_COLUMNS[table]:
        raise ValueError(
            f"{table} columns must be exactly {TABLE_COLUMNS[table]}, "
            f"got {list(columns)}")
    if not keys or any(k not in columns for k in keys):
        raise ValueError(f"Keys {keys} must be columns of {table}")
    for name in [table] + list(columns) + list(keys):
        if not _SAFE_NAME.match(name):
            raise ValueError(f"Unsafe SQL name: {name!r}")


def build_merge_sql(table, columns, keys, staging=None):
    """The MERGE statement: update on key match, insert otherwise.

    Example for wait_stats with keys window_start + department:
    a replayed window updates avg/max/p90 instead of duplicating.
    """
    check_names(table, columns, keys)
    non_keys = [c for c in columns if c not in keys]
    on_clause = " AND ".join(f"target.{k} = source.{k}" for k in keys)
    update_clause = ", ".join(f"target.{c} = source.{c}" for c in non_keys)
    column_list = ", ".join(columns)
    source_list = ", ".join(f"source.{c}" for c in columns)
    return f"""
MERGE dbo.{table} AS target
USING (SELECT {column_list} FROM dbo.{staging or staging_table(table)}) AS source
ON {on_clause}
WHEN MATCHED THEN
    UPDATE SET {update_clause}
WHEN NOT MATCHED BY TARGET THEN
    INSERT ({column_list})
    VALUES ({source_list});
""".strip()


def _run_sql(spark, statements):
    """Run SQL statements on SQL Server in one transaction.

    Uses the JDBC driver Spark already loaded (build_spark adds the
    mssql package). If any statement fails, everything rolls back
    and the error is re-raised so Spark retries the micro-batch.
    """
    url, properties = jdbc_settings()
    jvm = spark._sc._gateway.jvm
    java_properties = jvm.java.util.Properties()
    java_properties.setProperty("user", properties["user"])
    java_properties.setProperty("password", properties["password"])
    connection = jvm.java.sql.DriverManager.getConnection(url, java_properties)
    try:
        connection.setAutoCommit(False)
        for statement in statements:
            cursor = connection.createStatement()
            cursor.executeUpdate(statement)
            cursor.close()
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def write_upsert(df, table, keys):
    """Write one micro-batch DataFrame into a contract table.

    Contract signature (section 7): write_upsert(df, table, keys).
    Used inside foreachBatch by run_job_a.py and run_job_b.py.
    df columns must be exactly the table columns, in contract order.
    """
    columns = TABLE_COLUMNS.get(table, [])
    check_names(table, df.columns, keys)
    if df.isEmpty():
        return

    # One row per key inside the batch. Without this, MERGE fails
    # with "multiple matches" when a batch repeats a key.
    batch = df.dropDuplicates(keys).select(*columns)

    # Unique staging table for this one micro-batch.
    staging = staging_table(table, uuid.uuid4().hex[:8])

    # Step 1: write the micro-batch to staging over JDBC.
    # The table does not exist yet, so JDBC creates it.
    url, properties = jdbc_settings()
    (
        batch.write.format("jdbc")
        .option("url", url)
        .option("dbtable", f"dbo.{staging}")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .mode("append")
        .save()
    )

    # Steps 2+3: MERGE into the target, then drop staging,
    # in one transaction. A failure rolls both back and leaves
    # the staging table behind for debugging.
    _run_sql(df.sparkSession, [
        build_merge_sql(table, columns, keys, staging=staging),
        f"DROP TABLE dbo.{staging};",
    ])


def delete_rows(df, table, keys):
    """Delete rows matching df's key columns (same staging pattern).

    Used to remove a long-wait alert whose window average later fell
    back under the limit, so update-mode alerts end up exact.
    """
    if table not in TABLE_COLUMNS or not keys or \
            any(k not in TABLE_COLUMNS[table] for k in keys) or \
            list(df.columns) != list(keys):
        raise ValueError(f"Bad delete for {table}: keys {keys}, "
                         f"columns {df.columns}")
    if df.isEmpty():
        return
    batch = df.dropDuplicates(keys).select(*keys)
    staging = staging_table(table, uuid.uuid4().hex[:8])
    url, properties = jdbc_settings()
    (
        batch.write.format("jdbc")
        .option("url", url)
        .option("dbtable", f"dbo.{staging}")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .mode("append")
        .save()
    )
    on_clause = " AND ".join(f"target.{k} = source.{k}" for k in keys)
    _run_sql(df.sparkSession, [
        f"MERGE dbo.{table} AS target USING dbo.{staging} AS source "
        f"ON {on_clause} WHEN MATCHED THEN DELETE;",
        f"DROP TABLE dbo.{staging};",
    ])
