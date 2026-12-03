"""Append-only operational records for Bronze fetch attempts."""

LOG_SCHEMA = """
    batch_id STRING, job_run_id STRING, dataset STRING,
    delivery_date DATE, zone_code STRING, zone_eic STRING,
    attempted_at TIMESTAMP, outcome STRING, error_message STRING
"""


class AttemptLog:
    def __init__(self, spark, catalog, batch_id, job_run_id):
        self.spark = spark
        self.batch_id = batch_id
        self.job_run_id = job_run_id
        schema = f"`{catalog}`.`operations`"
        self.table = f"{schema}.`ingestion_log`"
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {self.table} (
            batch_id STRING NOT NULL, job_run_id STRING, dataset STRING NOT NULL,
            delivery_date DATE NOT NULL, zone_code STRING NOT NULL, zone_eic STRING NOT NULL,
            attempted_at TIMESTAMP NOT NULL, outcome STRING NOT NULL, error_message STRING
        ) USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')""")
        expected_columns = [part.strip().split()[0] for part in LOG_SCHEMA.split(",")]
        if spark.table(self.table).columns != expected_columns:
            raise ValueError(f"Existing table schema does not match expected columns: {self.table}")

    def row(self, day, zone, zone_eic, attempted_at, outcome, error_message=None):
        return (self.batch_id, self.job_run_id, "entsoe_day_ahead", day, zone,
                zone_eic, attempted_at, outcome, error_message)

    def flush(self, rows):
        if rows:
            frame = self.spark.createDataFrame(rows, schema=LOG_SCHEMA)
            frame.write.format("delta").mode("append").saveAsTable(self.table)
            rows.clear()
