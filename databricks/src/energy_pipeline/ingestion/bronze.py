"""Incremental batch ingestion into an append-only Delta table."""
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo
from uuid import uuid4
import json
import re

from energy_pipeline.entsoe.client import DOCUMENT_TYPE, MARKET_AGREEMENT, FatalFetch, FetchError, NoData
from energy_pipeline.entsoe.zones import ZONES
from energy_pipeline.ingestion.attempt_log import AttemptLog

MARKET_TZ = ZoneInfo("Europe/Brussels")
UTC = timezone.utc

def delivery_window(day):
    start = datetime.combine(day, time.min, tzinfo=MARKET_TZ)
    end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=MARKET_TZ)
    return start.astimezone(UTC), end.astimezone(UTC)


def parse_dates(start_text, end_text, max_days, now=None):
    today = (now or datetime.now(MARKET_TZ)).astimezone(MARKET_TZ).date()
    if not start_text and end_text:
        raise ValueError("Set start_date when end_date is supplied.")
    start = date.fromisoformat(start_text) if start_text else today + timedelta(days=1)
    end = date.fromisoformat(end_text) if end_text else start
    count = (end - start).days + 1
    if count < 1 or count > max_days:
        raise ValueError(f"Date range must contain 1–{max_days} inclusive days.")
    if end > today + timedelta(days=1):
        raise ValueError("Day-ahead ingestion cannot target dates beyond tomorrow.")
    return start, end


def select_zones(text):
    codes = list(dict.fromkeys(x.strip().upper() for x in text.split(",") if x.strip()))
    if not codes or codes == ["ALL"]:
        return list(ZONES)
    unknown = set(codes) - ZONES.keys()
    if unknown:
        raise ValueError(f"Unknown zone codes: {sorted(unknown)}")
    return codes


def date_range(start, end):
    for i in range((end - start).days + 1):
        yield start + timedelta(days=i)


TABLE_SCHEMA = """
    response_id STRING, batch_id STRING, delivery_date DATE,
    zone_code STRING, zone_eic STRING, document_type STRING,
    market_agreement_type STRING, request_timezone STRING,
    requested_period_start_utc TIMESTAMP, requested_period_end_utc TIMESTAMP, ingested_at TIMESTAMP,
    payload_size_bytes BIGINT, payload BINARY
"""


def run_ingestion(spark, client, p):
    """Run using a Spark session, an initialized HTTP client, and job parameters."""
    from pyspark.sql import functions as F

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p["catalog"]):
        raise ValueError("Use a simple Unity Catalog name (letters, digits, underscores).")
    max_days, batch_size = int(p["max_days"]), int(p["batch_size"])
    interval = client.min_interval
    if not (1 <= max_days <= 366 and 1 <= batch_size <= 500 and 0.3 <= interval <= 60):
        raise ValueError("Invalid max_days, batch_size, or request interval (minimum 0.3s).")
    mode = p["mode"].lower()
    if mode not in {"missing", "refresh"}:
        raise ValueError("mode must be missing or refresh")
    start, end = parse_dates(p["start_date"], p["end_date"], max_days)
    zones = select_zones(p["zones"])
    optional_zones = set(select_zones(p["optional_zones"])) & set(zones) if p["optional_zones"] else set()
    explicitly_required_zones = set(select_zones(p["required_zones"])) & set(zones) if p["required_zones"] else set()
    required = explicitly_required_zones - optional_zones

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    catalog = p["catalog"]
    schema_name = f"`{catalog}`.`bronze`"
    table = f"{schema_name}.`entsoe_day_ahead`"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} (
        response_id STRING NOT NULL, batch_id STRING NOT NULL,
        delivery_date DATE NOT NULL, zone_code STRING NOT NULL,
        zone_eic STRING NOT NULL, document_type STRING NOT NULL,
        market_agreement_type STRING NOT NULL, request_timezone STRING NOT NULL,
        requested_period_start_utc TIMESTAMP NOT NULL, requested_period_end_utc TIMESTAMP NOT NULL,
        ingested_at TIMESTAMP NOT NULL, payload_size_bytes BIGINT NOT NULL,
        payload BINARY NOT NULL
    ) USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')""")

    expected_columns = [part.strip().split()[0] for part in TABLE_SCHEMA.split(",")]
    actual_columns = spark.table(table).columns
    if actual_columns != expected_columns:
        raise ValueError(f"Existing table schema does not match expected columns: {actual_columns}")

    # Read only coverage metadata, not XML. Refresh mode performs no such lookup.
    existing = set()
    if mode == "missing":
        coverage = (spark.table(table)
            .where(F.col("delivery_date").between(start, end))
            .where(F.col("zone_code").isin(zones))
            .where((F.col("document_type") == DOCUMENT_TYPE) & (F.col("market_agreement_type") == MARKET_AGREEMENT))
            .where(F.col("request_timezone") == MARKET_TZ.key)
            .select("delivery_date", "zone_code", "zone_eic").distinct())
        existing = {(r.delivery_date, r.zone_code) for r in coverage.collect() if ZONES[r.zone_code] == r.zone_eic}

    batch_id = str(uuid4())
    attempt_log = AttemptLog(spark, catalog, batch_id, p.get("job_run_id", "").strip() or None)
    buffer = []
    uncommitted_successes = []
    attempts_to_log = []
    buffer_bytes = 0
    stats = {"written": 0, "skipped": 0, "failed": 0, "no_data": 0, "bytes": 0}

    def flush():
        nonlocal buffer_bytes
        if buffer:
            # Only publish successful attempts after their Bronze rows commit.
            spark.createDataFrame(buffer, schema=TABLE_SCHEMA).write.format("delta").mode("append").saveAsTable(table)
            stats["written"] += len(buffer)
            stats["bytes"] += buffer_bytes
            buffer.clear()
            buffer_bytes = 0
            attempts_to_log.extend(uncommitted_successes)
            uncommitted_successes.clear()
        # Failed and unavailable fetches can be logged without a Bronze write.
        attempt_log.flush(attempts_to_log)

    print(json.dumps({"batch_id": batch_id, "mode": mode, "from": str(start), "to": str(end), "zones": zones}))
    missing_required_count = 0
    for day in date_range(start, end):
        period_start, period_end = delivery_window(day)
        available, failed = [], []
        for zone in zones:
            if (day, zone) in existing:
                stats["skipped"] += 1
                available.append(zone)
                continue
            zone_eic = ZONES[zone]
            attempted_at = datetime.now(UTC)
            try:
                payload = client.fetch(zone_eic, period_start, period_end)
            except FatalFetch as exc:
                attempts_to_log.append(attempt_log.row(day, zone, zone_eic, attempted_at, "fatal", str(exc)))
                # Preserve already-fetched successes before aborting. Do not retry a failed write.
                flush()
                raise RuntimeError(f"{day} {zone}: {exc}; committed rows={stats['written']}; batch_id={batch_id}") from None
            except FetchError as exc:
                outcome = "no_data" if isinstance(exc, NoData) else "failed"
                stats[outcome] += 1
                if outcome == "failed":
                    failed.append({"zone": zone, "outcome": outcome, "error": str(exc)})
                attempts_to_log.append(attempt_log.row(day, zone, zone_eic, attempted_at, outcome, str(exc)))
                if len(attempts_to_log) >= batch_size:
                    attempt_log.flush(attempts_to_log)
                continue
            uncommitted_successes.append(attempt_log.row(day, zone, zone_eic, attempted_at, "written"))
            buffer.append((str(uuid4()), batch_id, day, zone, zone_eic, DOCUMENT_TYPE,
                           MARKET_AGREEMENT, MARKET_TZ.key, period_start, period_end,
                           datetime.now(UTC), len(payload), payload))
            buffer_bytes += len(payload)
            available.append(zone)
            if len(buffer) >= batch_size or buffer_bytes >= 8 * 1024 * 1024:
                flush()
        missing = set(zones) - set(available)
        missing_required = missing & required
        missing_required_count += len(missing_required)
        print(json.dumps({"delivery_date": str(day), "available_or_buffered": len(available),
                          "missing_zones": sorted(missing),
                          "missing_required_zones": sorted(missing_required), "failed": failed,
                          "severity": "WARN" if missing else "INFO"}))
    flush()
    summary = {"batch_id": batch_id, "table": table, **stats, "missing_required_date_zones": missing_required_count}
    print(json.dumps(summary))
    if stats["failed"] and not stats["written"] and not stats["skipped"]:
        raise RuntimeError("No price responses obtained; inspect failures above.")
    return summary
