import contextlib
import io
import sys
import types
import unittest
from urllib.error import URLError
from unittest.mock import MagicMock, Mock, patch

from energy_pipeline.entsoe.client import EntsoeClient, FatalFetch, FetchError, NoData
from energy_pipeline.entsoe.zones import ZONES
from energy_pipeline.ingestion.attempt_log import LOG_SCHEMA
from energy_pipeline.ingestion.bronze import TABLE_SCHEMA, run_ingestion


BRONZE_TABLE = "`test_energy`.`bronze`.`entsoe_day_ahead`"
LOG_TABLE = "`test_energy`.`operations`.`ingestion_log`"
PAYLOAD = b"<Publication_MarketDocument/>"


def columns(schema):
    return [part.strip().split()[0] for part in schema.split(",")]


class FakeClient:
    min_interval = 0.4

    def __init__(self, **errors):
        self.errors = {ZONES[zone]: error for zone, error in errors.items()}
        self.fetched = []

    def fetch(self, zone_eic, start, end):
        self.fetched.append(zone_eic)
        if zone_eic in self.errors:
            raise self.errors[zone_eic]
        return PAYLOAD


class AttemptLogTests(unittest.TestCase):
    def setUp(self):
        self.stdout = io.StringIO()
        bronze = Mock(columns=columns(TABLE_SCHEMA))
        bronze.where.return_value = bronze
        self.collect_coverage = bronze.select.return_value.distinct.return_value.collect
        self.collect_coverage.return_value = []
        tables = {BRONZE_TABLE: bronze, LOG_TABLE: Mock(columns=columns(LOG_SCHEMA))}
        self.spark = Mock()
        self.spark.table.side_effect = tables.__getitem__
        self.spark.createDataFrame.side_effect = self.frame_for_write
        self.save_table = Mock()

    def frame_for_write(self, rows, schema):
        records = [dict(zip(columns(schema), row)) for row in rows]
        frame = Mock()
        save = frame.write.format.return_value.mode.return_value.saveAsTable
        save.side_effect = lambda table: self.save_table(table, records)
        return frame

    def write_targets(self):
        return [write.args[0] for write in self.save_table.call_args_list]

    def rows_sent_to(self, table):
        return [
            row for (target, records), _ in self.save_table.call_args_list
            if target == table for row in records
        ]

    def expose_bronze_rows(self):
        self.collect_coverage.return_value = [
            types.SimpleNamespace(**row) for row in self.rows_sent_to(BRONZE_TABLE)
        ]

    def run_job(self, client, **overrides):
        params = dict(
            catalog="test_energy", max_days="31", batch_size="100", mode="refresh",
            start_date="2026-01-01", end_date="2026-01-01", zones="PL,EE",
            required_zones="", optional_zones="GB",
        )
        params.update(overrides)
        sql = types.ModuleType("pyspark.sql")
        sql.functions = MagicMock()
        with patch.dict(sys.modules, {"pyspark": types.ModuleType("pyspark"), "pyspark.sql": sql}):
            with contextlib.redirect_stdout(self.stdout):
                return run_ingestion(self.spark, client, params)

    def test_partial_run_logs_no_data_and_committed_payload(self):
        summary = self.run_job(FakeClient(EE=NoData("HTTP 200: no matching data")), job_run_id="123")

        self.assertEqual(self.write_targets(), [BRONZE_TABLE, LOG_TABLE])
        self.assertEqual((summary["written"], summary["no_data"], summary["failed"]), (1, 1, 0))
        rows = {row["zone_code"]: row for row in self.rows_sent_to(LOG_TABLE)}
        self.assertEqual(rows["EE"]["outcome"], "no_data")
        self.assertEqual(rows["EE"]["error_message"], "HTTP 200: no matching data")
        self.assertEqual(rows["PL"]["outcome"], "written")
        self.assertIsNone(rows["PL"]["error_message"])
        self.assertEqual(rows["PL"]["job_run_id"], "123")
        self.assertEqual(rows["PL"]["batch_id"], self.rows_sent_to(BRONZE_TABLE)[0]["batch_id"])

    def test_no_data_only_run_succeeds_even_for_required_zone(self):
        summary = self.run_job(
            FakeClient(EE=NoData("HTTP 200: no matching data")), zones="EE", required_zones="EE",
        )

        self.assertEqual((summary["written"], summary["no_data"], summary["failed"]), (0, 1, 0))
        self.assertEqual(summary["missing_required_date_zones"], 1)
        self.assertIn('"missing_zones": ["EE"]', self.stdout.getvalue())
        self.assertIn('"failed": []', self.stdout.getvalue())
        self.assertEqual(self.write_targets(), [LOG_TABLE])
        self.assertIsNone(self.rows_sent_to(LOG_TABLE)[0]["job_run_id"])

    def test_missing_mode_retries_unavailable_zone_and_skips_success(self):
        self.run_job(FakeClient(EE=NoData("HTTP 200: no matching data")), mode="missing")
        self.expose_bronze_rows()
        self.save_table.reset_mock()
        client = FakeClient()

        summary = self.run_job(client, mode="missing")

        self.assertEqual(client.fetched, [ZONES["EE"]])
        self.assertEqual((summary["written"], summary["skipped"]), (1, 1))
        self.assertEqual([row["zone_code"] for row in self.rows_sent_to(LOG_TABLE)], ["EE"])

    def test_fetch_failure_allows_later_zones(self):
        error = "HTTP 400: API acknowledgement (not price data)"
        client = FakeClient(EE=FetchError(error))

        summary = self.run_job(client, zones="PL,EE,FR", required_zones="EE")

        self.assertEqual(summary["written"], 2)
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(summary["missing_required_date_zones"], 1)
        self.assertEqual(client.fetched, [ZONES["PL"], ZONES["EE"], ZONES["FR"]])
        self.assertEqual([row["zone_code"] for row in self.rows_sent_to(BRONZE_TABLE)], ["PL", "FR"])
        attempts = {row["zone_code"]: row for row in self.rows_sent_to(LOG_TABLE)}
        self.assertEqual(attempts["EE"]["outcome"], "failed")
        self.assertEqual(attempts["EE"]["error_message"], error)
        self.assertEqual(attempts["FR"]["outcome"], "written")

    def test_real_failure_with_no_coverage_still_fails(self):
        opener = MagicMock()
        opener.open.side_effect = URLError("private transport diagnostics")
        client = EntsoeClient("test-token", opener=opener, sleep=lambda _: None)

        with self.assertRaisesRegex(RuntimeError, "No price responses obtained"):
            self.run_job(client, zones="EE")

        self.assertEqual(opener.open.call_count, 4)
        failure, = self.rows_sent_to(LOG_TABLE)
        self.assertEqual(failure["outcome"], "failed")
        self.assertEqual(failure["error_message"], "Transient request failed after four attempts: URLError")

    def test_fatal_error_flushes_payload_and_attempts(self):
        client = FakeClient(EE=FatalFetch("HTTP 401: stopping run"))

        with self.assertRaisesRegex(RuntimeError, "HTTP 401"):
            self.run_job(client, zones="PL,EE,FR")

        self.assertEqual(client.fetched, [ZONES["PL"], ZONES["EE"]])
        self.assertEqual(self.write_targets(), [BRONZE_TABLE, LOG_TABLE])
        outcomes = {row["zone_code"]: row["outcome"] for row in self.rows_sent_to(LOG_TABLE)}
        self.assertEqual(outcomes, {"PL": "written", "EE": "fatal"})

    def test_failed_bronze_write_cannot_log_success(self):
        self.save_table.side_effect = RuntimeError("Simulated Bronze write failure")

        with self.assertRaisesRegex(RuntimeError, "Simulated Bronze write failure"):
            self.run_job(FakeClient())

        self.assertEqual(self.write_targets(), [BRONZE_TABLE])

    def test_logging_failure_preserves_coverage_for_next_run(self):
        self.save_table.side_effect = [None, RuntimeError("Simulated log write failure")]
        with self.assertRaisesRegex(RuntimeError, "Simulated log write failure"):
            self.run_job(FakeClient())
        self.assertEqual(self.write_targets(), [BRONZE_TABLE, LOG_TABLE])
        self.expose_bronze_rows()
        self.save_table.reset_mock(side_effect=True)
        client = FakeClient()

        summary = self.run_job(client, mode="missing")

        self.assertEqual(summary["skipped"], 2)
        self.assertEqual(client.fetched, [])
        self.save_table.assert_not_called()
