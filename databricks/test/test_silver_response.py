import unittest
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from xml.etree import ElementTree as ET

from energy_pipeline.ingestion.bronze import delivery_window
from src.energy_pipeline.entsoe.parser import NS
from src.energy_pipeline.entsoe.response import EPOCH, validate_day_ahead_response

FIXTURES = Path(__file__).resolve().parents[2] / "tests" / "fixtures"
POLAND = "10YPL-AREA-----S"
GERMANY = "10Y1001A1001A82H"
SERBIA = "10YCS-SERBIATSOV"
POLAND_FIXTURE = "entsoe_day_ahead_PL_2026-05-04.xml"
GERMANY_FIXTURE = "entsoe_day_ahead_DE_LU_2026-09-01_two_sequences.xml"
SERBIA_FIXTURE = "entsoe_day_ahead_RS_2026-09-01_sparse_a03.xml"
POLAND_DATE = date(2026, 5, 4)
SEPTEMBER_DATE = date(2026, 9, 1)


def load_fixture(filename):
    return ET.parse(FIXTURES / filename).getroot()


def validate(payload, zone=POLAND, delivery_date=POLAND_DATE):
    start, end = delivery_window(delivery_date)
    microsecond = timedelta(microseconds=1)
    return validate_day_ahead_response(
        ET.tostring(payload) if isinstance(payload, ET.Element) else payload,
        zone,
        (start - EPOCH) // microsecond,
        (end - EPOCH) // microsecond,
    )


class SilverResponseTests(unittest.TestCase):
    def test_preserves_published_resolution_and_precise_negative_price(self):
        root = load_fixture(POLAND_FIXTURE)
        root.find(".//ns:price.amount", NS).text = "-12.34567891"
        error, intervals = validate(root)

        self.assertIsNone(error)
        self.assertEqual(len(intervals), 24)
        self.assertEqual(intervals[0].price, Decimal("-12.34567891"))
        self.assertEqual(intervals[0].resolution_minutes, 60)
        self.assertEqual(intervals[0].currency, "EUR")
        self.assertEqual(intervals[-1].interval_end_utc, delivery_window(POLAND_DATE)[1])

    def test_expands_a03_and_keeps_only_the_primary_auction(self):
        for fixture, zone, price in (
            (SERBIA_FIXTURE, SERBIA, Decimal("139.02")),
            (GERMANY_FIXTURE, GERMANY, Decimal("163.91")),
        ):
            with self.subTest(fixture=fixture):
                error, intervals = validate(load_fixture(fixture), zone, SEPTEMBER_DATE)

                self.assertIsNone(error)
                self.assertEqual(len(intervals), 96)
                self.assertEqual(intervals[0].price, price)
                self.assertEqual(intervals[0].resolution_minutes, 15)

    def test_rejects_a_response_with_only_the_secondary_auction(self):
        root = load_fixture(GERMANY_FIXTURE)
        root.remove(root.findall("ns:TimeSeries", NS)[1])

        self.assertEqual(validate(root, GERMANY, SEPTEMBER_DATE), (
            "Response contains no primary day-ahead auction", []
        ))

    def test_reads_historical_publication_namespace(self):
        payload = (FIXTURES / POLAND_FIXTURE).read_bytes().replace(
            b"publicationdocument:7:3", b"publicationdocument:7:0"
        )

        error, intervals = validate(payload)

        self.assertIsNone(error)
        self.assertEqual(len(intervals), 24)

    def test_requires_exact_utc_coverage_on_both_dst_transitions(self):
        for delivery_date, hour_count in ((date(2026, 3, 29), 23), (date(2026, 10, 25), 25)):
            with self.subTest(delivery_date=delivery_date):
                root = load_fixture(SERBIA_FIXTURE)
                period = root.find(".//ns:Period", NS)
                start, end = delivery_window(delivery_date)
                period.find("ns:timeInterval/ns:start", NS).text = start.isoformat()
                period.find("ns:timeInterval/ns:end", NS).text = end.isoformat()
                for point in period.findall("ns:Point", NS)[1:]:
                    period.remove(point)

                error, intervals = validate(root, SERBIA, delivery_date)

                self.assertIsNone(error)
                self.assertEqual(len(intervals), hour_count * 4)
                self.assertEqual(intervals[0].interval_start_utc, start)
                self.assertEqual(intervals[-1].interval_end_utc, end)

    def test_clips_an_extended_publication_to_the_requested_window(self):
        root = load_fixture(SERBIA_FIXTURE)
        period = root.find(".//ns:Period", NS)
        start, end = delivery_window(SEPTEMBER_DATE)
        period.find("ns:timeInterval/ns:start", NS).text = (start - timedelta(hours=1)).isoformat()
        period.find("ns:timeInterval/ns:end", NS).text = (end + timedelta(hours=1)).isoformat()

        error, intervals = validate(root, SERBIA, SEPTEMBER_DATE)

        self.assertIsNone(error)
        self.assertEqual(len(intervals), 96)
        self.assertEqual(intervals[0].interval_start_utc, start)
        self.assertEqual(intervals[-1].interval_end_utc, end)

    def test_rejects_missing_intervals_and_conflicting_periods(self):
        root = load_fixture(POLAND_FIXTURE)
        series = root.find("ns:TimeSeries", NS)
        period = series.find("ns:Period", NS)
        repeated = deepcopy(period)
        series.append(repeated)
        error, intervals = validate(root)
        self.assertIsNone(error)
        self.assertEqual(len(intervals), 24)

        repeated.find(".//ns:price.amount", NS).text = "999.99"
        invalid = ("Requested window has a gap or overlapping price intervals", [])
        self.assertEqual(validate(root), invalid)

        series.remove(repeated)
        period.remove(period.findall("ns:Point", NS)[8])
        self.assertEqual(validate(root), invalid)

    def test_accepts_a_full_resolution_change_for_the_same_window(self):
        root = load_fixture(POLAND_FIXTURE)
        error, hourly = validate(root)
        self.assertIsNone(error)
        self.assertEqual(len(hourly), 24)

        root.find(".//ns:curveType", NS).text = "A03"
        root.find(".//ns:resolution", NS).text = "PT15M"
        positions = root.findall(".//ns:position", NS)
        for index, position in enumerate(positions):
            position.text = str(1 + index * 4)

        error, quarter_hourly = validate(root)
        self.assertIsNone(error)
        self.assertEqual(len(quarter_hourly), 96)
        self.assertEqual(quarter_hourly[0].interval_start_utc, hourly[0].interval_start_utc)
        self.assertEqual(quarter_hourly[-1].interval_end_utc, hourly[-1].interval_end_utc)

        positions[0].text = "2"
        self.assertEqual(validate(root), ("Period has no price at the start of its A03 curve", []))

    def test_rejects_bad_price_or_zone_without_emitting_intervals(self):
        for path, text in (
            (".//ns:price.amount", "NaN"),
            (".//ns:price.amount", "1.000000001"),
            (".//ns:out_Domain.mRID", GERMANY),
            (".//ns:currency_Unit.name", ""),
        ):
            with self.subTest(path=path, text=text):
                root = load_fixture(POLAND_FIXTURE)
                root.find(path, NS).text = text

                error, intervals = validate(root)

                self.assertIsNotNone(error)
                self.assertEqual(intervals, [])

        self.assertEqual(validate(b"<broken"), ("Malformed publication XML", []))
