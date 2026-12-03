import unittest
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

from energy_pipeline.entsoe.client import EntsoeClient, FatalFetch, FetchError, NoData, check_envelope
from energy_pipeline.entsoe.zones import ZONES
from energy_pipeline.ingestion.bronze import delivery_window, parse_dates, select_zones


XML = b'<?xml version="1.0"?><Publication_MarketDocument xmlns="urn:test"><TimeSeries/></Publication_MarketDocument>'
ACK = b'<Acknowledgement_MarketDocument xmlns="urn:test"><Reason><code>999</code><text>No matching data found</text></Reason></Acknowledgement_MarketDocument>'


class FakeResponse(BytesIO):
    status = 200


class FakeOpener:
    def __init__(self, results):
        self.results = iter(results)
        self.requests = []

    def open(self, request, timeout):
        self.requests.append(request)
        result = next(self.results)
        if isinstance(result, Exception):
            raise result
        return FakeResponse(result)


def http_error(code, payload=b""):
    return HTTPError("https://example.invalid", code, "error", {}, BytesIO(payload))


class IngestionTests(unittest.TestCase):
    def test_dst_spring(self):
        start, end = delivery_window(date(2026, 3, 29))
        self.assertEqual(end-start, timedelta(hours=23))
        self.assertEqual(start.isoformat(), "2026-03-28T23:00:00+00:00")

    def test_dst_autumn(self):
        start, end = delivery_window(date(2026, 10, 25))
        self.assertEqual(end-start, timedelta(hours=25))

    def test_normal_day(self):
        start, end = delivery_window(date(2026, 5, 4))
        self.assertEqual(end-start, timedelta(hours=24))
        self.assertEqual(start.isoformat(), "2026-05-03T22:00:00+00:00")

    def test_parameters(self):
        now = datetime(2026, 12, 1, 15, tzinfo=ZoneInfo("Europe/Brussels"))
        self.assertEqual(parse_dates("", "", 31, now), (date(2026, 12, 2),)*2)
        self.assertEqual(parse_dates("2020-01-01", "2020-01-31", 31, now), (date(2020,1,1), date(2020,1,31)))
        with self.assertRaises(ValueError):
            parse_dates("2020-01-01", "2020-02-01", 31, now)
        with self.assertRaises(ValueError):
            parse_dates("2026-12-03", "", 31, now)
        self.assertEqual(select_zones("pl,DE_LU,PL"), ["PL", "DE_LU"])
        self.assertEqual(len(ZONES), 41)
        with self.assertRaises(ValueError):
            select_zones("NO_SUCH_ZONE")

    def test_preserve_bytes_and_token_header(self):
        opener = FakeOpener([XML])
        client = EntsoeClient("test-token", opener=opener, sleep=lambda _: None)
        start, end = delivery_window(date(2026,5,4))
        self.assertEqual(client.fetch(ZONES["PL"], start, end), XML)
        req = opener.requests[0]
        self.assertNotIn("test-token", req.full_url)
        self.assertEqual(dict((k.lower(), v) for k,v in req.header_items())["security_token"], "test-token")
        params = parse_qs(urlsplit(req.full_url).query)
        self.assertEqual(params["contract_MarketAgreement.type"], ["A01"])
        self.assertEqual(params["periodStart"], ["202605032200"])

    def test_no_data_envelopes(self):
        for status in (200, 400):
            with self.assertRaises(NoData):
                check_envelope(ACK, status)
        opener = FakeOpener([http_error(400, ACK)])
        start,end = delivery_window(date(2026,5,4))
        with self.assertRaises(NoData):
            EntsoeClient("x", opener=opener, sleep=lambda _:None).fetch(ZONES["PL"],start,end)
        self.assertEqual(len(opener.requests), 1)

    def test_bad_envelope(self):
        for payload in (b"", b"<html>Error</html>", b"no xml"):
            with self.assertRaises(FetchError):
                check_envelope(payload, 200)

    def test_retry_transient(self):
        opener = FakeOpener([http_error(503), URLError("private error"), XML])
        start,end = delivery_window(date(2026,5,4))
        client = EntsoeClient("x", opener=opener, sleep=lambda _:None)
        self.assertEqual(client.fetch(ZONES["PL"],start,end), XML)
        self.assertEqual(len(opener.requests), 3)

    def test_fatal_status(self):
        start,end = delivery_window(date(2026,5,4))
        for status in (302, 401, 403, 429):
            opener = FakeOpener([http_error(status)])
            with self.assertRaises(FatalFetch):
                EntsoeClient("x", opener=opener, sleep=lambda _:None).fetch(ZONES["PL"],start,end)
            self.assertEqual(len(opener.requests), 1)

    def test_missing_secret_fails(self):
        with self.assertRaises(ValueError):
            EntsoeClient("")


if __name__ == "__main__":
    unittest.main()
