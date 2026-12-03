"""Portable ENTSO-E HTTP client. Credentials are injected by the caller."""
from io import BytesIO
import time as clock
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, HTTPRedirectHandler, build_opener
from xml.etree import ElementTree as ET

BASE_URL = "https://web-api.tp.entsoe.eu/api"
DOCUMENT_TYPE = "A44"
MARKET_AGREEMENT = "A01"

class FetchError(RuntimeError):
    pass


class NoData(FetchError):
    pass


class FatalFetch(FetchError):
    pass


class NoRedirect(HTTPRedirectHandler):
    # Never forward the credential header to another URL.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def local_name(tag):
    return tag.rsplit("}", 1)[-1]


def check_envelope(payload, status):
    """Only inspect the envelope. Silver parses/validates price observations."""
    try:
        _, root = next(ET.iterparse(BytesIO(payload), events=("start",)))
        root_name = local_name(root.tag)
    except (ET.ParseError, StopIteration, ValueError):
        raise FetchError(f"HTTP {status}: empty or invalid XML envelope") from None
    if root_name in {"Acknowledgement_MarketDocument", "Acknowledgment_MarketDocument"}:
        try:
            ack = ET.fromstring(payload)
            message = " ".join(node.text or "" for node in ack.iter() if local_name(node.tag) == "text")
        except ET.ParseError:
            raise FetchError(f"HTTP {status}: invalid acknowledgement") from None
        if "no matching data" in message.lower() or "no data found" in message.lower():
            raise NoData(f"HTTP {status}: no matching data")
        # Do not log arbitrary upstream text or exception objects.
        raise FetchError(f"HTTP {status}: API acknowledgement (not price data)")
    if status != 200 or root_name != "Publication_MarketDocument":
        raise FetchError(f"HTTP {status}: unexpected response envelope")


class EntsoeClient:
    def __init__(self, token, min_interval=0.4, timeout=30, opener=None,
                 sleep=clock.sleep, monotonic=clock.monotonic):
        if not token or not token.strip():
            raise ValueError("ENTSO-E API token is missing; fixture fallback is disabled.")
        self.token = token.strip()
        self.min_interval = min_interval
        self.timeout = timeout
        self.opener = opener or build_opener(NoRedirect())
        self.sleep, self.monotonic = sleep, monotonic
        self.next_request = 0.0

    def fetch(self, eic, start, end):
        params = {
            "documentType": DOCUMENT_TYPE,
            "contract_MarketAgreement.type": MARKET_AGREEMENT,
            "in_Domain": eic,
            "out_Domain": eic,
            "periodStart": start.strftime("%Y%m%d%H%M"),
            "periodEnd": end.strftime("%Y%m%d%H%M"),
        }
        req = Request(f"{BASE_URL}?{urlencode(params)}", headers={"SECURITY_TOKEN": self.token})
        for attempt in range(4):
            self.sleep(max(0.0, self.next_request - self.monotonic()))
            self.next_request = self.monotonic() + self.min_interval
            retry_reason = None
            try:
                with self.opener.open(req, timeout=self.timeout) as response:
                    status, payload = response.status, response.read()
            except HTTPError as exc:
                status = exc.code
                if status in {401, 403, 429} or 300 <= status < 400:
                    exc.close()
                    raise FatalFetch(f"HTTP {status}: authentication, rate limit or redirect; stopping run") from None
                if status in {408, 500, 502, 503, 504}:
                    exc.close()
                    retry_reason = f"HTTP {status}"
                else:
                    try:
                        payload = exc.read()
                    finally:
                        exc.close()
            except (URLError, TimeoutError, OSError) as exc:
                retry_reason = type(exc).__name__
            if retry_reason is not None:
                if attempt == 3:
                    raise FetchError(f"Transient request failed after four attempts: {retry_reason}") from None
                self.sleep(2 ** (attempt + 1))
                continue
            check_envelope(payload, status)
            return payload
        raise AssertionError("Unreachable")
