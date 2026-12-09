"""Validate one Bronze price response against the zone and UTC window requested."""

import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import NamedTuple
from xml.etree import ElementTree as ET

from .parser import (
    CURVE_VARIABLE_SIZED_BLOCK,
    PUBLICATION_NAMESPACE,
    SDAC_SEQUENCE,
    _parse_resolution,
    _position_ranges,
)

PRICE_PRECISION = 20
PRICE_SCALE = 8
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SEQUENCE_TAG = "ns:classificationSequence_AttributeInstanceComponent.position"


class PriceInterval(NamedTuple):
    interval_start_utc: datetime
    interval_end_utc: datetime
    resolution_minutes: int
    price: Decimal
    currency: str
    measure_unit: str


def _timestamp(text: str) -> datetime:
    try:
        value = datetime.fromisoformat(text)
    except ValueError:
        raise ValueError("Invalid period timestamp") from None
    if value.tzinfo is None:
        raise ValueError("Period timestamp has no UTC offset")
    return value.astimezone(timezone.utc)


def _price(text: str) -> Decimal:
    try:
        price = Decimal(text)
    except InvalidOperation:
        raise ValueError("Invalid price amount") from None
    if not price.is_finite() or price.copy_abs() >= 10 ** (PRICE_PRECISION - PRICE_SCALE):
        raise ValueError("Price amount is outside the supported decimal range")
    rounded = price.quantize(Decimal(1).scaleb(-PRICE_SCALE))
    if rounded != price:
        raise ValueError("Price amount exceeds the supported decimal scale")
    return rounded


def _period_intervals(
    period: ET.Element,
    namespaces: dict[str, str],
    curve_type: str,
    currency: str,
    measure_unit: str,
    window_start: datetime,
    window_end: datetime,
) -> tuple[PriceInterval, ...]:
    start = _timestamp(period.findtext("ns:timeInterval/ns:start", "", namespaces))
    end = _timestamp(period.findtext("ns:timeInterval/ns:end", "", namespaces))
    if end <= start:
        raise ValueError("Period has an invalid time interval")
    if end <= window_start or start >= window_end:
        return ()

    try:
        resolution_minutes = _parse_resolution(period.findtext("ns:resolution", "", namespaces))
    except ValueError:
        raise ValueError("Unsupported period resolution") from None
    if resolution_minutes not in (15, 30, 60):
        raise ValueError("Unsupported period resolution")
    resolution = timedelta(minutes=resolution_minutes)
    interval_count, period_remainder = divmod(end - start, resolution)
    first_index, start_remainder = divmod(max(start, window_start) - start, resolution)
    stop_index, end_remainder = divmod(min(end, window_end) - start, resolution)
    if period_remainder or start_remainder or end_remainder:
        raise ValueError("Period intervals do not align with the requested window")

    prices: dict[int, Decimal] = {}
    for point in period.findall("ns:Point", namespaces):
        try:
            position = int(point.findtext("ns:position", "", namespaces))
        except ValueError:
            raise ValueError("Invalid point position") from None
        if not 1 <= position <= interval_count or position in prices:
            raise ValueError("Point position is outside the period or repeated")
        prices[position] = _price(point.findtext("ns:price.amount", "", namespaces))
    if not prices:
        raise ValueError("Period has no prices")
    if curve_type == CURVE_VARIABLE_SIZED_BLOCK and 1 not in prices:
        raise ValueError("Period has no price at the start of its A03 curve")

    positions = sorted(prices)
    intervals = []
    ranges = _position_ranges(positions, curve_type, interval_count)
    for position, covered_positions in zip(positions, ranges, strict=True):
        first_covered = max(first_index, covered_positions.start - 1)
        stop_covered = min(stop_index, covered_positions.stop - 1)
        for index in range(first_covered, stop_covered):
            interval_start = start + index * resolution
            intervals.append(PriceInterval(
                interval_start, interval_start + resolution, resolution_minutes,
                prices[position], currency, measure_unit,
            ))
    return tuple(intervals)


def _read_intervals(
    payload: bytes,
    zone_eic: str,
    window_start: datetime,
    window_end: datetime,
) -> list[PriceInterval]:
    try:
        root = ET.fromstring(payload)
    except (ET.ParseError, LookupError) as error:
        raise ValueError("Malformed publication XML") from error
    namespace, _, tag = root.tag.removeprefix("{").partition("}")
    namespaces = {"ns": namespace}
    if (
        tag != "Publication_MarketDocument"
        or re.fullmatch(rf"{re.escape(PUBLICATION_NAMESPACE)}:7:\d+", namespace) is None
        or root.findtext("ns:type", "", namespaces) != "A44"
    ):
        raise ValueError("Expected an A44 publication document")

    timeseries = root.findall("ns:TimeSeries", namespaces)
    series_by_sequence: dict[str, list[ET.Element]] = {}
    for series in timeseries:
        sequence = series.findtext(SEQUENCE_TAG, "", namespaces).strip()
        series_by_sequence.setdefault(sequence, []).append(series)
    primary = series_by_sequence.get(SDAC_SEQUENCE) or series_by_sequence.get("")
    if not primary:
        raise ValueError("Response contains no primary day-ahead auction")

    periods: set[tuple[PriceInterval, ...]] = set()
    for series in primary:
        in_domain = series.findtext("ns:in_Domain.mRID", "", namespaces).strip()
        out_domain = series.findtext("ns:out_Domain.mRID", "", namespaces).strip()
        if in_domain != zone_eic or out_domain != zone_eic:
            raise ValueError("Publication domain does not match the requested bidding zone")
        agreement = series.findtext("ns:contract_MarketAgreement.type", namespaces=namespaces)
        if agreement is not None and agreement.strip() != "A01":
            raise ValueError("Unexpected market agreement in primary time series")
        currency = series.findtext("ns:currency_Unit.name", "", namespaces).strip()
        measure_unit = series.findtext("ns:price_Measure_Unit.name", "", namespaces).strip()
        curve_type = series.findtext("ns:curveType", "", namespaces).strip()
        if re.fullmatch(r"[A-Z]{3}", currency) is None or measure_unit != "MWH":
            raise ValueError("Missing or unsupported price currency or measurement unit")
        if curve_type not in ("A01", CURVE_VARIABLE_SIZED_BLOCK):
            raise ValueError("Unsupported price curve type")
        series_periods = series.findall("ns:Period", namespaces)
        if not series_periods:
            raise ValueError("Primary time series has no periods")
        for period in series_periods:
            periods.add(_period_intervals(
                period, namespaces, curve_type, currency, measure_unit, window_start, window_end
            ))

    intervals = sorted(interval for period in periods for interval in period)
    if len({interval.currency for interval in intervals}) > 1:
        raise ValueError("Response mixes currencies within the requested window")
    expected_start = window_start
    for interval in intervals:
        if interval.interval_start_utc != expected_start:
            raise ValueError("Requested window has a gap or overlapping price intervals")
        expected_start = interval.interval_end_utc
    if not intervals or expected_start != window_end:
        raise ValueError("Prices do not cover the requested window")
    return intervals


def validate_day_ahead_response(
    payload: bytes, zone_eic: str, window_start_micros: int, window_end_micros: int
) -> tuple[str | None, list[PriceInterval]]:
    """Return a validation error or all intervals, with no partial result on failure."""
    try:
        window_start = EPOCH + timedelta(microseconds=window_start_micros)
        window_end = EPOCH + timedelta(microseconds=window_end_micros)
        return None, _read_intervals(payload, zone_eic, window_start, window_end)
    except ValueError as error:
        return str(error), []
    except OverflowError:
        return "Publication timestamp is outside the supported range", []
