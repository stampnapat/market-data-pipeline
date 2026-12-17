from __future__ import annotations

from collections import Counter
from datetime import timedelta
from decimal import Decimal

import pytest

from ingestion.sources.binance import CANDLE_SPEC
from ingestion.validation import (
    DataQualityError,
    check_candle,
    reject_if_too_defective,
    validate_records,
)


def validate(records, now):
    return validate_records(records, CANDLE_SPEC, now)


def test_clean_batch_passes_untouched(candles, now):
    result = validate(candles, now)
    assert len(result.valid) == len(candles)
    assert result.quarantined == []


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"close": None}, "missing_value"),
        ({"open": Decimal("0")}, "non_positive_price"),
        ({"low": Decimal("-1")}, "non_positive_price"),
        ({"high": Decimal("1")}, "inconsistent_ohlc"),  # high below low
        ({"low": Decimal("99999999")}, "inconsistent_ohlc"),  # low above open/close
        ({"volume": Decimal("-0.1")}, "negative_volume"),
    ],
)
def test_each_rule_reports_its_reason(candles, now, change, reason):
    assert check_candle({**candles[0], **change}, now) == reason


def test_open_candle_is_quarantined_but_not_a_defect(candles):
    # "now" is in the middle of the last candle -> it has not closed yet
    now = candles[-1]["open_time"] + timedelta(minutes=30)
    result = validate(candles, now)
    reject_if_too_defective(result, max_reject_ratio=0.0)  # would raise if counted
    assert [r["_reject_reason"] for r in result.quarantined] == ["candle_not_closed"]
    assert len(result.valid) == len(candles) - 1


def test_exact_duplicate_is_kept_once(candles, now):
    result = validate([*candles, candles[0]], now)
    assert len(result.valid) == len(candles)
    assert result.quarantined == []


def test_conflicting_duplicates_are_all_quarantined(candles, now):
    conflict = {**candles[0], "close": candles[0]["close"] + Decimal("0.01")}
    result = validate([*candles, conflict], now)
    assert Counter(r["_reject_reason"] for r in result.quarantined) == {"conflicting_duplicate": 2}
    assert len(result.valid) == len(candles) - 1


def test_empty_batch_fails_loudly(now):
    with pytest.raises(DataQualityError, match="no records"):
        validate([], now)


@pytest.fixture
def day(candles):
    """24 distinct hourly candles: the first fixture candle shifted hour by hour."""
    c = candles[0]
    return [
        {
            **c,
            "open_time": c["open_time"] + timedelta(hours=h),
            "close_time": c["close_time"] + timedelta(hours=h),
        }
        for h in range(24)
    ]


def broken(candles, n):
    return [{**c, "open": Decimal("-1")} if i < n else c for i, c in enumerate(candles)]


def test_defects_up_to_five_percent_are_quarantined_and_the_rest_loads(day, now):
    result = validate(broken(day, 1), now)  # 1/24 = 4.2 %
    reject_if_too_defective(result)
    assert len(result.valid) == 23
    assert [r["_reject_reason"] for r in result.quarantined] == ["non_positive_price"]


def test_more_than_five_percent_defects_reject_the_batch(day, now):
    result = validate(broken(day, 2), now)  # 2/24 = 8.3 %
    with pytest.raises(DataQualityError, match="defective"):
        reject_if_too_defective(result)


def test_a_rejected_batch_still_reports_its_defects(day, now):
    # validation itself never raises on the ratio, so the caller can quarantine first
    result = validate(broken(day, 24), now)
    assert len(result.quarantined) == 24
    assert result.defect_ratio == 1.0


def test_exact_duplicates_do_not_dilute_the_defect_ratio(day, now):
    # 2 defects among 24 distinct candles is 8.3 %, however many exact copies arrive
    batch = broken(day, 2) + day[2:] + day[2:]
    result = validate(batch, now)
    assert result.defect_ratio == pytest.approx(2 / 24)


def test_a_key_the_source_contradicts_never_loads_even_if_one_copy_is_broken(candles, now):
    bad_copy = {**candles[0], "open": Decimal("-5")}
    result = validate([*candles, bad_copy], now)
    reasons = Counter(r["_reject_reason"] for r in result.quarantined)
    assert reasons == {"conflicting_duplicate": 2}
    assert candles[0] not in result.valid
