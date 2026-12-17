"""Ingestion-time data quality checks: split records into valid and quarantined."""

from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime

from ingestion.datasets import DatasetSpec, Record

log = logging.getLogger(__name__)

PRICE_FIELDS = ("open", "high", "low", "close")
REQUIRED_FIELDS = ("symbol", "open_time", "close_time", *PRICE_FIELDS, "volume")
# Reasons that mean "not ready yet", not "broken": excluded from the failure ratio
NOT_A_DEFECT = {"candle_not_closed"}


class DataQualityError(Exception):
    """Raised when a batch is too broken to load at all."""


MAX_REJECT_RATIO = 0.05


@dataclass
class ValidationResult:
    valid: list[Record] = field(default_factory=list)
    # Same records plus a "_reject_reason" key explaining why they were rejected
    quarantined: list[Record] = field(default_factory=list)
    # Defects over distinct records, excluding NOT_A_DEFECT rows
    defect_ratio: float = 0.0


def check_candle(record: Record, now: datetime) -> str | None:
    """Return why a single candle is invalid, or None if it passes every rule."""
    if any(record.get(f) is None for f in REQUIRED_FIELDS):
        return "missing_value"
    if record["close_time"] >= now:
        return "candle_not_closed"  # still changing; the next run will pick it up
    if any(record[f] <= 0 for f in PRICE_FIELDS):
        return "non_positive_price"
    if not (
        record["low"] <= min(record["open"], record["close"])
        and max(record["open"], record["close"]) <= record["high"]
    ):
        return "inconsistent_ohlc"
    if record["volume"] < 0:
        return "negative_volume"
    return None


def check_fx_rate(record: Record, now: datetime) -> str | None:
    """Return why a single FX rate is invalid, or None if it passes every rule."""
    if any(record.get(f) is None for f in ("symbol", "rate_date", "rate")):
        return "missing_value"
    if record["rate"] <= 0:
        return "non_positive_rate"
    return None


def check_daily_ohlc(record: Record, now: datetime) -> str | None:
    """Daily OHLC bar without volume (e.g. spot gold)."""
    if any(record.get(f) is None for f in ("symbol", "price_date", *PRICE_FIELDS)):
        return "missing_value"
    if any(record[f] <= 0 for f in PRICE_FIELDS):
        return "non_positive_price"
    if not (
        record["low"] <= min(record["open"], record["close"])
        and max(record["open"], record["close"]) <= record["high"]
    ):
        return "inconsistent_ohlc"
    return None


def check_thai_gold(record: Record, now: datetime) -> str | None:
    """Return why a Thai gold quote is invalid, or None if it passes every rule."""
    if any(record.get(f) is None for f in ("symbol", "announced_at", "buy_price", "sell_price")):
        return "missing_value"
    if record["buy_price"] <= 0 or record["sell_price"] <= 0:
        return "non_positive_price"
    if record["sell_price"] < record["buy_price"]:
        return "negative_spread"  # dealers never sell below their buying price
    return None


def validate_records(records: list[Record], spec: DatasetSpec, now: datetime) -> ValidationResult:
    """Split records into valid and quarantined by the spec's row check and key.

    - exact duplicate rows    -> keep one copy
    - same key, other values  -> quarantine every copy, broken or not: the source
                                 contradicted itself, so no copy is trustworthy
    - otherwise               -> the row check decides

    Never raises on the defect ratio, so the caller can write the quarantine before
    rejecting the batch with reject_if_too_defective. Raises DataQualityError only for
    an empty batch the spec doesn't allow.
    """
    if not records:
        if spec.allow_empty:
            log.info("No records in this window (normal for this dataset)")
            return ValidationResult()
        raise DataQualityError("Source returned no records")

    rows_by_key: dict[tuple, dict[tuple, Record]] = defaultdict(dict)
    for record in records:
        key = tuple(record[f] for f in spec.key_fields)
        rows_by_key[key][tuple(sorted(record.items()))] = record

    result = ValidationResult()
    for distinct in rows_by_key.values():
        if len(distinct) > 1:
            result.quarantined.extend(
                {**r, "_reject_reason": "conflicting_duplicate"} for r in distinct.values()
            )
            continue
        (record,) = distinct.values()
        reason = spec.check(record, now)
        if reason:
            result.quarantined.append({**record, "_reject_reason": reason})
        else:
            result.valid.append(record)

    not_ready = sum(r["_reject_reason"] in NOT_A_DEFECT for r in result.quarantined)
    counted = len(result.valid) + len(result.quarantined) - not_ready
    defects = len(result.quarantined) - not_ready
    result.defect_ratio = defects / counted if counted else 0.0
    log.info(
        "Validated %d records: %d valid, %d quarantined (%d defects = %.1f%%)",
        len(records),
        len(result.valid),
        len(result.quarantined),
        defects,
        result.defect_ratio * 100,
    )
    return result


def reject_if_too_defective(
    result: ValidationResult, max_reject_ratio: float = MAX_REJECT_RATIO
) -> None:
    """Fail the batch when more than max_reject_ratio of its distinct rows are defects."""
    if result.defect_ratio > max_reject_ratio:
        raise DataQualityError(
            f"{result.defect_ratio:.1%} of records are defective (limit {max_reject_ratio:.0%}); "
            "refusing to load this batch (its rejects are in quarantine)"
        )
