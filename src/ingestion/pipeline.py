"""One ingestion run, outside Airflow so it can be tested: fetch -> validate -> raw layer."""

from __future__ import annotations

from datetime import datetime

from ingestion.sources.base import Source
from ingestion.storage.delta import RawBatch, StorageOptions, write_quarantine, write_raw
from ingestion.validation import reject_if_too_defective, validate_records


def ingest_window(
    source: Source,
    start: datetime,
    end: datetime,
    base_uri: str,
    storage_options: StorageOptions,
    now: datetime,
) -> RawBatch | None:
    """Write the window's valid rows to raw and its rejects to quarantine.

    Quarantine is written before the defect gate, so a rejected batch still leaves a
    record of what was wrong: for a 1-row-a-day source, one bad row is a 100 % defect
    rate, and before this order it vanished with the failed task.
    """
    records = source.fetch(start, end)
    result = validate_records(records, source.spec, now)
    write_quarantine(
        result.quarantined, source.spec, source.name, start.date(), base_uri, storage_options
    )
    reject_if_too_defective(result)
    return write_raw(result.valid, source.spec, source.name, base_uri, storage_options)
