"""ingest_window wiring: what reaches raw and quarantine, using a local folder as the bucket."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from deltalake import DeltaTable

from ingestion.pipeline import ingest_window
from ingestion.sources.frankfurter import FX_SPEC
from ingestion.storage.delta import quarantine_uri, table_uri
from ingestion.validation import DataQualityError

START = datetime(2026, 11, 2, tzinfo=UTC)
END = datetime(2026, 11, 3, tzinfo=UTC)
NOW = datetime(2026, 11, 5, tzinfo=UTC)


class StubSource:
    name = "fx_rates"
    spec = FX_SPEC

    def __init__(self, records):
        self.records = records

    def fetch(self, start, end):
        return self.records


def fx(rate: str) -> dict:
    return {"symbol": "USDTHB", "rate_date": date(2026, 11, 2), "rate": Decimal(rate)}


def test_a_clean_day_lands_in_raw(tmp_path):
    batch = ingest_window(StubSource([fx("33.76")]), START, END, str(tmp_path), None, NOW)
    assert batch is not None
    assert DeltaTable(table_uri(str(tmp_path), "fx_rates")).to_pyarrow_table().num_rows == 1


def test_a_rejected_batch_is_still_quarantined_and_never_reaches_raw(tmp_path):
    # FX has one row a day, so one bad row is a 100 % defect rate
    with pytest.raises(DataQualityError):
        ingest_window(StubSource([fx("0")]), START, END, str(tmp_path), None, NOW)
    rejects = DeltaTable(quarantine_uri(str(tmp_path), "fx_rates")).to_pyarrow_table()
    assert rejects.column("_reject_reason").to_pylist() == ["non_positive_rate"]
    with pytest.raises(Exception, match="(?i)not.*found|no .*table|not a delta"):
        DeltaTable(table_uri(str(tmp_path), "fx_rates"))
