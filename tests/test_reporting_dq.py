"""DQ health dashboard tab: calculations and a full render (no Spark needed).

Skipped in the Spark image (no pandas / Streamlit); runs natively and in CI.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("streamlit")
pytest.importorskip("plotly")

from streamlit.testing.v1 import AppTest  # noqa: E402

from reporting.views import dq  # noqa: E402

APP_FILE = str(Path(__file__).resolve().parents[1] / "reporting" / "app.py")
D1, D2 = date(2026, 1, 5), date(2026, 1, 6)


def audit_rows() -> pd.DataFrame:
    cols = [
        "run_id",
        "batch_date",
        "layer",
        "table_name",
        "check_name",
        "severity",
        "status",
        "failed_count",
        "total_count",
    ]
    ts = "silver_timesheets"
    rows = [
        # Day 1: 3,211 timesheets ingested, 2,566 valid -> 645 quarantined (ratio over 8 %: WARN).
        ("r1", D1, "silver", ts, "quarantine_ratio", "WARN", "WARN", 645, 3211),
        ("r1", D1, "silver", ts, "unique_ts_id", "ERROR", "PASS", 0, 2566),
        ("r1", D1, "silver", ts, "not_null_ts_id", "ERROR", "PASS", 0, 2566),
        ("r1", D1, "silver", ts, "row_reconciliation", "ERROR", "PASS", 0, 3492),
        ("r1", D1, "silver", ts, "quarantine_hours_over_24", "WARN", "WARN", 183, 3211),
        # Day 1: invoices, 403 ingested, 401 valid (ratio under threshold: PASS, failed 0).
        ("r1", D1, "silver", "silver_invoices", "quarantine_ratio", "WARN", "PASS", 0, 403),
        ("r1", D1, "silver", "silver_invoices", "unique_inv_id", "ERROR", "PASS", 0, 401),
        # Day 2: a hard failure.
        ("r2", D2, "silver", ts, "quarantine_ratio", "WARN", "PASS", 0, 100),
        ("r2", D2, "silver", ts, "unique_ts_id", "ERROR", "FAIL", 3, 100),
        ("r2", D2, "silver", ts, "quarantine_hours_over_24", "WARN", "WARN", 5, 100),
        ("r2", D2, "bronze", "timesheets", "row_count_positive", "ERROR", "PASS", 0, 120),
    ]
    return pd.DataFrame(rows, columns=cols)


def test_status_history() -> None:
    history = dq.status_history(audit_rows())
    assert list(history.columns) == ["PASS", "WARN", "FAIL"]
    assert history.loc[D1].tolist() == [5, 2, 0]
    assert history.loc[D2].tolist() == [2, 1, 1]


def test_day_status_is_worst_check() -> None:
    days = dq.day_status(audit_rows()).set_index(["batch_date", "layer"])["status"]
    assert days[(D1, "silver")] == "WARN"
    assert days[(D2, "silver")] == "FAIL"
    assert days[(D2, "bronze")] == "PASS"


def test_ingested_vs_quarantined_from_audit_rows() -> None:
    flow = dq.ingested_vs_quarantined(audit_rows()).set_index(["batch_date", "table_name"])
    ts = flow.loc[(D1, "silver_timesheets")]
    assert (ts["ingested_rows"], ts["valid_rows"], ts["quarantined_rows"]) == (3211, 2566, 645)
    assert ts["quarantine_pct"] == round(645 / 3211 * 100, 2)
    # Under the threshold the ratio check reports failed_count 0, but the 2 orphans still show.
    assert flow.loc[(D1, "silver_invoices"), "quarantined_rows"] == 2
    assert flow.loc[(D2, "silver_timesheets"), "quarantined_rows"] == 0
    assert (D2, "timesheets") not in flow.index  # no quarantine check, no row


def test_failures_by_rule() -> None:
    failures = dq.failures_by_rule(audit_rows())
    assert failures.iloc[0]["status"] == "FAIL"
    assert failures.iloc[0]["check_name"] == "unique_ts_id"
    over_24 = failures[failures["check_name"] == "quarantine_hours_over_24"].iloc[0]
    assert over_24["days"] == 2 and over_24["failed_rows"] == 188 and over_24["last"] == D2
    assert dq.failures_by_rule(audit_rows().query("status == 'PASS'")).empty


def test_dq_tab_renders(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    monkeypatch.setattr(dq, "load_table", audit_rows)
    at = AppTest.from_file(APP_FILE, default_timeout=60)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    tab = next(t for t in at.tabs if t.label.startswith("4. Pipeline"))
    assert not tab.error
    metrics = {m.label: m.value for m in tab.metric}
    assert metrics["Checks run"] == "11"
    assert metrics["Failed (ERROR)"] == "1"
    assert metrics["Latest batch 2026-01-06"] == "FAIL"
