"""Unit tests for `gold_project_profitability`."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold import build_project_profitability as gpp

OPEN_END = date(9999, 12, 31)


@pytest.fixture()
def frames(spark: SparkSession):
    # E1's rate rises from 50 to 80 on 2026-01-10 (half-open SCD2 intervals).
    scd2 = spark.createDataFrame(
        [
            ("E1", date(2026, 1, 1), date(2026, 1, 10), 50.0),
            ("E1", date(2026, 1, 10), OPEN_END, 80.0),
            ("E2", date(2026, 1, 1), OPEN_END, 100.0),
        ],
        "emp_id string, valid_from date, valid_to date, hourly_rate_eur double",
    )
    timesheets = spark.createDataFrame(
        [
            ("E1", "P1", date(2026, 1, 9), 8.0),  # old rate: 400
            ("E1", "P1", date(2026, 1, 10), 8.0),  # new rate on the change day: 640
            ("E2", "P1", date(2026, 2, 2), 2.0),  # 200
            ("E9", "P1", date(2026, 2, 3), 3.0),  # unknown employee: unrated
            ("E2", "P2", date(2026, 1, 5), 1.0),  # 100, P2 has no invoices
        ],
        "emp_id string, project_id string, work_date date, hours double",
    )
    invoices = spark.createDataFrame(
        [
            ("P1", date(2026, 1, 20), 2000.0, False),
            ("P1", date(2026, 1, 25), -500.0, True),
            ("P3", date(2026, 3, 1), 700.0, False),  # revenue but no timesheets
        ],
        "project_id string, issued_date date, amount_eur double, is_credit_note boolean",
    )
    projects = spark.createDataFrame(
        [("P1", "C1", 10000.0), ("P2", "C2", 1000.0), ("P3", "C3", 500.0)],
        "project_id string, client_id string, budget_eur double",
    )
    return timesheets, scd2, invoices, projects


def _rows(df):
    return {(r["project_id"], r["year_month"]): r for r in df.collect()}


def test_point_in_time_labor_cost_and_revenue(frames):
    rows = _rows(gpp.build(*frames))
    jan = rows[("P1", "2026-01")]
    assert jan["billable_hours"] == 16.0
    assert jan["labor_cost_eur"] == 1040.0  # 8*50 + 8*80, not 16*80
    assert jan["invoiced_revenue_eur"] == 2000.0
    assert jan["credit_notes_eur"] == -500.0
    assert jan["net_revenue_eur"] == 1500.0
    assert jan["gross_margin_eur"] == 460.0
    assert jan["gross_margin_pct"] == pytest.approx(30.67)
    assert jan["client_id"] == "C1"


def test_unrated_hours_and_zero_revenue_margin(frames):
    rows = _rows(gpp.build(*frames))
    feb = rows[("P1", "2026-02")]
    assert feb["billable_hours"] == 5.0
    assert feb["unrated_hours"] == 3.0
    assert feb["labor_cost_eur"] == 200.0
    assert feb["net_revenue_eur"] == 0.0
    assert feb["gross_margin_pct"] is None  # safe division


def test_margin_pct_null_when_net_revenue_negative(spark: SparkSession):
    # Credit notes exceed invoices: margin -1,100 on net revenue -600 must not show +183 %.
    timesheets = spark.createDataFrame(
        [("E1", "P4", date(2026, 1, 5), 5.0)],
        "emp_id string, project_id string, work_date date, hours double",
    )
    scd2 = spark.createDataFrame(
        [("E1", date(2026, 1, 1), OPEN_END, 100.0)],
        "emp_id string, valid_from date, valid_to date, hourly_rate_eur double",
    )
    invoices = spark.createDataFrame(
        [("P4", date(2026, 1, 6), 400.0, False), ("P4", date(2026, 1, 7), -1000.0, True)],
        "project_id string, issued_date date, amount_eur double, is_credit_note boolean",
    )
    projects = spark.createDataFrame(
        [("P4", "C4", 5000.0)], "project_id string, client_id string, budget_eur double"
    )
    row = gpp.build(timesheets, scd2, invoices, projects).collect()[0]
    assert row["net_revenue_eur"] == -600.0
    assert row["gross_margin_eur"] == -1100.0
    assert row["gross_margin_pct"] is None


def test_full_outer_grain_and_cumulative_budget(frames):
    rows = _rows(gpp.build(*frames))
    assert set(rows) == {("P1", "2026-01"), ("P1", "2026-02"), ("P2", "2026-01"), ("P3", "2026-03")}
    assert rows[("P3", "2026-03")]["labor_cost_eur"] == 0.0
    assert rows[("P3", "2026-03")]["net_revenue_eur"] == 700.0
    # Budget burn is cumulative: P1 = 1040 by Jan, 1240 by Feb, of 10,000.
    assert rows[("P1", "2026-01")]["budget_utilization_pct"] == pytest.approx(10.4)
    assert rows[("P1", "2026-02")]["labor_cost_to_date_eur"] == 1240.0
    assert rows[("P1", "2026-02")]["budget_utilization_pct"] == pytest.approx(12.4)
    assert rows[("P2", "2026-01")]["budget_utilization_pct"] == pytest.approx(10.0)


def test_run_is_idempotent_and_respects_as_of_date(spark, frames, tmp_path: Path):
    timesheets, scd2, invoices, projects = frames
    lake = str(tmp_path)
    for name, df in {
        "silver_timesheets": timesheets,
        "silver_employees_scd2": scd2,
        "silver_invoices": invoices,
        "silver_projects": projects,
    }.items():
        df.write.format("delta").save(f"{lake}/silver/{name}")

    gpp.run(spark, "2026-01-31", lake, run_id="r1")
    gpp.run(spark, "2026-01-31", lake, run_id="r2")
    out = spark.read.format("delta").load(f"{lake}/gold/{gpp.TABLE_NAME}")
    assert out.count() == 2  # P1 and P2 in January; Feb/Mar data is after the as-of date
    assert {r["_run_id"] for r in out.collect()} == {"r2"}
    assert out.groupBy("project_id", "year_month").count().filter("count > 1").count() == 0


def test_labor_cost_is_exact_decimal(spark: SparkSession):
    # 1 h x EUR 1.005 is exactly half a cent over EUR 1.00. In floating point 1.005 is
    # 1.00499999..., which would round down; the decimal sum rounds half-up to 1.01 every time,
    # whatever order Spark adds the rows in.
    timesheets = spark.createDataFrame(
        [("E1", "P1", date(2026, 1, 5), 1.0)],
        "emp_id string, project_id string, work_date date, hours double",
    )
    scd2 = spark.createDataFrame(
        [("E1", date(2026, 1, 1), OPEN_END, 1.005)],
        "emp_id string, valid_from date, valid_to date, hourly_rate_eur double",
    )
    row = gpp.labor_by_project_month(timesheets, scd2).collect()[0]
    assert row["labor_cost_eur"] == 1.01
