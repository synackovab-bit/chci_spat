"""Gold DQ gate (`dq/gold_gate.py`) and the Gold part of the DAG."""

from __future__ import annotations

import ast
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.framework import DQGateFailedError
from dq.gold_gate import GOLD_MART_SPECS, run_gold_gate

BATCH = "2026-01-20"
SPECS = {s.table_name: s for s in GOLD_MART_SPECS}


def _mart(spark: SparkSession, table: str, rows: list[dict]) -> DataFrame:
    """A mart DataFrame with every contract column (NULL unless given) plus `_as_of_date`."""
    columns = SPECS[table].columns
    full = [tuple(r.get(c) for c in columns) for r in rows]
    types = {
        "year_month": "string",
        "event_date": "date",
        "snapshot_date": "date",
        "survey_wave": "int",
        "label_complete": "boolean",
        "has_survey_response": "boolean",
        "churned_within_quarter": "int",
        "expense_count": "long",
        "event_count": "long",
    }
    text_cols = {
        "project_id",
        "client_id",
        "department",
        "category",
        "client_tier",
        "event_type",
        "seniority_level",
        "work_mode",
        "emp_id",
        "manager_id",
    }
    schema = ", ".join(
        f"{c} {types.get(c, 'string' if c in text_cols else 'double')}" for c in columns
    )
    return spark.createDataFrame(full, schema).withColumn("_as_of_date", F.to_date(F.lit(BATCH)))


def _seed(spark: SparkSession, lake: str, **overrides: list[dict]) -> None:
    good = {
        "gold_project_profitability": [{"project_id": "P1", "year_month": "2026-01"}],
        "gold_department_finance": [
            {"department": "Data", "category": "Travel", "year_month": "2026-01",
             "expense_count": 2, "billable_utilization_pct": 80.0},
        ],
        "gold_client_engagement": [
            {"client_id": "C1", "client_tier": "Gold", "event_type": "api_call",
             "event_date": date(2026, 1, 5), "event_count": 3},
        ],
        "gold_hr_enps_analytics": [
            {"department": "Data", "seniority_level": "Senior", "work_mode": "Remote",
             "survey_wave": 1, "enps_score": -20.0, "voluntary_attrition_rate": 5.0,
             "involuntary_attrition_rate": 0.0},
        ],
        "gold_employee_churn_features": [
            {"emp_id": "E1", "compa_ratio": 1.1, "churned_within_quarter": 0},
        ],
    }  # fmt: skip
    good.update(overrides)
    for table, rows in good.items():
        if rows is not None:
            _mart(spark, table, rows).write.format("delta").mode("overwrite").option(
                "overwriteSchema", "true"
            ).save(f"{lake}/gold/{table}")
    spark.createDataFrame(
        [("X1", date(2026, 1, 3)), ("X2", date(2026, 1, 4)), ("X3", date(2026, 2, 1))],
        "exp_id string, expense_date date",
    ).write.format("delta").mode("overwrite").save(f"{lake}/silver/silver_expenses")
    spark.createDataFrame(
        [(f"E{i}", date(2026, 1, 5)) for i in range(3)], "event_id string, event_date date"
    ).write.format("delta").mode("overwrite").save(f"{lake}/silver/silver_crm_events")


def _audit(spark: SparkSession, lake: str) -> dict[tuple[str, str], str]:
    rows = spark.read.format("delta").load(f"{lake}/dq/dq_audit_results").collect()
    return {(r["table_name"], r["check_name"]): r["status"] for r in rows if r["layer"] == "gold"}


def test_gate_passes_on_valid_marts(spark: SparkSession, tmp_path: Path) -> None:
    lake = str(tmp_path)
    _seed(spark, lake)
    results = run_gold_gate(spark, BATCH, lake, run_id="ok")
    assert all(r.status == "PASS" for r in results), [r for r in results if r.status != "PASS"]
    audit = _audit(spark, lake)
    # Σ expense_count (2) = Silver expenses up to the batch date (the Feb 1 one is later).
    assert audit[("gold_department_finance", "reconcile_expense_count")] == "PASS"
    assert audit[("gold_client_engagement", "reconcile_event_count")] == "PASS"
    assert audit[("gold_employee_churn_features", "churn_label_binary")] == "PASS"


@pytest.mark.parametrize(
    ("table", "rows", "failed_check"),
    [
        (
            "gold_project_profitability",
            [{"project_id": "P1", "year_month": "2026-01"}] * 2,
            "unique_project_id_year_month",
        ),
        (
            "gold_hr_enps_analytics",
            [{"department": "Data", "seniority_level": "Senior", "work_mode": "Remote",
              "survey_wave": 1, "enps_score": 150.0}],
            "enps_score_in_range",
        ),
        (
            "gold_client_engagement",
            [{"client_id": "C1", "client_tier": "Gold", "event_type": "api_call",
              "event_date": date(2026, 1, 5), "event_count": 2}],
            "reconcile_event_count",
        ),
        ("gold_employee_churn_features", [{"emp_id": None, "compa_ratio": 1.0}], "not_null_emp_id"),
        (
            "gold_employee_churn_features",
            [{"emp_id": "E1", "compa_ratio": 0.0, "churned_within_quarter": 0}],
            "compa_ratio_positive",
        ),
    ],
)  # fmt: skip
def test_gate_fails_on_error_checks(
    spark: SparkSession, tmp_path: Path, table: str, rows: list[dict], failed_check: str
) -> None:
    lake = str(tmp_path)
    _seed(spark, lake, **{table: rows})
    with pytest.raises(DQGateFailedError):
        run_gold_gate(spark, BATCH, lake, run_id="bad")
    assert _audit(spark, lake)[(table, failed_check)] == "FAIL"


def test_warn_rules_do_not_stop_the_run(spark: SparkSession, tmp_path: Path) -> None:
    lake = str(tmp_path)
    over = [
        {"department": "Data", "category": "Travel", "year_month": "2026-01",
         "expense_count": 2, "billable_utilization_pct": 130.0},
    ]  # fmt: skip
    _seed(spark, lake, gold_department_finance=over)
    run_gold_gate(spark, BATCH, lake, run_id="warn")  # no exception
    audit = _audit(spark, lake)
    assert audit[("gold_department_finance", "billable_utilization_over_100")] == "WARN"


def test_stale_mart_fails(spark: SparkSession, tmp_path: Path) -> None:
    lake = str(tmp_path)
    _seed(spark, lake)
    with pytest.raises(DQGateFailedError):
        run_gold_gate(spark, "2026-01-21", lake, run_id="stale")  # marts built for Jan 20
    assert _audit(spark, lake)[("gold_project_profitability", "fresh_as_of_date")] == "FAIL"


def test_churn_mart_optional_before_snapshot(spark: SparkSession, tmp_path: Path) -> None:
    lake = str(tmp_path)
    _seed(spark, lake, gold_employee_churn_features=None)
    run_gold_gate(spark, "2026-01-16", lake, run_id="early", table_names=[
        "gold_employee_churn_features"
    ])  # fmt: skip
    assert _audit(spark, lake)[("gold_employee_churn_features", "table_exists")] == "PASS"
    with pytest.raises(DQGateFailedError):
        run_gold_gate(
            spark, BATCH, lake, run_id="late", table_names=["gold_employee_churn_features"]
        )


def test_dag_gold_tasks_wired() -> None:
    dag_path = Path("dags/medallion_daily_dag.py")
    if not dag_path.exists():
        pytest.skip("dags/ directory is not mounted in this container")
    source = dag_path.read_text(encoding="utf-8")
    compile(ast.parse(source, filename=str(dag_path)), str(dag_path), "exec")
    assert "_todo" not in source
    assert "EmptyOperator" not in source
    for expected in (
        "build_project_profitability",
        "build_department_finance",
        "build_client_engagement",
        "build_hr_enps_analytics",
        "build_employee_churn_features",
        "dq/gold_gate.py",
        'task_id="refresh_reporting_layer"',
    ):
        assert expected in source
