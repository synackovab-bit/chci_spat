"""Gold layer Data Quality gate runner.

Validates the 5 Gold marts after `gold_marts` for a logical `batch_date`:
- Delta table exists (`gold_employee_churn_features` only from its snapshot date on)
- Expected columns (the column contract in `docs/GOLD_PLAN.md`, which the dashboard depends on)
- Grain columns are never NULL and the grain is unique (`check_unique_key`)
- The mart was rebuilt for this run (`_as_of_date = batch_date`)
- ERROR value ranges: `enps_score` in [-100, 100], attrition rates in [0, 100],
  `compa_ratio > 0`, `churned_within_quarter` in {0, 1}
- ERROR reconciliation with Silver: Σ `event_count` = `silver_crm_events` rows and
  Σ `expense_count` = `silver_expenses` rows (business date <= `batch_date`)
- WARN: `billable_utilization_pct > 100`, `gross_margin_pct < -100`

Persists check results idempotently to `<lakehouse_root>/dq/dq_audit_results` (layer `gold`) and
raises `DQGateFailedError` if any ERROR check fails.
"""

from __future__ import annotations

import argparse
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_expected_schema, check_unique_key
from dq.framework import (
    DQCheckResult,
    _parse_batch_date,
    check_not_null,
    enforce_dq_gate,
    write_audit_results,
)
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

LAYER = "gold"
QUESTION_COLUMNS = tuple(f"q{i:02d}" for i in range(2, 11))


@dataclass(frozen=True)
class RangeRule:
    """Rows matching `violation` (SQL) fail the check; NULLs never match, so they pass."""

    check_name: str
    violation: str
    severity: str = "ERROR"


@dataclass(frozen=True)
class Reconciliation:
    """Σ `gold_column` must equal the rows of a Silver table with `date_column <= batch_date`."""

    check_name: str
    gold_column: str
    silver_table: str
    date_column: str


@dataclass(frozen=True)
class GoldMartSpec:
    table_name: str
    grain: tuple[str, ...]
    columns: tuple[str, ...]
    available_from: str | None = None  # before this date the mart is not built yet
    rules: tuple[RangeRule, ...] = field(default_factory=tuple)
    reconciliations: tuple[Reconciliation, ...] = field(default_factory=tuple)


GOLD_MART_SPECS: tuple[GoldMartSpec, ...] = (
    GoldMartSpec(
        table_name="gold_project_profitability",
        grain=("project_id", "year_month"),
        columns=(
            "project_id",
            "year_month",
            "client_id",
            "budget_eur",
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "net_revenue_eur",
            "billable_hours",
            "labor_cost_eur",
            "gross_margin_eur",
            "gross_margin_pct",
            "labor_cost_to_date_eur",
            "budget_utilization_pct",
            "unrated_hours",
        ),
        rules=(RangeRule("gross_margin_pct_below_minus_100", "gross_margin_pct < -100", "WARN"),),
    ),
    GoldMartSpec(
        table_name="gold_department_finance",
        grain=("department", "category", "year_month"),
        columns=(
            "department",
            "category",
            "year_month",
            "total_expense_eur",
            "expense_count",
            "headcount",
            "billable_hours",
            "available_hours",
            "billable_utilization_pct",
        ),
        rules=(
            RangeRule("billable_utilization_over_100", "billable_utilization_pct > 100", "WARN"),
        ),
        reconciliations=(
            Reconciliation(
                "reconcile_expense_count", "expense_count", "silver_expenses", "expense_date"
            ),
        ),
    ),
    GoldMartSpec(
        table_name="gold_client_engagement",
        grain=("client_id", "client_tier", "event_type", "event_date"),
        columns=(
            "client_id",
            "client_tier",
            "event_type",
            "event_date",
            "event_count",
            "avg_api_latency_ms",
            "critical_ticket_count",
            "pipeline_arr_delta_eur",
        ),
        reconciliations=(
            Reconciliation(
                "reconcile_event_count", "event_count", "silver_crm_events", "event_date"
            ),
        ),
    ),
    GoldMartSpec(
        table_name="gold_hr_enps_analytics",
        grain=("department", "seniority_level", "work_mode", "survey_wave"),
        columns=(
            "department",
            "seniority_level",
            "work_mode",
            "survey_wave",
            "respondent_count",
            "promoter_count",
            "passive_count",
            "detractor_count",
            "enps_score",
            *(f"avg_{q}" for q in QUESTION_COLUMNS),
            "headcount",
            "voluntary_leavers",
            "involuntary_leavers",
            "voluntary_attrition_rate",
            "involuntary_attrition_rate",
        ),
        rules=(
            RangeRule("enps_score_in_range", "enps_score < -100 OR enps_score > 100"),
            RangeRule(
                "attrition_rates_in_range",
                "voluntary_attrition_rate < 0 OR voluntary_attrition_rate > 100 "
                "OR involuntary_attrition_rate < 0 OR involuntary_attrition_rate > 100",
            ),
        ),
    ),
    GoldMartSpec(
        table_name="gold_employee_churn_features",
        grain=("emp_id",),
        columns=(
            "emp_id",
            "snapshot_date",
            "department",
            "seniority_level",
            "work_mode",
            "distance_km",
            "manager_id",
            "hourly_rate_eur",
            "compa_ratio",
            "tenure_years",
            "months_since_promotion",
            "avg_daily_hours",
            "weekend_work_days",
            "has_survey_response",
            "enps_score",
            *QUESTION_COLUMNS,
            "churned_within_quarter",
            "label_complete",
        ),
        available_from="2026-01-17",
        rules=(
            RangeRule("compa_ratio_positive", "compa_ratio <= 0"),
            RangeRule("churn_label_binary", "churned_within_quarter NOT IN (0, 1)"),
        ),
    ),
)


def _result(
    run_id: str,
    batch_date: date,
    table_name: str,
    check_name: str,
    severity: str,
    failed_count: int,
    total_count: int,
) -> DQCheckResult:
    if failed_count == 0:
        status = "PASS"
    else:
        status = "WARN" if severity == "WARN" else "FAIL"
    return DQCheckResult(
        run_id=run_id,
        batch_date=batch_date,
        layer=LAYER,
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        status=status,
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def _reconcile(
    spark: SparkSession,
    df: DataFrame,
    rec: Reconciliation,
    *,
    spec: GoldMartSpec,
    lakehouse_root: str,
    batch_date: date,
    run_id: str,
) -> DQCheckResult:
    silver_path = join_path(lakehouse_root, "silver", rec.silver_table)
    if not DeltaTable.isDeltaTable(spark, silver_path):
        expected = 0
    else:
        expected = (
            spark.read.format("delta")
            .load(silver_path)
            .filter(F.col(rec.date_column) <= F.lit(batch_date))
            .count()
        )
    actual = df.agg(F.coalesce(F.sum(rec.gold_column), F.lit(0))).first()[0]
    return _result(
        run_id,
        batch_date,
        spec.table_name,
        rec.check_name,
        "ERROR",
        abs(int(actual) - expected),
        expected,
    )


def validate_gold_mart(
    spark: SparkSession,
    spec: GoldMartSpec,
    *,
    batch_date: str,
    lakehouse_root: str,
    run_id: str,
) -> list[DQCheckResult]:
    """Run the Gold DQ checks for one mart."""
    parsed_date = _parse_batch_date(batch_date)
    table_path = join_path(lakehouse_root, "gold", spec.table_name)
    not_due = spec.available_from is not None and parsed_date < date.fromisoformat(
        spec.available_from
    )

    if not DeltaTable.isDeltaTable(spark, table_path):
        return [
            _result(
                run_id,
                parsed_date,
                spec.table_name,
                "table_exists",
                "ERROR",
                0 if not_due else 1,
                0,
            )
        ]
    if not_due:
        return [_result(run_id, parsed_date, spec.table_name, "table_exists", "ERROR", 0, 0)]

    df = spark.read.format("delta").load(table_path).cache()
    total = df.count()
    kwargs = dict(run_id=run_id, batch_date=parsed_date, layer=LAYER, table_name=spec.table_name)
    results = [check_expected_schema(df, spec.columns, severity="ERROR", **kwargs)]

    present = set(df.columns)
    for col_name in spec.grain:
        if col_name in present:
            results.append(check_not_null(df, col_name, severity="ERROR", **kwargs))
    if set(spec.grain) <= present:
        results.append(check_unique_key(df, spec.grain, severity="ERROR", **kwargs))

    if "_as_of_date" in present:
        stale = df.filter(
            F.col("_as_of_date").isNull() | (F.col("_as_of_date") != F.lit(parsed_date))
        ).count()
        results.append(
            _result(run_id, parsed_date, spec.table_name, "fresh_as_of_date", "ERROR", stale, total)
        )

    for rule in spec.rules:
        try:
            failed = df.filter(F.expr(rule.violation)).count()
        except Exception:  # noqa: BLE001 - a missing column is reported by the schema check
            continue
        results.append(
            _result(
                run_id, parsed_date, spec.table_name, rule.check_name, rule.severity, failed, total
            )
        )

    for rec in spec.reconciliations:
        if rec.gold_column in present:
            results.append(
                _reconcile(
                    spark,
                    df,
                    rec,
                    spec=spec,
                    lakehouse_root=lakehouse_root,
                    batch_date=parsed_date,
                    run_id=run_id,
                )
            )

    df.unpersist()
    return results


def run_gold_gate(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    table_names: Sequence[str] | None = None,
) -> list[DQCheckResult]:
    """Execute Gold DQ checks, persist audit records, and enforce the hard gate."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"gold-dq-{batch_date}-{uuid.uuid4().hex[:8]}"
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")
    specs = (
        [s for s in GOLD_MART_SPECS if s.table_name in set(table_names)]
        if table_names is not None
        else list(GOLD_MART_SPECS)
    )

    results: list[DQCheckResult] = []
    for spec in specs:
        results.extend(
            validate_gold_mart(
                spark,
                spec,
                batch_date=batch_date,
                lakehouse_root=resolved_lakehouse,
                run_id=resolved_run_id,
            )
        )

    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Gold Data Quality gate.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--tables",
        nargs="*",
        default=None,
        help="Optional subset of Gold marts to validate (default: all 5).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("dq-gold-gate")
    try:
        results = run_gold_gate(
            spark,
            batch_date=args.batch_date,
            lakehouse_root=args.lakehouse_root,
            run_id=args.run_id,
            table_names=args.tables,
        )
        print(f"Gold DQ gate PASSED for batch_date={args.batch_date} ({len(results)} checks run).")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
