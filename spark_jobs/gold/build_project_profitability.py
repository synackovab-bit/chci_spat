"""Gold mart: `gold/gold_project_profitability`, grain `(project_id, year_month)`.

Inputs (Silver): `silver_timesheets`, `silver_employees_scd2`, `silver_invoices`, `silver_projects`.

Metrics (definitions: `docs/SANITY_CHECKS.md` §2):
- `billable_hours`: sum of `hours` of valid timesheets (Silver only keeps rows with a project).
- `labor_cost_eur`: sum of `hours * hourly_rate_eur`, where the rate is the employee's SCD2
  version valid on `work_date`. Simon's SCD2 uses half-open intervals, so the join is
  `work_date >= valid_from AND work_date < valid_to`. Computed in exact decimals and rounded
  once, so the result does not depend on the order Spark adds rows in.
- `invoiced_revenue_eur` (positive invoices), `credit_notes_eur` (negative, credit notes),
  `net_revenue_eur` = their sum. Invoices are placed in the month of `issued_date`.
- `gross_margin_eur` = net revenue - labor cost. `gross_margin_pct` = margin / net revenue * 100,
  NULL when net revenue is <= 0: when credit notes exceed invoices, a loss divided by a negative
  revenue would give a positive percentage (e.g. -42,916 / -34,379 = +124.8 %).
- `budget_utilization_pct` = labor cost **to date** (cumulative up to and including the month)
  / `budget_eur` * 100, so each row shows how much of the budget has been burned by then.

Idempotency: the table is rebuilt from Silver as of `batch_date` (rows with `work_date` /
`issued_date` <= `batch_date`) and fully overwritten, so re-running a date gives the same table.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_project_profitability"
EXACT_HOURS = "decimal(10,2)"  # timesheet hours are in quarter hours
EXACT_RATE = "decimal(16,6)"  # some hourly rates have more than 2 decimals
GRAIN = ("project_id", "year_month")
OUTPUT_COLUMNS = (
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
)


def _year_month(col: str) -> Column:
    return F.date_format(F.col(col), "yyyy-MM")


def _safe_pct(numerator: Column, denominator: Column) -> Column:
    return F.when(denominator != 0, F.round(numerator / denominator * 100, 2))


def labor_by_project_month(timesheets: DataFrame, scd2: DataFrame) -> DataFrame:
    """Hours and point-in-time labor cost per `(project_id, year_month)`.

    Timesheets with no SCD2 version valid on `work_date` are kept (left join): their hours
    count as `billable_hours` and as `unrated_hours`, but add no labor cost.
    """
    ts = timesheets.select("emp_id", "project_id", "work_date", "hours").alias("ts")
    emp = scd2.select("emp_id", "valid_from", "valid_to", "hourly_rate_eur").alias("emp")
    joined = ts.join(
        emp,
        (F.col("ts.emp_id") == F.col("emp.emp_id"))
        & (F.col("ts.work_date") >= F.col("emp.valid_from"))
        & (F.col("ts.work_date") < F.col("emp.valid_to")),
        "left",
    )
    return joined.groupBy(
        F.col("ts.project_id").alias("project_id"),
        _year_month("ts.work_date").alias("year_month"),
    ).agg(
        F.sum("ts.hours").alias("billable_hours"),
        # Exact decimal arithmetic: thousands of hours x rate products end in exactly half a cent,
        # so a floating-point sum would round up or down depending on the (non-deterministic)
        # order Spark adds rows in, and a re-run could differ by a few cents.
        F.round(
            F.sum(
                F.col("ts.hours").cast(EXACT_HOURS) * F.col("emp.hourly_rate_eur").cast(EXACT_RATE)
            ),
            2,
        )
        .cast("double")
        .alias("labor_cost_eur"),
        F.sum(F.when(F.col("emp.hourly_rate_eur").isNull(), F.col("ts.hours"))).alias(
            "unrated_hours"
        ),
    )


def revenue_by_project_month(invoices: DataFrame) -> DataFrame:
    """Invoiced revenue, credit notes and net revenue (EUR) per `(project_id, year_month)`."""
    return invoices.groupBy("project_id", _year_month("issued_date").alias("year_month")).agg(
        F.sum(F.when(~F.col("is_credit_note"), F.col("amount_eur"))).alias("invoiced_revenue_eur"),
        F.sum(F.when(F.col("is_credit_note"), F.col("amount_eur"))).alias("credit_notes_eur"),
    )


def build(
    timesheets: DataFrame, scd2: DataFrame, invoices: DataFrame, projects: DataFrame
) -> DataFrame:
    """Combine labor and revenue on the project-month grain and derive the margin metrics."""
    labor = labor_by_project_month(timesheets, scd2)
    revenue = revenue_by_project_month(invoices)
    budgets = projects.select("project_id", "client_id", "budget_eur")

    zero = F.lit(0.0)
    combined = (
        labor.join(revenue, list(GRAIN), "full_outer")
        .join(budgets, "project_id", "left")
        .withColumn("invoiced_revenue_eur", F.coalesce("invoiced_revenue_eur", zero))
        .withColumn("credit_notes_eur", F.coalesce("credit_notes_eur", zero))
        .withColumn("billable_hours", F.coalesce("billable_hours", zero))
        .withColumn("labor_cost_eur", F.coalesce("labor_cost_eur", zero))
        .withColumn("unrated_hours", F.coalesce("unrated_hours", zero))
        .withColumn("net_revenue_eur", F.col("invoiced_revenue_eur") + F.col("credit_notes_eur"))
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn(
            "gross_margin_pct",
            F.when(
                F.col("net_revenue_eur") > 0,
                F.round(F.col("gross_margin_eur") / F.col("net_revenue_eur") * 100, 2),
            ),
        )
    )
    to_date = (
        Window.partitionBy("project_id")
        .orderBy("year_month")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    combined = combined.withColumn(
        "labor_cost_to_date_eur", F.sum("labor_cost_eur").over(to_date)
    ).withColumn(
        "budget_utilization_pct",
        _safe_pct(F.col("labor_cost_to_date_eur"), F.coalesce(F.col("budget_eur"), zero)),
    )
    money = (
        "invoiced_revenue_eur",
        "credit_notes_eur",
        "net_revenue_eur",
        "labor_cost_eur",
        "gross_margin_eur",
        "labor_cost_to_date_eur",
    )
    for c in money:
        combined = combined.withColumn(c, F.round(c, 2))
    return combined.select(*OUTPUT_COLUMNS)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Rebuild `gold/gold_project_profitability` as of `batch_date` (full overwrite)."""
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual_{uuid.uuid4().hex[:8]}"

    def silver(table: str) -> DataFrame:
        return spark.read.format("delta").load(join_path(lakehouse, "silver", table))

    as_of = F.to_date(F.lit(batch_date))
    timesheets = silver("silver_timesheets").filter(F.col("work_date") <= as_of)
    invoices = silver("silver_invoices").filter(F.col("issued_date") <= as_of)
    result = build(
        timesheets, silver("silver_employees_scd2"), invoices, silver("silver_projects")
    ).select(
        *OUTPUT_COLUMNS,
        as_of.alias("_as_of_date"),
        F.lit(run_id).alias("_run_id"),
        F.current_timestamp().alias("_gold_updated_at"),
    )
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(join_path(lakehouse, "gold", TABLE_NAME))
    )
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
