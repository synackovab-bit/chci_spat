"""Single-SparkSession backfill for days 15–200 (2026-01-15 through 2026-07-19).

Runs Bronze daily ingestion for the date range, rebuilds `silver_clients`,
`silver_projects`, and `silver_employees_scd2` once as of `--end-date`, then runs
the remaining daily Silver transforms day-by-day (so `silver_fx_rates_daily` advances
in order before invoices/expenses), and finally rebuilds all 5 Gold marts and runs the
Gold DQ gate as of `--end-date`.

SCD2 safety note (verified against `transform_employees_scd2.py` & `transform_timesheets.py`):
`transform_timesheets.evaluate` joins `work_date` on half-open `[valid_from, valid_to)`.
Because future employee snapshots (`> D`) only close an existing open interval at
`valid_to = future_valid_from > D`, any timesheet with `work_date <= D` matches the
identical employee version whether SCD2 is built as of `D` or as of `2026-07-19`.

Usage from Git Bash (inside `spark-master`):
  MSYS_NO_PATHCONV=1 docker compose exec -T spark-master \
    python3 /opt/workspace/scripts/backfill_186_days.py
"""

from __future__ import annotations

import argparse
import os
import time
from datetime import date, timedelta

from dq.bronze_gate import run_bronze_gate
from dq.gold_gate import run_gold_gate
from dq.silver_gate import run_silver_gate
from spark_jobs.bronze import (
    ingest_clients,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_enps_analytics,
    build_project_profitability,
)
from spark_jobs.silver import (
    transform_clients,
    transform_crm_events,
    transform_employees_scd2,
    transform_fx_rates,
    transform_invoices_expenses,
    transform_reference,
    transform_surveys,
    transform_timesheets,
)

DEFAULT_START_DATE = "2026-01-15"
DEFAULT_END_DATE = "2026-07-19"


def _iter_dates(start: date, end: date) -> list[str]:
    days = (end - start).days + 1
    return [(start + timedelta(days=i)).isoformat() for i in range(days)]


def run_backfill(
    *,
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    with_daily_gates: bool = False,
    with_churn: bool = False,
) -> None:
    """Execute Bronze -> Silver -> Gold backfill across `[start_date, end_date]`."""
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)
    if start > end:
        raise ValueError(f"start-date ({start_date}) must be <= end-date ({end_date})")

    # Keep directories created during backfill writable across Spark (185) and Airflow (50000).
    os.umask(0)

    dates = _iter_dates(start, end)
    end_ds = end.isoformat()
    end_rid = f"backfill_{end_ds}"
    t_all = time.time()
    spark = get_spark_session("backfill-186-days")

    try:
        print(f"=== Stage 1/4: Bronze ingestion ({dates[0]} -> {dates[-1]}, {len(dates)} days) ===")
        ingest_clients.ingest_clients(
            spark, end_ds, landing_root=landing_root, lakehouse_root=lakehouse_root
        )
        ingest_reference.run(
            spark, end_ds, landing_root=landing_root, lakehouse_root=lakehouse_root
        )

        for idx, ds in enumerate(dates, start=1):
            t0 = time.time()
            ingest_hr.run(spark, ds, landing_root=landing_root, lakehouse_root=lakehouse_root)
            ingest_finance.run(spark, ds, landing_root=landing_root, lakehouse_root=lakehouse_root)
            ingest_crm_surveys.run(
                spark, ds, landing_root=landing_root, lakehouse_root=lakehouse_root
            )
            if with_daily_gates:
                run_bronze_gate(spark, ds, lakehouse_root=lakehouse_root, run_id=f"backfill_{ds}")
            print(
                f"[bronze {idx}/{len(dates)}] {ds} done in {time.time() - t0:.1f}s",
                flush=True,
            )

        run_bronze_gate(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)

        print(f"=== Stage 2/4: Silver dimensions & SCD2 as of {end_ds} ===", flush=True)
        transform_clients.transform_clients(
            spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid
        )
        transform_reference.run(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)
        transform_employees_scd2.run(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)

        print(f"=== Stage 3/4: Silver daily transforms ({dates[0]} -> {dates[-1]}) ===", flush=True)
        for idx, ds in enumerate(dates, start=1):
            rid = f"backfill_{ds}"
            t0 = time.time()
            transform_fx_rates.run(spark, ds, lakehouse_root=lakehouse_root, run_id=rid)
            transform_timesheets.run(spark, ds, lakehouse_root=lakehouse_root, run_id=rid)
            transform_invoices_expenses.run(spark, ds, lakehouse_root=lakehouse_root, run_id=rid)
            transform_crm_events.run(spark, ds, lakehouse_root=lakehouse_root, run_id=rid)
            transform_surveys.run(spark, ds, lakehouse_root=lakehouse_root, run_id=rid)
            if with_daily_gates:
                run_silver_gate(spark, ds, lakehouse_root=lakehouse_root, run_id=rid)
            print(
                f"[silver {idx}/{len(dates)}] {ds} done in {time.time() - t0:.1f}s",
                flush=True,
            )

        run_silver_gate(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)

        print(f"=== Stage 4/4: Gold marts & Gold DQ gate as of {end_ds} ===", flush=True)
        build_project_profitability.run(
            spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid
        )
        build_department_finance.run(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)
        build_client_engagement.run(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)
        build_hr_enps_analytics.run(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)
        build_employee_churn_features.run(
            spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid
        )
        run_gold_gate(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)

        if with_churn:
            from spark_jobs.gold import train_churn_model

            train_churn_model.run(spark, end_ds, lakehouse_root=lakehouse_root, run_id=end_rid)

        print(f"Backfill {start_date} -> {end_date} completed in {time.time() - t_all:.1f}s")
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run single-SparkSession Bronze/Silver/Gold backfill."
    )
    parser.add_argument("--start-date", default=DEFAULT_START_DATE, help="First date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=DEFAULT_END_DATE, help="Last date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override landing root path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override lakehouse root path.")
    parser.add_argument(
        "--with-daily-gates",
        action="store_true",
        help="Also run Bronze and Silver DQ gates on every day (by default only on --end-date).",
    )
    parser.add_argument(
        "--with-churn",
        action="store_true",
        help="Also run `train_churn_model` on --end-date (requires scikit-learn in Spark image).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_backfill(
        start_date=args.start_date,
        end_date=args.end_date,
        landing_root=args.landing_root,
        lakehouse_root=args.lakehouse_root,
        with_daily_gates=args.with_daily_gates,
        with_churn=args.with_churn,
    )
