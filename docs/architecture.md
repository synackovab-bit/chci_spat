# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

One Airflow run per logical date (`{{ ds }}`) moves the day's landing files through three Delta layers.
Each layer ends in a DQ gate that writes its results to `dq_audit_results` and stops the run on an `ERROR`
check. The dashboard reads only Gold and the DQ audit table.

```mermaid
flowchart LR
    subgraph LZ["Landing zone (data/landing, R2 download)"]
        L_REF["clients.csv, projects.csv,<br/>survey_questions.json (full)"]
        L_DAY["date=YYYY-MM-DD/ daily:<br/>employees, timesheets, fx_rates (weekdays),<br/>invoices, expenses, crm_events, employee_surveys"]
    end

    subgraph AF["Airflow DAG medallion_daily_pipeline (@daily, max_active_runs=1)"]
        direction LR
        SENSE["sense_landing_files"]
        subgraph BR["bronze_ingest (5 spark-submit jobs)"]
            B_FULL[("bronze: clients, projects,<br/>survey_questions<br/>full overwrite")]
            B_DAY[("bronze: employees, timesheets,<br/>fx_rates, invoices, expenses,<br/>crm_events, employee_surveys<br/>partition _batch_date")]
        end
        GB{"dq_bronze_gate"}
        subgraph SV["silver_transform"]
            S_DIM[("silver_clients, silver_projects,<br/>silver_employees_scd2 (SCD2),<br/>silver_fx_rates_daily (spine + LOCF)")]
            S_FACT[("silver_timesheets, silver_invoices,<br/>silver_expenses, silver_crm_events,<br/>silver_survey_responses / _answers")]
            S_Q[("silver_quarantine/*<br/>rows + dq_reasons")]
        end
        GS{"dq_silver_gate"}
        subgraph GD["gold_marts (5 in parallel, as-of rebuild)"]
            G1[("gold_project_profitability")]
            G2[("gold_department_finance")]
            G3[("gold_client_engagement")]
            G4[("gold_hr_enps_analytics")]
            G5[("gold_employee_churn_features")]
        end
        GG{"dq_gold_gate"}
        REF["refresh_reporting_layer"]
    end

    AUDIT[("dq/dq_audit_results<br/>partition batch_date")]

    subgraph RP["Reporting (Streamlit :8501 + DuckDB delta_scan)"]
        V0["Overview"]
        V1["Finance & Profitability"]
        V2["HR, Attrition & eNPS"]
        V3["CRM Engagement"]
        V4["Pipeline & DQ Health"]
        V5["Churn model (bonus)"]
    end

    L_REF --> SENSE
    L_DAY --> SENSE
    SENSE --> BR
    BR --> GB --> SV
    S_DIM --> S_FACT
    S_FACT -. "failed rules" .-> S_Q
    SV --> GS --> GD
    GD --> GG --> REF --> RP
    GB -. results .-> AUDIT
    GS -. results .-> AUDIT
    GG -. results .-> AUDIT
    G1 --> V1
    G2 --> V1
    G4 --> V2
    G3 --> V3
    AUDIT --> V4
    G5 --> V5
```

**Silver dependencies inside `silver_transform`:** `clients → projects`, `clients → crm_events` (the
broadcast join, section 5), `employees_scd2 → timesheets` (point-in-time checks), and
`fx_rates + projects → invoices / expenses` (EUR conversion, orphan check). The other tasks run in parallel.

**What each Gold mart reads** (all filtered to business dates `<= batch_date`, section 2):

| Gold mart | Grain | Silver inputs |
| :--- | :--- | :--- |
| `gold_project_profitability` | project × month | timesheets, employees_scd2 (rate on `work_date`), invoices, projects |
| `gold_department_finance` | department × category × month | expenses, timesheets, employees_scd2 |
| `gold_client_engagement` | client × tier × event type × day | crm_events |
| `gold_hr_enps_analytics` | department × seniority × work mode × survey wave | survey_responses, survey_answers, employees_scd2 |
| `gold_employee_churn_features` | employee (snapshot 2026-01-17) | employees_scd2 (version valid on the snapshot), timesheets, survey_responses / answers |

---

## 2. Storage Format & Partitioning Strategy

All tables are Delta Lake under `LAKEHOUSE_ROOT` (`./lakehouse` locally, `/opt/workspace/lakehouse` in
Docker, or an `s3a://` URI). Paths are built with `common/spark_session.join_path`, so the same code runs on
local disk and on MinIO/S3. Every write is keyed on the Airflow logical date (`--batch-date {{ ds }}`), so
re-running a date gives the same result and the 200-day backfill can be repeated safely.

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | Delta overwrite with `replaceWhere _batch_date = '<date>'` (`common/bronze_io.write_daily`); a missing source file is skipped, never written as an empty frame |
| **Silver (daily facts)**: `silver_timesheets`, `silver_invoices`, `silver_expenses`, `silver_fx_rates_daily`, `silver_crm_events`, `silver_survey_responses`, `silver_survey_answers` | `lakehouse/silver/<table>` | `_batch_date` | Only that day's Bronze partition is read and the day is replaced with `replaceWhere _batch_date = '<date>'` (`write_daily`); other days are untouched. A day with no Bronze rows (e.g. survey days outside a wave) is skipped, so a re-run can never blank an existing day. FX is the exception on the read side: it reads all Bronze history up to the date for LOCF, but still writes only the `batch_date` rows. |
| **Silver (rebuilt dimensions)**: `silver_clients`, `silver_projects`, `silver_employees_scd2` | `lakehouse/silver/<table>` | None | Full overwrite (`mode("overwrite")` + `overwriteSchema`). `clients` / `projects` are full snapshots in Bronze. SCD2 is rebuilt from all Bronze snapshots with `_batch_date <= batch_date` (section 3), so it is deterministic for a date, and a backfill run in date order reproduces each day's history. |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Same day-level replacement as the Silver table it belongs to (`write_daily`; `clients` uses the equivalent Delta delete of `_batch_date` + append). Rows keep the Bronze columns plus a `dq_reasons` array. |
| **Gold** (5 marts) | `lakehouse/gold/<table>` | None | **As-of rebuild:** each run reads Silver rows whose business date is `<= batch_date` (`work_date`, `issued_date`, `expense_date`, `event_date`, …) and fully overwrites the mart (`mode("overwrite")` + `overwriteSchema`). Every row carries `_as_of_date`, `_run_id`, `_gold_updated_at`. Re-running a date gives the identical table; running the holdout days in order just extends it. |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

**Partition key: `_batch_date`, not the business date.** Bronze and Silver daily tables are partitioned by
the load date so a run touches exactly one partition and the `replaceWhere` predicate matches the
orchestration unit 1:1. `write_daily` rejects rows whose `_batch_date` differs from the run date, so a bug
can't write into another day. Late or back-dated business dates (e.g. an invoice issued on an earlier day)
stay in the partition of the day they arrived. Gold filters on the business date, so they still land
in the right month.

**Why Gold is rebuilt as of the date and not partitioned.**
- Several Gold metrics are cumulative or need full history: `labor_cost_to_date_eur` and budget burn in
  `gold_project_profitability` (window over all months of a project), month-level headcount and utilization
  in `gold_department_finance`, wave-level eNPS, and the point-in-time churn snapshot. A daily
  `replaceWhere` would have to recompute earlier months anyway when a late Silver row arrives.
- The marts are small: `gold_project_profitability` has 800 rows for days 1–14 and about one row per
  project and month after 200 days. A full rebuild takes seconds, and partitioning by month would only
  create many tiny files.
- DuckDB in the dashboard reads each mart with one `delta_scan`. Partition pruning would not help it.
- Because the input is filtered to `<= batch_date`, a past date can be re-run to reproduce what the mart
  looked like on that day (backfill and the idempotency re-run).

**Concurrency.** Gold and SCD2 overwrites read the whole Silver history. So the DAG runs backfill dates in
order (`max_active_runs=1` in `dags/medallion_daily_dag.py`), and two runs never overwrite the same table at the same time.

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

Job: `spark_jobs/silver/transform_employees_scd2.py` → `lakehouse/silver/silver_employees_scd2`.

- **Interval Convention:** Half-open `[valid_from, valid_to)`. `valid_to` of a version equals `valid_from` of the next version of the same employee, so intervals are contiguous with no gaps and no overlaps.
- **Open-End Sentinel:** `valid_to = 9999-12-31` and `is_current = true` for the latest version (no `NULL` end dates, so range predicates need no `COALESCE`).
- **Tracked attributes:** `department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, `churn_type`. A SHA-256 `record_hash` over these columns (NULL encoded as `<NULL>`) is compared with the previous daily snapshot of the same `emp_id` (`lag` over `snapshot_date`). Profiling of the 200 dev days showed no other attribute (`seniority_level`, `work_mode`, `manager_id`, …) ever changes, so nothing is lost by tracking only these.
- **Collapsing unchanged snapshots:** only snapshots where the hash differs from the previous day start a new version; unchanged days are folded into the open version. `last_seen_date` records the last snapshot that confirmed the version; `version_number` counts versions per employee. 200 days × 1,200 employees (240,000 snapshot rows) collapse to 1,399 versions (max 3 per employee).
- **Effective date:** `snapshot_date` (falls back to `_batch_date`). The first version starts at the employee's first snapshot (2026-01-01), not `hire_date`, because history before the first snapshot is unknown.
- **Load strategy:** the table is rebuilt from all Bronze snapshots with `_batch_date <= batch_date` and overwritten. This is deterministic, so re-running a date gives an identical table, and a backfill in date order reproduces the state as of each day. Run backfills sequentially (`max_active_runs=1`). Data size is small (≈1,200 rows per day), so a full rebuild costs seconds.
- **Hard DQ checks (ERROR):** non-null `emp_id` / `valid_from`, unique `(emp_id, valid_from)`, no overlap or gap between consecutive versions, exactly one `is_current` per employee, every employee in the latest snapshot present.
- **Point-in-Time Join Condition:**
  ```sql
  ts.emp_id = emp.emp_id
  AND ts.work_date >= emp.valid_from
  AND ts.work_date <  emp.valid_to
  ```

---

## 3b. Finance Silver Design (`silver_fx_rates_daily`, `silver_invoices`, `silver_expenses`)

Jobs: `spark_jobs/silver/transform_fx_rates.py`, then `spark_jobs/silver/transform_invoices_expenses.py`
(same `batch_date`; invoices also need `silver_projects`). All three tables are partitioned by
`_batch_date` and written with `bronze_io.write_daily` (`replaceWhere`), so a re-run replaces only that day.

**FX calendar spine + LOCF.** `fx_rates` arrive on weekdays only, but invoices and expenses are booked
every day.
- The job reads all Bronze FX rows up to `batch_date` and builds a spine from the first `rate_date` to
  `batch_date` (`F.sequence` + `explode`), cross-joined with the 6 pairs.
- It left-joins the observed rates and forward-fills with
  `F.last("rate", ignorenulls=True).over(Window.partitionBy(pair).orderBy(rate_date).rowsBetween(unboundedPreceding, 0))`.
- Reading history is what lets a weekend batch, which has no Bronze file, take Friday's rate.
- Only the `batch_date` row per pair is written. `is_filled` marks carried-forward rates and
  `source_rate_date` the business day they come from.
- Bronze duplicates per (date, pair) prefer a non-NULL rate, then the latest `_ingested_at`.

**FX conversion.** `amount_eur = round(amount × rate, 2)` using the `silver_fx_rates_daily` row with
`currency_to = 'EUR'` on the document date (`issued_date` for invoices, `expense_date` for expenses).
EUR rows use rate `1.0` (`fx_rate_to_eur`). A missing rate leaves `amount_eur` NULL, and the ERROR
check `zero_null_amount_eur` then fails the task.

**Invoices.**
- **Dates.** `issued_at` / `paid_at` are parsed by pattern: `^\d{4}-\d{2}-\d{2}$` → `yyyy-MM-dd`,
  `^\d{2}\.\d{2}\.\d{4}$` → `dd.MM.yyyy`. The format is never guessed, because 2,707 European dates
  have day ≤ 12. The raw strings are kept next to `issued_date` / `paid_date`.
- **Unpaid.** `paid_at = NULL` is a valid unpaid invoice (`is_paid = false`).
- **Credit notes.** Negative amounts are valid credit notes (`is_credit_note = amount < 0`).
  `amount_eur` and `net_amount_eur` keep the sign, so `SUM(net_amount_eur)` is net revenue.
- **Orphans.** Project ids missing from `silver_projects` (found with a `left_anti` join, falling back
  to `bronze/projects` if Silver is absent) are quarantined as `orphan_project_id`.

**Expenses.** Dedup by `exp_id` (section 4). `expense_date` is cast to `DATE`, and the 7 categories
are kept as delivered (an unknown category is quarantined).

---

## 4. Near-Duplicate Tie-Breaker Policy

Every table removes duplicates with `row_number()` over a window partitioned by the business key and
keeps row 1. The ordering uses only column values, never the position of a row in its file, so re-running
a `batch_date` keeps the same copy. Deduplication runs within one `_batch_date` and before quarantine.

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | `Window.partitionBy("ts_id").orderBy(hours ASC NULLS LAST, project_id ASC NULLS LAST, _ingested_at DESC)`, keep `row_number = 1`, within one `_batch_date` | Profiling (200 days): duplicates never cross daily files, copies differ only in `hours`, and in all 23,057 near-duplicate groups the original (first row in the file) has the lowest `hours`. The rule is a pure function of row values, so it is identical across re-runs. Dedup runs before quarantine; `_duplicate_count` keeps the number of raw copies. |
| `expenses` | `exp_id` | `Window.partitionBy("exp_id").orderBy(amount ASC NULLS LAST, _ingested_at DESC, department, category, currency)`, keep `row_number = 1`, within one `_batch_date` | Profiling (200 days, `docs/FINANCE_PROFILING.md`): 9,003 duplicated ids, never across daily files; 4,383 are exact repeats and 4,620 differ only in `amount`. In all 4,620 near-duplicate groups the original (first row in the file) has the lowest `amount` and never the highest, so the rule reproduces "keep the first copy" from Bronze columns only (Bronze keeps no row order). Pure function of row values, so identical across re-runs. Dropped copies are counted in `_duplicate_count`, not quarantined. |
| `employee_surveys` | `survey_id` | `Window.partitionBy("survey_id").orderBy(submitted_at ASC NULLS LAST, _ingested_at DESC, enps_score ASC NULLS LAST, overall_comment ASC NULLS LAST)`, keep `row_number = 1`, within one `_batch_date` | Profiling (200 days): 105 duplicated ids, never across daily files, and every copy is identical to its original, so the kept content does not depend on the rule. The ordering (earliest submission first) is a safeguard in case later data contains copies that differ. `_duplicate_count` keeps the number of raw copies. |
| `crm_events` | `event_id` | `_ingested_at DESC, timestamp DESC NULLS LAST, client_id ASC, event_type ASC, payload ASC` | Deterministically selects the latest ingested copy across re-runs. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows (`19,151` of `42,507` events in Days 1–14), causing severe skew during distributed shuffle joins against `silver_clients`.

- **Implementation (`spark_jobs/silver/transform_crm_events.py`):**
  - **Optimized (`--skew-strategy broadcast`, default):** Broadcasts the small `silver_clients` dimension (~300 rows) via `F.broadcast(dim_df)`, eliminating the shuffle of `crm_events` on `client_id` altogether.
  - **Alternative distributed mitigation (`--skew-strategy salted`):** Salts `client_id` with `pmod(monotonically_increasing_id(), 16)` on `crm_events` and explodes `silver_clients` across `0..15` (`SALT_BUCKETS = 16`), splitting `VIP_CORP_001` evenly across 16 join partitions when dimension broadcast is not feasible.
  - **Baseline for comparison (`--skew-strategy baseline`):** Sets `spark.sql.autoBroadcastJoinThreshold = -1`, disables AQE (`spark.sql.adaptive.enabled = false`, `spark.sql.adaptive.skewJoin.enabled = false`), and forces a Sort-Merge Join (`hint("merge")`).

**Measurement (2026-12-17).** Both strategies ran on the Docker cluster (1 worker, 2 cores,
`spark.sql.shuffle.partitions = 8`) for days 1–14 (42,507 events), one Spark application each, on a
separate copy of the inputs (`lakehouse/_skew_eval`): `crm-skew-baseline` (`app-20261217123221-0028`) and
`crm-skew-broadcast` (`app-20261217123702-0030`) in the History Server. Metrics come from its REST API
(`/stages/<id>/<attempt>/taskSummary`) for the stage that performs the join each day: the sort-merge join
stage in the baseline, and the stage that reads the deduplicated events and broadcast-joins them in the
optimized run. The table shows the median over the 14 daily stages.

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (`broadcast`) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (`autoBroadcastJoinThreshold=-1`, AQE off) | Broadcast Hash Join (`F.broadcast(silver_clients)`) |
| **Stage Duration** (join stage, median day) | 736 ms (12.5 s over 14 days) | 217 ms (3.8 s over 14 days) |
| **Max Task Duration vs. Median** | 200 ms vs. 145 ms; the max task holds **1,607 records vs. 246** (6.5×) | 97 ms vs. 33 ms (per-task startup cost); 412 records vs. 382 (1.08×) |
| **Max Shuffle Read Size per Task** | **221.6 KB vs. 34.9 KB median (6.3×)**: the `VIP_CORP_001` partition | 25.0 KB vs. 23.3 KB (1.07×); events are shuffled only by `event_id` for the dedup |
| **Spill (Memory / Disk)** | 0 B / 0 B | 0 B / 0 B |
| **Shuffle stages per day** | 4 (dedup + both join sides + sort) | 1 (dedup only) |

**Reading the numbers.** In the baseline, the sort-merge join hash-partitions the events by `client_id`, so
all `VIP_CORP_001` events (45 % of the day) land in one of the 8 tasks. That task reads 6.3× the median
shuffle data and does 6.5× the work. With the broadcast, `silver_clients` (300 rows) is copied to every
executor and the events are never shuffled by `client_id`, so the tasks stay balanced (1.08×), three
shuffle stages per day disappear, and the join stage is 3.4× faster even though this run shared the
cluster with another job. At ~3,000 events per day the absolute times are small and dominated by task
startup, and nothing spills. The skew shows in the per-task records and bytes, and at production volume
the VIP task's time would grow with that 6.5× share. The whole-application times (275 s vs. 539 s) are
not comparable: the broadcast run shared the 2 cores with Silver jobs for other dates.

### Spark UI Screenshots

Day 2026-01-14 in the History Server (`http://localhost:18080`), stage page → *Summary Metrics for
Completed Tasks*:

- **Baseline (Skewed):** `docs/evidence/crm_skew_baseline_stage.png`, stage 1482 of
  `app-20261217123221-0028` (median 263 / max 1,675 records per task)
- **Optimized:** `docs/evidence/crm_skew_optimized_stage.png`, stage 1706 of
  `app-20261217123702-0030` (median 405 / max 426 records per task)

---

## 6. Data Quality & Quarantine Architecture

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Bronze | All 10 tables | `table_exists` | `ERROR` | Delta table exists; `employee_surveys` may be missing (wave days only) and `fx_rates` on weekends | Fail task |
| Bronze | All 10 tables | `expected_schema` | `ERROR` | Raw columns plus `_batch_date`, `_ingested_at`, `_source_file` present | Fail task |
| Bronze | Daily tables (7) | `non_empty_partition` | `ERROR` | The `_batch_date` partition has rows; `fx_rates` may be empty on weekends, `employee_surveys` is not checked (wave days only) | Fail task |
| Bronze | All 10 tables | `valid__batch_date`, `not_null__ingested_at`, `not_null__source_file` | `ERROR` | Every row of the partition carries the run's `_batch_date` and non-NULL ingestion metadata | Fail task |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (Reference sample) | Fail task |
| Silver | `silver_employees_scd2` | `not_null_emp_id`, `not_null_valid_from` | `ERROR` | Keys are never NULL | Fail task |
| Silver | `silver_employees_scd2` | `unique_emp_id_valid_from` | `ERROR` | `(emp_id, valid_from)` unique | Fail task |
| Silver | `silver_employees_scd2` | `scd2_no_overlap_no_gap` | `ERROR` | `valid_from < valid_to` and `valid_to` = next `valid_from` | Fail task |
| Silver | `silver_employees_scd2` | `scd2_one_current_per_emp` | `ERROR` | Exactly one `is_current = true` per `emp_id` | Fail task |
| Silver | `silver_employees_scd2` | `scd2_covers_latest_snapshot` | `ERROR` | Every `emp_id` of the latest Bronze snapshot has a version | Fail task |
| Silver | `silver_timesheets` | `not_null_ts_id`, `unique_ts_id` | `ERROR` | Valid rows have a unique, non-NULL `ts_id` | Fail task |
| Silver | `silver_timesheets` | `row_reconciliation` | `ERROR` | valid + quarantined = distinct `ts_id` in Bronze for the batch (no silent loss) | Fail task |
| Silver | `silver_timesheets` | `quarantine_ratio` | `WARN` | Quarantined / (valid + quarantined) > 8% | Log, continue |
| Silver | `silver_timesheets` | `duplicate_rate` | `WARN` | Duplicate rows removed / Bronze rows > 10% | Log, continue |
| Silver | `silver_timesheets` | `quarantine_<reason>` (7 checks) | `WARN` | Count per reason > 0: `missing_ts_id`, `missing_project_id`, `missing_hours`, `hours_non_positive`, `hours_over_24`, `unknown_employee`, `work_after_termination` (zombie timesheets, point-in-time against SCD2) | Row to `silver_quarantine/timesheets` with `dq_reasons`, continue |
| Silver | `silver_fx_rates_daily` | `non_empty_partition`, `not_null_rate` | `ERROR` | Every calendar day has rows (weekends filled by LOCF), no NULL rate | Fail task |
| Silver | `silver_fx_rates_daily` | `rate_positive`, `unique_rate_date_pair`, `all_pairs_present` | `ERROR` | `rate > 0`; one row per `(rate_date, currency_from, currency_to)`; all pairs seen in Bronze present | Fail task |
| Silver | `silver_fx_rates_daily` | `stale_rate` | `WARN` | Rate carried forward > 4 days (Fri → Mon is 3; a 1-day holiday next to a weekend is 4) | Log, continue |
| Silver | `silver_invoices`, `silver_expenses` | `not_null_<id>`, `unique_<id>` | `ERROR` | Valid rows have a unique, non-NULL `inv_id` / `exp_id` | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `zero_null_amount_eur` | `ERROR` | No valid row without an EUR amount after FX conversion | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `row_reconciliation` | `ERROR` | valid + quarantined = distinct ids in Bronze for the batch | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `quarantine_ratio` | `WARN` | Quarantined / (valid + quarantined) > 8% (orphan rate on dev data is ~1%) | Log, continue |
| Silver | `silver_invoices`, `silver_expenses` | `duplicate_rate` | `WARN` | Duplicate rows removed / Bronze rows > 10% (expenses average ~9% on dev data, so some days warn) | Log, continue |
| Silver | `silver_invoices` | `quarantine_<reason>` (9 checks) | `WARN` | `missing_inv_id`, `missing_client_id`, `missing_project_id`, `orphan_project_id`, `missing_amount`, `unknown_currency`, `unparsable_issued_at`, `unparsable_paid_at`, `paid_before_issued` | Row to `silver_quarantine/invoices` with `dq_reasons`, continue |
| Silver | `silver_expenses` | `quarantine_<reason>` (7 checks) | `WARN` | `missing_exp_id`, `missing_department`, `unknown_category`, `missing_amount`, `amount_non_positive`, `unknown_currency`, `unparsable_expense_date` | Row to `silver_quarantine/expenses` with `dq_reasons`, continue |
| Silver | `silver_projects` | `not_null_project_id`, `unique_project_id`, `row_reconciliation` | `ERROR` | Unique non-NULL key; valid + quarantined + duplicates removed = Bronze rows | Fail task |
| Silver | `silver_projects` | `quarantine_ratio` + `quarantine_<reason>` (5 checks) | `WARN` | Ratio > 1%; reasons `missing_project_id`, `missing_client_id`, `invalid_status`, `invalid_budget` (NULL or <= 0), `unknown_client` (not in `silver_clients`) | Row to `silver_quarantine/projects` with `dq_reasons`, continue |
| Silver | `silver_survey_responses` | `not_null_survey_id`, `unique_survey_id` | `ERROR` | Valid rows have a unique, non-NULL `survey_id` | Fail task |
| Silver | `silver_survey_answers` | `unique_survey_question` | `ERROR` | `(survey_id, question_id)` unique | Fail task |
| Silver | `silver_survey_responses`, `silver_survey_answers` | `row_reconciliation` | `ERROR` | valid + quarantined = distinct `survey_id` in Bronze / exploded answers of the valid responses | Fail task |
| Silver | `silver_survey_responses` | `duplicate_rate` | `WARN` | Duplicate rows removed / Bronze rows > 10% | Log, continue |
| Silver | `silver_survey_responses` | `quarantine_<reason>` (2 checks) | `WARN` | `missing_survey_id`, `missing_emp_id` | Row to `silver_quarantine/survey_responses` with `dq_reasons`, continue |
| Silver | `silver_survey_answers` | `quarantine_ratio` | `WARN` | Quarantined / (valid + quarantined) > 8% | Log, continue |
| Silver | `silver_survey_answers` | `missing_written_comment_rate` | `WARN` | Blank or NULL `written_answer` > 10% (rows are kept with `has_written_comment = false`) | Log, continue |
| Silver | `silver_survey_answers` | `quarantine_<reason>` (3 checks) | `WARN` | `unknown_question_id`, `missing_numeric_score`, `score_out_of_range` (outside `[scale_min, scale_max]`) | Row to `silver_quarantine/survey_answers` with `dq_reasons`, continue |
| Gold | All 5 Gold marts | `table_exists` | `ERROR` | Delta table exists (`gold_employee_churn_features` required from `2026-01-17` onward) | Fail task |
| Gold | All 5 Gold marts | `expected_schema`, `not_null_<grain>`, `unique_<grain>` | `ERROR` | Contract columns + Gold metadata present; grain columns non-NULL and unique | Fail task |
| Gold | `gold_hr_enps_analytics` | `range_enps_score`, `range_voluntary_attrition_rate`, `range_involuntary_attrition_rate` | `ERROR` | Non-NULL `enps_score` in `[-100, 100]`; non-NULL attrition rates in `[0, 100]` | Fail task |
| Gold | `gold_employee_churn_features` | `positive_compa_ratio`, `binary_churned_within_quarter` | `ERROR` | `compa_ratio > 0` and non-NULL; `churned_within_quarter` in `{0, 1}` | Fail task |
| Gold | `gold_client_engagement` | `reconcile_event_count_with_silver_crm_events` | `ERROR` | $\sum \text{event\_count} = \text{count}(\text{silver\_crm\_events} \le \text{batch\_date})$ | Fail task |
| Gold | `gold_department_finance` | `reconcile_expense_count_with_silver_expenses` | `ERROR` | $\sum \text{expense\_count} = \text{count}(\text{silver\_expenses} \le \text{batch\_date})$ | Fail task |
| Gold | `gold_department_finance` | `billable_utilization_above_100` | `WARN` | `billable_utilization_pct > 100` | Log, continue |
| Gold | `gold_project_profitability` | `gross_margin_pct_below_minus_100` | `WARN` | `gross_margin_pct < -100` | Log, continue |

---

## 7. Orchestration & Reporting Layer Design

### Orchestration (`dags/medallion_daily_dag.py`)

- **Schedule:** DAG `medallion_daily_pipeline`, `@daily` from `2026-01-01`, `catchup=False`,
  `max_active_runs=1`. Every job receives the logical date as `--batch-date "{{ ds }}"`, and Silver,
  Gold and the gates also get `--run-id "{{ run_id }}"`, which ends up in `dq_audit_results` and
  `_run_id`. No job reads the wall clock, so a backfill of a past date gives the same result as the
  original run (procedure in `runbook.md`). Runs go in date order, one at a time: SCD2 and Gold read the
  whole Silver history (section 2).
- **Task graph:** `sense_landing_files >> bronze_ingest >> dq_bronze_gate >> silver_transform >>
  dq_silver_gate >> gold_marts >> dq_gold_gate >> refresh_reporting_layer`. Inside the task groups, jobs
  run in parallel except for the Silver dependencies in section 1.
- **Execution:** each task is a `BashOperator` running `spark-submit` against `spark://spark-master:7077`.
  The job code is mounted at `/opt/workspace` and nothing is baked into the Airflow image. `umask 000`
  keeps folders created by the Airflow driver (uid 50000) writable by the Spark workers (uid 185).
- **Landing sensor:** `sense_landing_files` fails fast if a required file for the date is missing. It
  checks the 3 full files, the 5 daily files, and `fx_rates` on weekdays only, since FX has no weekend
  files and Silver fills those days with LOCF. Surveys are optional because they only arrive on wave days.
- **Retries and timeouts:** `retries=2`, `retry_delay=2 min`, `execution_timeout=30 min`,
  `depends_on_past=False`. A retry is safe because every write is idempotent (section 2). An
  `on_failure_callback` logs `dag_id`, `task_id`, logical date, `run_id` and the exception.
- **Gates:** `dq/bronze_gate.py`, `dq/silver_gate.py` and `dq/gold_gate.py` run the layer's checks, write
  each result to `dq_audit_results` (delete + append per `(batch_date, layer, table_name)`), and raise
  `DQGateFailedError` on any `ERROR` check. The task fails, so later layers do not run for that date.
  `WARN` checks are only recorded.
- **Gold refresh:** the five Gold jobs run in parallel after `dq_silver_gate`. Each one rebuilds its
  mart as of `batch_date` and overwrites it (section 2). `dq_gold_gate` (`dq/gold_gate.py`) then
  checks, as ERROR: the column contract plus the Gold metadata columns; the grain is never NULL and is
  unique; value ranges (eNPS within ±100, attrition rates 0–100, `compa_ratio > 0`, churn label 0/1);
  and reconciliation with Silver (Σ `event_count` = CRM events, Σ `expense_count` = expenses up to the
  date). Utilization > 100 % and margin < −100 % are WARN. The full list is in section 6. The churn
  table is only required from its snapshot date (2026-01-17). `refresh_reporting_layer` checks that
  every table the dashboard reads has a `_delta_log`: the dashboard reads Delta directly, so there is
  no cache to rebuild.

### Reporting layer (`reporting/`)

- **Serving:** a separate `reporting` container (Streamlit on `:8501`) mounts `./lakehouse` read-only.
  It has no Spark: `reporting/db.py` opens an in-memory DuckDB, loads the `delta` extension (installed
  into the image at build time, so it also works offline), and reads each table with
  `SELECT … FROM delta_scan('<path>')`. DuckDB reads the latest committed Delta snapshot, so the dashboard
  never sees a half-written mart. While a run is in progress it shows the previous version, and after a
  failed gate it keeps showing the last good one.
- **Scope:** tabs read only `lakehouse/gold/*` and `lakehouse/dq/dq_audit_results`, never Silver or
  Bronze.
- **Structure:** `reporting/app.py` is a frame with an Overview tab (each table: status, row count,
  latest `_as_of_date`) and one tab per view. Each view is its own module `reporting/views/<name>.py`
  with a `render()` function, owned by one person: `finance` (Krystof), `hr` (David), `crm` (Anna),
  `dq` (Barbora), `churn` (Simon). The frame imports them with `importlib`. A missing module shows
  "coming soon", and an import or render error is shown inside its own tab, so one broken view can't take
  down the dashboard.
- **Filters and freshness:** a shared sidebar period (`reporting/filters.py`, default from 2026-01-01 to
  the newest Gold `_as_of_date`) is applied by every tab. Monthly marts keep every month that overlaps
  the period. Table reads are cached for 60 s, and the sidebar's *Refresh data* button clears the cache
  after a new DAG run.
- **Run:** `docker compose up -d reporting`, then http://localhost:8501 (`docker compose restart
  reporting` after a code change).
