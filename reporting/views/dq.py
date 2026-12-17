"""Pipeline & Data Quality Health tab (owner: Barbora; first version built by Krystof).

Reads only `dq/dq_audit_results` (one row per check, table and batch date; the gates replace a
`(batch_date, layer, table_name)` on re-run, so there is one result per check and day).

- Run history: PASS / WARN / FAIL checks per batch date. FAIL = an ERROR check failed (the gate
  stopped the run); WARN = a soft check crossed its threshold.
- Rows ingested vs. quarantined per day and table, from the audit rows themselves:
  ingested = `total_count` of `quarantine_ratio` (valid + quarantined rows of the batch),
  valid = `total_count` of the table's key checks (`unique_*` / `not_null_*`, run on the valid
  rows), quarantined = ingested - valid. Only tables with a quarantine (Silver facts) appear.
- Failures by rule and table: non-PASS checks, how many days each failed and the rows affected.
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from reporting.db import read_delta_table
from reporting.filters import filter_by_period, get_period

TABLE = "dq/dq_audit_results"
STATUS_COLORS = {"PASS": "#2ca02c", "WARN": "#ff7f0e", "FAIL": "#d62728"}
KEY_CHECK_PREFIXES = ("unique_", "not_null_")


# ---------------------------------------------------------------------------- calculations


def status_history(audit: pd.DataFrame) -> pd.DataFrame:
    """Checks per batch date (rows) and status (PASS / WARN / FAIL columns)."""
    pivot = audit.pivot_table(
        index="batch_date", columns="status", values="check_name", aggfunc="count", fill_value=0
    )
    return pivot.reindex(columns=list(STATUS_COLORS), fill_value=0).sort_index()


def day_status(audit: pd.DataFrame) -> pd.DataFrame:
    """Overall status per batch date and layer: the worst status of its checks."""
    rank = {"PASS": 0, "WARN": 1, "FAIL": 2}
    worst = (
        audit.assign(_r=audit["status"].map(rank))
        .groupby(["batch_date", "layer"], as_index=False)["_r"]
        .max()
    )
    worst["status"] = worst["_r"].map({v: k for k, v in rank.items()})
    return worst.drop(columns="_r").sort_values(["batch_date", "layer"])


def ingested_vs_quarantined(audit: pd.DataFrame) -> pd.DataFrame:
    """Per batch date and table: rows ingested, valid and quarantined (see module docstring)."""
    keys = ["batch_date", "layer", "table_name"]
    ingested = (
        audit[audit["check_name"] == "quarantine_ratio"]
        .groupby(keys, as_index=False)["total_count"]
        .max()
        .rename(columns={"total_count": "ingested_rows"})
    )
    key_checks = audit[audit["check_name"].str.startswith(KEY_CHECK_PREFIXES)]
    valid = (
        key_checks.groupby(keys, as_index=False)["total_count"]
        .min()
        .rename(columns={"total_count": "valid_rows"})
    )
    out = ingested.merge(valid, on=keys, how="left")
    out["valid_rows"] = out["valid_rows"].fillna(out["ingested_rows"])
    out["quarantined_rows"] = (out["ingested_rows"] - out["valid_rows"]).clip(lower=0)
    out["quarantine_pct"] = (
        out["quarantined_rows"] / out["ingested_rows"].where(out["ingested_rows"] > 0) * 100
    ).round(2)
    int_cols = ["ingested_rows", "valid_rows", "quarantined_rows"]
    out[int_cols] = out[int_cols].astype("int64")
    return out.sort_values(keys).reset_index(drop=True)


def failures_by_rule(audit: pd.DataFrame) -> pd.DataFrame:
    """Non-PASS checks per table and rule: days failed, rows affected, last day seen."""
    bad = audit[audit["status"] != "PASS"]
    if bad.empty:
        return pd.DataFrame(
            columns=["layer", "table_name", "check_name", "status", "days", "failed_rows", "last"]
        )
    out = bad.groupby(["layer", "table_name", "check_name", "status"], as_index=False).agg(
        days=("batch_date", "nunique"),
        failed_rows=("failed_count", "sum"),
        last=("batch_date", "max"),
    )
    return out.sort_values(["status", "failed_rows"], ascending=[True, False]).reset_index(
        drop=True
    )


# ---------------------------------------------------------------------------- rendering


@st.cache_data(ttl=60, show_spinner=False)
def load_table() -> pd.DataFrame | None:
    return read_delta_table(TABLE)


def _layout(fig: go.Figure, y_title: str, height: int = 360) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(t=30, b=10),
        yaxis_title=y_title,
        legend=dict(orientation="h", y=1.12),
    )
    return fig


def render() -> None:
    st.subheader("Pipeline & Data Quality Health")
    audit_all = load_table()
    if audit_all is None:
        st.info("`dq_audit_results` is not built yet.")
        return
    period = get_period()
    audit = filter_by_period(audit_all, "batch_date", period)
    layers = sorted(audit_all["layer"].dropna().unique())
    picked = st.multiselect("Layer", layers, default=layers, key="dq_layers")
    audit = audit[audit["layer"].isin(picked)]
    st.caption(f"{period[0]:%Y-%m-%d} – {period[1]:%Y-%m-%d} (sidebar period).")
    if audit.empty:
        st.info("No DQ results for the selected period and layers.")
        return

    counts = audit["status"].value_counts()
    days = day_status(audit)
    latest_day = days["batch_date"].max()
    latest = days[days["batch_date"] == latest_day]
    c = st.columns(5)
    c[0].metric("Checks run", f"{len(audit):,}")
    c[1].metric("Passed", f"{counts.get('PASS', 0):,}")
    c[2].metric("Warnings", f"{counts.get('WARN', 0):,}")
    c[3].metric("Failed (ERROR)", f"{counts.get('FAIL', 0):,}")
    latest_status = max(latest["status"], key=list(STATUS_COLORS).index)
    c[4].metric(f"Latest batch {pd.Timestamp(latest_day):%Y-%m-%d}", latest_status)

    st.markdown("#### Run history: check results per batch date")
    history = status_history(audit)
    fig = go.Figure()
    for status, color in STATUS_COLORS.items():
        fig.add_bar(x=history.index, y=history[status], name=status, marker_color=color)
    st.plotly_chart(_layout(fig.update_layout(barmode="stack"), "Checks"), width="stretch")

    st.markdown("#### Rows ingested vs. quarantined per day")
    flow = ingested_vs_quarantined(audit)
    if flow.empty:
        st.info("No quarantine checks in the selection.")
    else:
        tables = sorted(flow["table_name"].unique())
        table = st.selectbox("Table", ["All tables", *tables], key="dq_flow_table")
        shown = flow if table == "All tables" else flow[flow["table_name"] == table]
        daily = shown.groupby("batch_date", as_index=False)[
            ["valid_rows", "quarantined_rows", "ingested_rows"]
        ].sum()
        daily["quarantine_pct"] = (daily["quarantined_rows"] / daily["ingested_rows"] * 100).round(
            2
        )
        fig = go.Figure()
        fig.add_bar(
            x=daily["batch_date"], y=daily["valid_rows"], name="Valid", marker_color="#1f77b4"
        )
        fig.add_bar(
            x=daily["batch_date"],
            y=daily["quarantined_rows"],
            name="Quarantined",
            marker_color="#d62728",
        )
        fig.add_scatter(
            x=daily["batch_date"],
            y=daily["quarantine_pct"],
            name="Quarantined %",
            yaxis="y2",
            mode="lines+markers",
            line=dict(color="#7f7f7f"),
        )
        fig.update_layout(barmode="stack", yaxis2=dict(overlaying="y", side="right", title="%"))
        st.plotly_chart(_layout(fig, "Rows"), width="stretch")
        totals = shown.groupby("table_name", as_index=False)[
            ["ingested_rows", "valid_rows", "quarantined_rows"]
        ].sum()
        totals["quarantine_pct"] = (
            totals["quarantined_rows"] / totals["ingested_rows"] * 100
        ).round(2)
        st.dataframe(
            totals,
            width="stretch",
            hide_index=True,
            column_config={
                "table_name": "Table",
                "ingested_rows": st.column_config.NumberColumn("Ingested", format="%d"),
                "valid_rows": st.column_config.NumberColumn("Valid", format="%d"),
                "quarantined_rows": st.column_config.NumberColumn("Quarantined", format="%d"),
                "quarantine_pct": st.column_config.NumberColumn("Quarantined %", format="%.2f%%"),
            },
        )

    st.markdown("#### DQ failures by rule and table")
    failures = failures_by_rule(audit)
    if failures.empty:
        st.success("Every check passed in the selection.")
    else:
        fig = go.Figure()
        for status in ("FAIL", "WARN"):
            rows = failures[failures["status"] == status]
            if rows.empty:
                continue
            fig.add_bar(
                y=rows["table_name"] + " · " + rows["check_name"],
                x=rows["days"],
                orientation="h",
                name=status,
                marker_color=STATUS_COLORS[status],
            )
        fig.update_layout(barmode="stack", yaxis=dict(autorange="reversed", title=None))
        height = max(300, 28 * len(failures) + 80)
        st.plotly_chart(_layout(fig, "", height).update_xaxes(title="Days"), width="stretch")
        st.dataframe(
            failures,
            width="stretch",
            hide_index=True,
            column_config={
                "table_name": "Table",
                "check_name": "Check",
                "days": st.column_config.NumberColumn("Days", format="%d"),
                "failed_rows": st.column_config.NumberColumn("Rows affected", format="%d"),
                "last": st.column_config.DateColumn("Last seen"),
            },
        )

    with st.expander(f"All checks of the latest batch ({pd.Timestamp(latest_day):%Y-%m-%d})"):
        st.dataframe(
            audit[audit["batch_date"] == latest_day].sort_values(
                ["layer", "table_name", "check_name"]
            ),
            width="stretch",
            hide_index=True,
        )
