"""Analytical aggregations powering the dashboard charts."""

from __future__ import annotations

import pandas as pd


def pipeline_status_distribution(df: pd.DataFrame) -> pd.DataFrame:
    """Count of jobs by pipeline status."""
    if df.empty:
        return pd.DataFrame(columns=["pipeline_status", "job_count"])
    out = (
        df.groupby("pipeline_status", as_index=False)
        .size()
        .rename(columns={"size": "job_count"})
    )
    return out.sort_values("job_count", ascending=False).reset_index(drop=True)


def sla_breach_trend(df: pd.DataFrame) -> pd.DataFrame:
    """Monthly SLA breach trend (count + breach rate)."""
    if df.empty:
        return pd.DataFrame(
            columns=["execution_month", "total_runs", "sla_breaches", "breach_rate_pct"]
        )
    grouped = (
        df.groupby("execution_month", as_index=False)
        .agg(
            total_runs=("job_id", "count"),
            sla_breaches=("sla_breach_bool", "sum"),
        )
        .sort_values("execution_month")
    )
    grouped["sla_breaches"] = grouped["sla_breaches"].astype(int)
    grouped["breach_rate_pct"] = (
        grouped["sla_breaches"] / grouped["total_runs"] * 100
    ).round(1)
    return grouped.reset_index(drop=True)


def execution_duration_analysis(df: pd.DataFrame) -> pd.DataFrame:
    """Execution duration vs. SLA target by business domain."""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "business_domain",
                "avg_duration_minutes",
                "avg_sla_target_minutes",
                "max_duration_minutes",
                "p95_duration_minutes",
            ]
        )
    grouped = df.groupby("business_domain").agg(
        avg_duration_minutes=("execution_duration_minutes", "mean"),
        avg_sla_target_minutes=("sla_target_minutes", "mean"),
        max_duration_minutes=("execution_duration_minutes", "max"),
        p95_duration_minutes=(
            "execution_duration_minutes",
            lambda s: s.quantile(0.95) if not s.dropna().empty else 0.0,
        ),
    )
    return grouped.round(1).reset_index()


def failed_records_by_domain(df: pd.DataFrame) -> pd.DataFrame:
    """Total failed and rejected records aggregated by business domain."""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "business_domain",
                "records_failed",
                "records_rejected",
                "total_record_failures",
            ]
        )
    grouped = (
        df.groupby("business_domain", as_index=False)
        .agg(
            records_failed=("records_failed", "sum"),
            records_rejected=("records_rejected", "sum"),
            total_record_failures=("total_record_failures", "sum"),
        )
        .sort_values("total_record_failures", ascending=False)
    )
    return grouped.reset_index(drop=True)


def resource_utilization_trend(df: pd.DataFrame) -> pd.DataFrame:
    """Resource utilization trend by execution date and orchestrator type."""
    if df.empty:
        return pd.DataFrame(
            columns=["execution_date", "orchestrator_type", "avg_utilization_pct"]
        )
    grouped = (
        df.groupby(["execution_date", "orchestrator_type"], as_index=False)
        .agg(avg_utilization_pct=("resource_utilization_pct", "mean"))
        .sort_values("execution_date")
    )
    grouped["avg_utilization_pct"] = grouped["avg_utilization_pct"].round(1)
    return grouped.reset_index(drop=True)


def failure_reason_breakdown(df: pd.DataFrame) -> pd.DataFrame:
    """Top failure reasons across executions that produced records issues."""
    if df.empty:
        return pd.DataFrame(columns=["failure_reason", "occurrences"])
    failures = df[df["failure_reason"].astype(bool)]
    if failures.empty:
        return pd.DataFrame(columns=["failure_reason", "occurrences"])
    grouped = (
        failures.groupby("failure_reason", as_index=False)
        .size()
        .rename(columns={"size": "occurrences"})
        .sort_values("occurrences", ascending=False)
    )
    return grouped.reset_index(drop=True)


def orchestrator_throughput(df: pd.DataFrame) -> pd.DataFrame:
    """Throughput, success rate and avg duration grouped by orchestrator."""
    if df.empty:
        return pd.DataFrame(
            columns=[
                "orchestrator_type",
                "total_runs",
                "successful_runs",
                "success_rate_pct",
                "avg_duration_minutes",
            ]
        )
    grouped = df.groupby("orchestrator_type").agg(
        total_runs=("job_id", "count"),
        successful_runs=("pipeline_status", lambda s: (s == "Success").sum()),
        avg_duration_minutes=("execution_duration_minutes", "mean"),
    )
    grouped["success_rate_pct"] = (
        grouped["successful_runs"] / grouped["total_runs"] * 100
    ).round(1)
    grouped["avg_duration_minutes"] = grouped["avg_duration_minutes"].round(1)
    return grouped.reset_index()
