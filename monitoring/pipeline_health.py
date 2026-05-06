"""Pipeline health diagnostics: failed jobs, low DQ jobs, failure trends."""

from __future__ import annotations

import pandas as pd

LOW_QUALITY_THRESHOLD = 80
FAILED_STATUSES = ("Failed", "Partial Success")


def pipeline_health_score(df: pd.DataFrame) -> float:
    """Composite health score between 0-100 across success rate, SLA, DQ."""
    if df.empty:
        return 0.0
    total = len(df)
    success_rate = (df["pipeline_status"] == "Success").sum() / total * 100
    sla_health = (1 - (df["sla_breach_bool"].sum() / total)) * 100
    dq_health = float(df["data_quality_score"].mean(skipna=True) or 0.0)
    score = (success_rate * 0.4) + (sla_health * 0.3) + (dq_health * 0.3)
    return round(score, 1)


def failed_pipelines(df: pd.DataFrame) -> pd.DataFrame:
    """Failed and partially-failed pipelines for the operations table."""
    if df.empty:
        return df
    failed = df[df["pipeline_status"].isin(FAILED_STATUSES)]
    return failed.sort_values(
        ["execution_date", "records_failed"], ascending=[False, False]
    ).reset_index(drop=True)


def low_quality_jobs(df: pd.DataFrame, threshold: int = LOW_QUALITY_THRESHOLD) -> pd.DataFrame:
    """Jobs with a data quality score below the configured threshold."""
    if df.empty:
        return df
    low = df[df["data_quality_score"].fillna(100) < threshold]
    return low.sort_values("data_quality_score", ascending=True).reset_index(drop=True)


def failure_trend(df: pd.DataFrame) -> pd.DataFrame:
    """Monthly count of failed and partial-success runs."""
    if df.empty:
        return pd.DataFrame(
            columns=["execution_month", "failed_runs", "partial_runs", "total_failures"]
        )
    failed_mask = df["pipeline_status"].isin(FAILED_STATUSES)
    sub = df[failed_mask]
    if sub.empty:
        return pd.DataFrame(
            columns=["execution_month", "failed_runs", "partial_runs", "total_failures"]
        )
    grouped = (
        sub.groupby("execution_month")["pipeline_status"]
        .value_counts()
        .unstack(fill_value=0)
        .reset_index()
    )
    grouped["failed_runs"] = grouped.get("Failed", 0)
    grouped["partial_runs"] = grouped.get("Partial Success", 0)
    grouped["total_failures"] = grouped["failed_runs"] + grouped["partial_runs"]
    return grouped[
        ["execution_month", "failed_runs", "partial_runs", "total_failures"]
    ].sort_values("execution_month").reset_index(drop=True)
