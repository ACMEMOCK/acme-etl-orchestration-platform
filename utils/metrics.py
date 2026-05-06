"""Top-line operational metrics for the orchestration dashboard."""

from __future__ import annotations

from typing import Dict

import pandas as pd

FAILED_STATUSES = {"Failed", "Partial Success"}


def compute_top_metrics(df: pd.DataFrame) -> Dict[str, float | int]:
    """Compute headline KPIs for the dashboard top strip."""
    if df.empty:
        return {
            "total_runs": 0,
            "failed_jobs": 0,
            "sla_breaches": 0,
            "avg_data_quality": 0.0,
            "running_jobs": 0,
            "alerts_open": 0,
            "retry_jobs": 0,
            "success_rate_pct": 0.0,
            "avg_duration_minutes": 0.0,
            "avg_resource_utilization_pct": 0.0,
            "total_records_processed": 0,
            "total_records_failed": 0,
        }

    total_runs = int(len(df))
    failed_jobs = int(df["pipeline_status"].isin(FAILED_STATUSES).sum())
    sla_breaches = int(df["sla_breach_bool"].sum())
    avg_dq = float(df["data_quality_score"].mean(skipna=True) or 0.0)
    running_jobs = int((df["pipeline_status"] == "Running").sum())
    alerts_open = int(df["alert_bool"].sum())
    retry_jobs = int((df["retry_count"].fillna(0) > 0).sum())
    success_jobs = int((df["pipeline_status"] == "Success").sum())
    success_rate = (success_jobs / total_runs) * 100 if total_runs else 0.0

    return {
        "total_runs": total_runs,
        "failed_jobs": failed_jobs,
        "sla_breaches": sla_breaches,
        "avg_data_quality": round(avg_dq, 1),
        "running_jobs": running_jobs,
        "alerts_open": alerts_open,
        "retry_jobs": retry_jobs,
        "success_rate_pct": round(success_rate, 1),
        "avg_duration_minutes": round(
            float(df["execution_duration_minutes"].mean(skipna=True) or 0.0), 1
        ),
        "avg_resource_utilization_pct": round(
            float(df["resource_utilization_pct"].mean(skipna=True) or 0.0), 1
        ),
        "total_records_processed": int(df["records_processed"].fillna(0).sum()),
        "total_records_failed": int(df["records_failed"].fillna(0).sum()),
    }
