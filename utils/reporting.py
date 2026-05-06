"""Operational report builders + CSV serializers for the export tab."""

from __future__ import annotations

import io

import pandas as pd

SLA_REPORT_COLUMNS = [
    "job_id",
    "pipeline_name",
    "business_domain",
    "source_system",
    "target_system",
    "environment",
    "orchestrator_type",
    "execution_date",
    "execution_duration_minutes",
    "sla_target_minutes",
    "sla_utilization_pct",
    "pipeline_status",
    "data_owner",
    "failure_reason",
]

FAILED_JOBS_COLUMNS = [
    "job_id",
    "pipeline_name",
    "business_domain",
    "source_system",
    "target_system",
    "environment",
    "orchestrator_type",
    "execution_date",
    "pipeline_status",
    "retry_count",
    "records_processed",
    "records_failed",
    "records_rejected",
    "data_quality_score",
    "failure_reason",
    "data_owner",
]

RETRY_QUEUE_COLUMNS = [
    "job_id",
    "pipeline_name",
    "business_domain",
    "source_system",
    "target_system",
    "environment",
    "orchestrator_type",
    "pipeline_status",
    "retry_count",
    "execution_duration_minutes",
    "sla_target_minutes",
    "failure_reason",
    "data_owner",
    "alert_generated",
]


def build_sla_breach_report(df: pd.DataFrame) -> pd.DataFrame:
    """All executions where the SLA breach flag is set."""
    if df.empty:
        return pd.DataFrame(columns=SLA_REPORT_COLUMNS)
    breaches = df[df["sla_breach_bool"]].copy()
    if breaches.empty:
        return pd.DataFrame(columns=SLA_REPORT_COLUMNS)
    return (
        breaches[SLA_REPORT_COLUMNS]
        .sort_values(["execution_date", "sla_utilization_pct"], ascending=[False, False])
        .reset_index(drop=True)
    )


def build_failed_jobs_report(df: pd.DataFrame) -> pd.DataFrame:
    """Failed and partially-failed pipeline executions."""
    if df.empty:
        return pd.DataFrame(columns=FAILED_JOBS_COLUMNS)
    failed = df[df["pipeline_status"].isin(["Failed", "Partial Success"])].copy()
    if failed.empty:
        return pd.DataFrame(columns=FAILED_JOBS_COLUMNS)
    return (
        failed[FAILED_JOBS_COLUMNS]
        .sort_values(["execution_date", "records_failed"], ascending=[False, False])
        .reset_index(drop=True)
    )


def build_retry_pipeline_queue(df: pd.DataFrame) -> pd.DataFrame:
    """Jobs that have been retried and need on-call follow-up."""
    if df.empty:
        return pd.DataFrame(columns=RETRY_QUEUE_COLUMNS)
    queue = df[df["retry_count"].fillna(0) > 0].copy()
    if queue.empty:
        return pd.DataFrame(columns=RETRY_QUEUE_COLUMNS)
    return (
        queue[RETRY_QUEUE_COLUMNS]
        .sort_values(["retry_count", "pipeline_status"], ascending=[False, True])
        .reset_index(drop=True)
    )


def dataframe_to_csv_bytes(df: pd.DataFrame) -> bytes:
    """Convert a DataFrame to CSV bytes for Streamlit download buttons."""
    buf = io.StringIO()
    df.to_csv(buf, index=False)
    return buf.getvalue().encode("utf-8")
