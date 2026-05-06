"""Data loading and normalization for ETL workflow execution telemetry."""

from __future__ import annotations

import os
from typing import Dict, List

import pandas as pd

DATA_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data",
    "etl_workflow_execution_monitoring.csv",
)

REQUIRED_COLUMNS: List[str] = [
    "job_id",
    "pipeline_name",
    "source_system",
    "target_system",
    "business_domain",
    "data_owner",
    "environment",
    "execution_date",
    "execution_start_time",
    "execution_end_time",
    "records_processed",
    "records_failed",
    "records_rejected",
    "pipeline_status",
    "retry_count",
    "execution_duration_minutes",
    "sla_target_minutes",
    "sla_breach_flag",
    "failure_reason",
    "data_quality_score",
    "resource_utilization_pct",
    "orchestrator_type",
    "alert_generated",
    "last_modified_by",
]


def load_workflow_data(path: str | None = None) -> pd.DataFrame:
    """Load and normalize the ETL workflow execution telemetry CSV."""
    csv_path = path or DATA_PATH
    df = pd.read_csv(csv_path)

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Source CSV missing expected columns: {missing}")

    df["execution_date"] = pd.to_datetime(df["execution_date"], errors="coerce")
    df["execution_month"] = df["execution_date"].dt.to_period("M").astype(str)
    df["execution_week"] = df["execution_date"].dt.to_period("W").astype(str)

    numeric_cols = [
        "records_processed",
        "records_failed",
        "records_rejected",
        "retry_count",
        "execution_duration_minutes",
        "sla_target_minutes",
        "data_quality_score",
        "resource_utilization_pct",
    ]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["sla_breach_flag"] = df["sla_breach_flag"].fillna("N").astype(str).str.upper()
    df["alert_generated"] = df["alert_generated"].fillna("N").astype(str).str.upper()
    df["sla_breach_bool"] = df["sla_breach_flag"].eq("Y")
    df["alert_bool"] = df["alert_generated"].eq("Y")

    df["failure_reason"] = df["failure_reason"].fillna("").astype(str).str.strip()
    df["pipeline_status"] = df["pipeline_status"].astype(str).str.strip()

    df["sla_utilization_pct"] = (
        df["execution_duration_minutes"] / df["sla_target_minutes"] * 100
    ).round(1)

    df["total_record_failures"] = df["records_failed"].fillna(0) + df[
        "records_rejected"
    ].fillna(0)

    return df.sort_values("execution_date").reset_index(drop=True)


def get_filter_options(df: pd.DataFrame) -> Dict[str, List[str]]:
    """Return sorted unique values for the dashboard filter widgets."""
    return {
        "business_domain": sorted(df["business_domain"].dropna().unique().tolist()),
        "source_system": sorted(df["source_system"].dropna().unique().tolist()),
        "pipeline_status": sorted(df["pipeline_status"].dropna().unique().tolist()),
        "orchestrator_type": sorted(df["orchestrator_type"].dropna().unique().tolist()),
        "environment": sorted(df["environment"].dropna().unique().tolist()),
    }


def apply_filters(
    df: pd.DataFrame,
    business_domains: List[str] | None = None,
    source_systems: List[str] | None = None,
    pipeline_statuses: List[str] | None = None,
    orchestrators: List[str] | None = None,
    environments: List[str] | None = None,
) -> pd.DataFrame:
    """Apply user-selected filters to the workflow telemetry frame."""
    out = df.copy()
    if business_domains:
        out = out[out["business_domain"].isin(business_domains)]
    if source_systems:
        out = out[out["source_system"].isin(source_systems)]
    if pipeline_statuses:
        out = out[out["pipeline_status"].isin(pipeline_statuses)]
    if orchestrators:
        out = out[out["orchestrator_type"].isin(orchestrators)]
    if environments:
        out = out[out["environment"].isin(environments)]
    return out.reset_index(drop=True)
