"""Alert manager: derives operational alerts from pipeline telemetry."""

from __future__ import annotations

from dataclasses import dataclass
from typing import List

import pandas as pd

LOW_DQ_THRESHOLD = 80
HIGH_REJECTED_RATE_PCT = 5.0
SEVERITY_ORDER = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "LOW": 3}


@dataclass(frozen=True)
class Alert:
    job_id: str
    pipeline_name: str
    business_domain: str
    severity: str
    alert_type: str
    message: str
    execution_date: str
    data_owner: str


def _rejection_rate(records_processed: float, records_rejected: float) -> float:
    if not records_processed or records_processed <= 0:
        return 0.0
    return (records_rejected / records_processed) * 100


def generate_alerts(df: pd.DataFrame) -> List[Alert]:
    """Derive an alert list from the workflow telemetry frame."""
    alerts: List[Alert] = []
    if df.empty:
        return alerts

    for row in df.itertuples(index=False):
        execution_date = (
            row.execution_date.strftime("%Y-%m-%d")
            if pd.notna(row.execution_date)
            else "unknown"
        )

        if row.pipeline_status == "Failed":
            alerts.append(
                Alert(
                    job_id=row.job_id,
                    pipeline_name=row.pipeline_name,
                    business_domain=row.business_domain,
                    severity="CRITICAL",
                    alert_type="Pipeline Failure",
                    message=(
                        f"{row.pipeline_name} failed with reason: "
                        f"{row.failure_reason or 'unspecified'}"
                    ),
                    execution_date=execution_date,
                    data_owner=row.data_owner,
                )
            )
        elif row.pipeline_status == "Partial Success":
            alerts.append(
                Alert(
                    job_id=row.job_id,
                    pipeline_name=row.pipeline_name,
                    business_domain=row.business_domain,
                    severity="HIGH",
                    alert_type="Partial Success",
                    message=(
                        f"{row.pipeline_name} partially succeeded — "
                        f"{int(row.records_failed)} failed records"
                    ),
                    execution_date=execution_date,
                    data_owner=row.data_owner,
                )
            )

        if bool(row.sla_breach_bool):
            alerts.append(
                Alert(
                    job_id=row.job_id,
                    pipeline_name=row.pipeline_name,
                    business_domain=row.business_domain,
                    severity="HIGH",
                    alert_type="SLA Breach",
                    message=(
                        f"Run took {row.execution_duration_minutes:.1f}m vs. SLA "
                        f"{row.sla_target_minutes:.0f}m"
                    ),
                    execution_date=execution_date,
                    data_owner=row.data_owner,
                )
            )

        rejection_rate = _rejection_rate(row.records_processed, row.records_rejected)
        if rejection_rate >= HIGH_REJECTED_RATE_PCT:
            alerts.append(
                Alert(
                    job_id=row.job_id,
                    pipeline_name=row.pipeline_name,
                    business_domain=row.business_domain,
                    severity="MEDIUM",
                    alert_type="High Rejected Records",
                    message=(
                        f"Rejection rate {rejection_rate:.1f}% "
                        f"({int(row.records_rejected):,} of "
                        f"{int(row.records_processed):,})"
                    ),
                    execution_date=execution_date,
                    data_owner=row.data_owner,
                )
            )

        if pd.notna(row.data_quality_score) and row.data_quality_score < LOW_DQ_THRESHOLD:
            severity = "HIGH" if row.data_quality_score < 50 else "MEDIUM"
            alerts.append(
                Alert(
                    job_id=row.job_id,
                    pipeline_name=row.pipeline_name,
                    business_domain=row.business_domain,
                    severity=severity,
                    alert_type="Low Data Quality",
                    message=f"Data quality score {row.data_quality_score:.0f} below {LOW_DQ_THRESHOLD}",
                    execution_date=execution_date,
                    data_owner=row.data_owner,
                )
            )

    alerts.sort(
        key=lambda a: (SEVERITY_ORDER.get(a.severity, 99), a.execution_date),
    )
    return alerts


def active_alerts(df: pd.DataFrame) -> pd.DataFrame:
    """Return alerts as a DataFrame ready to render in Streamlit."""
    alerts = generate_alerts(df)
    if not alerts:
        return pd.DataFrame(
            columns=[
                "severity",
                "alert_type",
                "job_id",
                "pipeline_name",
                "business_domain",
                "execution_date",
                "data_owner",
                "message",
            ]
        )
    out = pd.DataFrame([a.__dict__ for a in alerts])
    column_order = [
        "severity",
        "alert_type",
        "job_id",
        "pipeline_name",
        "business_domain",
        "execution_date",
        "data_owner",
        "message",
    ]
    return out[column_order]


def alerts_summary(df: pd.DataFrame) -> dict[str, int]:
    """Counts of alerts by severity."""
    table = active_alerts(df)
    if table.empty:
        return {"CRITICAL": 0, "HIGH": 0, "MEDIUM": 0, "LOW": 0, "TOTAL": 0}
    counts = table["severity"].value_counts().to_dict()
    return {
        "CRITICAL": int(counts.get("CRITICAL", 0)),
        "HIGH": int(counts.get("HIGH", 0)),
        "MEDIUM": int(counts.get("MEDIUM", 0)),
        "LOW": int(counts.get("LOW", 0)),
        "TOTAL": int(len(table)),
    }
