"""SLA monitoring: breach detection, breach trends, utilization summary."""

from __future__ import annotations

import pandas as pd

SLA_WARNING_THRESHOLD_PCT = 80.0


def sla_breaches(df: pd.DataFrame) -> pd.DataFrame:
    """Return all jobs flagged as SLA breaches in the source telemetry."""
    if df.empty:
        return df
    return (
        df[df["sla_breach_bool"]]
        .sort_values(["execution_date", "sla_utilization_pct"], ascending=[False, False])
        .reset_index(drop=True)
    )


def sla_breaches_by_domain(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate SLA breach counts and breach rate by business domain."""
    if df.empty:
        return pd.DataFrame(
            columns=["business_domain", "total_runs", "sla_breaches", "breach_rate_pct"]
        )
    agg = df.groupby("business_domain").agg(
        total_runs=("job_id", "count"),
        sla_breaches=("sla_breach_bool", "sum"),
    )
    agg["sla_breaches"] = agg["sla_breaches"].astype(int)
    agg["breach_rate_pct"] = (agg["sla_breaches"] / agg["total_runs"] * 100).round(1)
    return agg.sort_values("breach_rate_pct", ascending=False).reset_index()


def sla_utilization_summary(df: pd.DataFrame) -> dict[str, float | int]:
    """Quick summary of SLA pressure across the filtered run set."""
    if df.empty:
        return {
            "total_runs": 0,
            "breaches": 0,
            "approaching_breach": 0,
            "avg_sla_utilization_pct": 0.0,
        }
    util = df["sla_utilization_pct"].dropna()
    return {
        "total_runs": int(len(df)),
        "breaches": int(df["sla_breach_bool"].sum()),
        "approaching_breach": int(
            ((util >= SLA_WARNING_THRESHOLD_PCT) & (util < 100)).sum()
        ),
        "avg_sla_utilization_pct": round(float(util.mean() or 0.0), 1),
    }
