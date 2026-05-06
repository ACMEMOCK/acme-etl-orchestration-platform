"""Retry engine: surfaces retry queue and aggregate retry diagnostics."""

from __future__ import annotations

import pandas as pd


def retry_queue(df: pd.DataFrame) -> pd.DataFrame:
    """All jobs that have at least one retry recorded against them."""
    if df.empty:
        return df
    queue = df[df["retry_count"].fillna(0) > 0]
    return queue.sort_values(
        ["retry_count", "execution_date"], ascending=[False, False]
    ).reset_index(drop=True)


def retry_summary(df: pd.DataFrame) -> dict[str, float | int]:
    """High-level retry telemetry for the alerting/operations view."""
    if df.empty:
        return {
            "total_retried_jobs": 0,
            "max_retry_count": 0,
            "avg_retry_count": 0.0,
            "still_failing_after_retry": 0,
        }
    retried = df[df["retry_count"].fillna(0) > 0]
    if retried.empty:
        return {
            "total_retried_jobs": 0,
            "max_retry_count": 0,
            "avg_retry_count": 0.0,
            "still_failing_after_retry": 0,
        }
    still_failing = int(
        retried["pipeline_status"].isin(["Failed", "Partial Success"]).sum()
    )
    return {
        "total_retried_jobs": int(len(retried)),
        "max_retry_count": int(retried["retry_count"].max()),
        "avg_retry_count": round(float(retried["retry_count"].mean()), 2),
        "still_failing_after_retry": still_failing,
    }
