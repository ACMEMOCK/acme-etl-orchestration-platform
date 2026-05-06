"""ACME Horizon — ETL Orchestration & Monitoring Operations Center.

Run locally with:
    streamlit run app.py
"""

from __future__ import annotations

import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from monitoring import (
    active_alerts,
    alerts_summary,
    failed_pipelines,
    failure_trend,
    low_quality_jobs,
    pipeline_health_score,
    retry_queue,
    retry_summary,
    sla_breaches_by_domain,
    sla_utilization_summary,
)
from utils import (
    build_failed_jobs_report,
    build_retry_pipeline_queue,
    build_sla_breach_report,
    compute_top_metrics,
    dataframe_to_csv_bytes,
    execution_duration_analysis,
    failed_records_by_domain,
    failure_reason_breakdown,
    get_filter_options,
    load_workflow_data,
    orchestrator_throughput,
    pipeline_status_distribution,
    resource_utilization_trend,
    sla_breach_trend,
)
from utils.data_loader import apply_filters

# ---------------------------------------------------------------------------
# Page configuration & styles
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="ACME Horizon | ETL Orchestration Ops Center",
    page_icon="🛰️",
    layout="wide",
    initial_sidebar_state="expanded",
)

OPS_CENTER_CSS = """
<style>
    .stApp {
        background: linear-gradient(180deg, #0b1220 0%, #111a2e 100%);
        color: #E5ECF6;
    }
    .ops-header {
        padding: 18px 22px;
        border-radius: 14px;
        background: linear-gradient(135deg, #11244f 0%, #1d3b7a 100%);
        border: 1px solid rgba(120, 180, 255, 0.18);
        margin-bottom: 12px;
    }
    .ops-title {
        font-size: 1.6rem;
        font-weight: 700;
        color: #F2F6FC;
        margin: 0;
        letter-spacing: 0.4px;
    }
    .ops-subtitle {
        color: #9EB3D6;
        font-size: 0.92rem;
        margin-top: 2px;
        letter-spacing: 0.2px;
    }
    .metric-card {
        background: #14213d;
        border: 1px solid rgba(120, 180, 255, 0.22);
        border-radius: 12px;
        padding: 16px 18px;
        height: 100%;
        box-shadow: 0 4px 18px rgba(0, 0, 0, 0.25);
    }
    .metric-label {
        text-transform: uppercase;
        font-size: 0.72rem;
        letter-spacing: 0.12em;
        color: #8FA6CC;
        margin-bottom: 6px;
    }
    .metric-value {
        font-size: 1.7rem;
        font-weight: 700;
        color: #F2F6FC;
    }
    .metric-delta {
        font-size: 0.78rem;
        color: #94B5FF;
        margin-top: 4px;
    }
    .metric-delta.warning { color: #F5B461; }
    .metric-delta.critical { color: #FF6B6B; }
    .metric-delta.success { color: #4ECDC4; }
    .section-title {
        font-size: 1.1rem;
        font-weight: 700;
        color: #F2F6FC;
        margin: 12px 0 8px 0;
        letter-spacing: 0.3px;
    }
    .alert-pill {
        display: inline-block;
        padding: 4px 10px;
        border-radius: 999px;
        font-size: 0.72rem;
        font-weight: 600;
        margin-right: 8px;
    }
    .alert-pill.critical { background: rgba(255,107,107,0.15); color: #FF6B6B; border: 1px solid rgba(255,107,107,0.4); }
    .alert-pill.high { background: rgba(245,180,97,0.15); color: #F5B461; border: 1px solid rgba(245,180,97,0.4); }
    .alert-pill.medium { background: rgba(94,197,255,0.15); color: #5EC5FF; border: 1px solid rgba(94,197,255,0.4); }
    .alert-pill.low { background: rgba(120,180,255,0.12); color: #94B5FF; border: 1px solid rgba(120,180,255,0.3); }
    .stDataFrame, .stTable { background: transparent; }
    section[data-testid="stSidebar"] {
        background: #0d1530;
        border-right: 1px solid rgba(120, 180, 255, 0.15);
    }
</style>
"""

PLOTLY_TEMPLATE = "plotly_dark"
PLOTLY_COLORWAY = [
    "#5EC5FF",
    "#4ECDC4",
    "#F5B461",
    "#FF6B6B",
    "#9D8DF1",
    "#94B5FF",
    "#7BD389",
]

STATUS_COLORS = {
    "Success": "#4ECDC4",
    "Failed": "#FF6B6B",
    "Partial Success": "#F5B461",
    "Running": "#5EC5FF",
    "Retried": "#9D8DF1",
}


def _styled_figure(fig: go.Figure, height: int = 360) -> go.Figure:
    fig.update_layout(
        template=PLOTLY_TEMPLATE,
        colorway=PLOTLY_COLORWAY,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=10, r=10, t=40, b=10),
        height=height,
        font=dict(color="#E5ECF6", size=12),
    )
    return fig


# ---------------------------------------------------------------------------
# Data ingest (cached)
# ---------------------------------------------------------------------------


@st.cache_data(show_spinner=False)
def _load_data():
    df = load_workflow_data()
    return df, get_filter_options(df)


def _metric_card(label: str, value: str, delta: str = "", tone: str = "") -> str:
    delta_html = (
        f'<div class="metric-delta {tone}">{delta}</div>' if delta else ""
    )
    return (
        '<div class="metric-card">'
        f'<div class="metric-label">{label}</div>'
        f'<div class="metric-value">{value}</div>'
        f"{delta_html}"
        "</div>"
    )


def _format_int(n: int | float) -> str:
    return f"{int(n):,}"


# ---------------------------------------------------------------------------
# UI
# ---------------------------------------------------------------------------


def render_header() -> None:
    st.markdown(
        '<div class="ops-header">'
        '<p class="ops-title">🛰️ ACME Horizon — ETL Orchestration Ops Center</p>'
        '<p class="ops-subtitle">Enterprise pipeline monitoring · SLA telemetry · '
        "Alerting & retry intelligence</p>"
        "</div>",
        unsafe_allow_html=True,
    )


def render_filters(filter_options) -> dict:
    st.sidebar.markdown("### 🔎 Operational Filters")
    domains = st.sidebar.multiselect(
        "Business Domain", filter_options["business_domain"]
    )
    sources = st.sidebar.multiselect(
        "Source System", filter_options["source_system"]
    )
    statuses = st.sidebar.multiselect(
        "Pipeline Status", filter_options["pipeline_status"]
    )
    orchestrators = st.sidebar.multiselect(
        "Orchestrator Type", filter_options["orchestrator_type"]
    )
    environments = st.sidebar.multiselect(
        "Environment", filter_options["environment"]
    )
    st.sidebar.markdown("---")
    st.sidebar.caption("Filters apply to every metric, chart, table and export.")
    return {
        "business_domains": domains,
        "source_systems": sources,
        "pipeline_statuses": statuses,
        "orchestrators": orchestrators,
        "environments": environments,
    }


def render_top_metrics(metrics: dict, alerts: dict, health: float) -> None:
    cards = [
        ("Total Pipeline Runs", _format_int(metrics["total_runs"]), f"{metrics['running_jobs']} currently running", ""),
        (
            "Failed Jobs",
            _format_int(metrics["failed_jobs"]),
            f"{100 - metrics['success_rate_pct']:.1f}% failure rate",
            "critical" if metrics["failed_jobs"] else "success",
        ),
        (
            "SLA Breaches",
            _format_int(metrics["sla_breaches"]),
            f"{metrics['retry_jobs']} jobs retried",
            "warning" if metrics["sla_breaches"] else "success",
        ),
        (
            "Avg Data Quality",
            f"{metrics['avg_data_quality']:.1f}",
            "Composite quality score",
            "success" if metrics["avg_data_quality"] >= 90 else "warning",
        ),
        (
            "Active Alerts",
            _format_int(alerts["TOTAL"]),
            f"{alerts['CRITICAL']} critical · {alerts['HIGH']} high",
            "critical" if alerts["CRITICAL"] else "warning" if alerts["HIGH"] else "success",
        ),
        (
            "Pipeline Health",
            f"{health:.1f}",
            "Composite health index",
            "success" if health >= 85 else "warning" if health >= 70 else "critical",
        ),
    ]
    cols = st.columns(len(cards))
    for col, (label, value, delta, tone) in zip(cols, cards):
        col.markdown(_metric_card(label, value, delta, tone), unsafe_allow_html=True)


def render_status_and_failures(df) -> None:
    left, right = st.columns([1, 1])

    with left:
        st.markdown('<div class="section-title">Pipeline Status Distribution</div>', unsafe_allow_html=True)
        status_df = pipeline_status_distribution(df)
        if status_df.empty:
            st.info("No pipeline runs match the current filters.")
        else:
            fig = px.bar(
                status_df,
                x="pipeline_status",
                y="job_count",
                color="pipeline_status",
                color_discrete_map=STATUS_COLORS,
                text="job_count",
            )
            fig.update_traces(textposition="outside")
            fig.update_layout(showlegend=False, xaxis_title="", yaxis_title="Job Count")
            st.plotly_chart(_styled_figure(fig), use_container_width=True)

    with right:
        st.markdown('<div class="section-title">Failed Records by Business Domain</div>', unsafe_allow_html=True)
        domain_df = failed_records_by_domain(df)
        if domain_df.empty:
            st.info("No failure records to display.")
        else:
            fig = go.Figure()
            fig.add_bar(
                x=domain_df["business_domain"],
                y=domain_df["records_failed"],
                name="Failed Records",
                marker_color="#FF6B6B",
            )
            fig.add_bar(
                x=domain_df["business_domain"],
                y=domain_df["records_rejected"],
                name="Rejected Records",
                marker_color="#F5B461",
            )
            fig.update_layout(
                barmode="stack",
                xaxis_title="",
                yaxis_title="Records",
                legend=dict(orientation="h", yanchor="bottom", y=1.02),
            )
            st.plotly_chart(_styled_figure(fig), use_container_width=True)


def render_sla_and_duration(df) -> None:
    left, right = st.columns([1, 1])

    with left:
        st.markdown('<div class="section-title">SLA Breach Trend</div>', unsafe_allow_html=True)
        trend_df = sla_breach_trend(df)
        if trend_df.empty or trend_df["sla_breaches"].sum() == 0:
            st.info("No SLA breaches in the current selection.")
        else:
            fig = go.Figure()
            fig.add_bar(
                x=trend_df["execution_month"],
                y=trend_df["sla_breaches"],
                name="SLA Breaches",
                marker_color="#FF6B6B",
            )
            fig.add_trace(
                go.Scatter(
                    x=trend_df["execution_month"],
                    y=trend_df["breach_rate_pct"],
                    name="Breach Rate %",
                    mode="lines+markers",
                    yaxis="y2",
                    line=dict(color="#F5B461", width=3),
                    marker=dict(size=8),
                )
            )
            fig.update_layout(
                xaxis_title="Execution Month",
                yaxis=dict(title="Breach Count"),
                yaxis2=dict(
                    title="Breach Rate %", overlaying="y", side="right", range=[0, 100]
                ),
                legend=dict(orientation="h", yanchor="bottom", y=1.02),
            )
            st.plotly_chart(_styled_figure(fig), use_container_width=True)

    with right:
        st.markdown('<div class="section-title">Execution Duration vs. SLA Target</div>', unsafe_allow_html=True)
        duration_df = execution_duration_analysis(df)
        if duration_df.empty:
            st.info("No execution telemetry available.")
        else:
            fig = go.Figure()
            fig.add_bar(
                x=duration_df["business_domain"],
                y=duration_df["avg_duration_minutes"],
                name="Avg Duration (min)",
                marker_color="#5EC5FF",
            )
            fig.add_bar(
                x=duration_df["business_domain"],
                y=duration_df["avg_sla_target_minutes"],
                name="Avg SLA Target (min)",
                marker_color="#4ECDC4",
            )
            fig.update_layout(
                barmode="group",
                xaxis_title="",
                yaxis_title="Minutes",
                legend=dict(orientation="h", yanchor="bottom", y=1.02),
            )
            st.plotly_chart(_styled_figure(fig), use_container_width=True)


def render_resource_and_failures(df) -> None:
    left, right = st.columns([1, 1])

    with left:
        st.markdown('<div class="section-title">Resource Utilization Trend</div>', unsafe_allow_html=True)
        util_df = resource_utilization_trend(df)
        if util_df.empty:
            st.info("No resource telemetry available.")
        else:
            fig = px.line(
                util_df,
                x="execution_date",
                y="avg_utilization_pct",
                color="orchestrator_type",
                markers=True,
            )
            fig.update_traces(line=dict(width=2.4))
            fig.update_layout(
                xaxis_title="Execution Date",
                yaxis_title="Avg Resource Utilization %",
                yaxis=dict(range=[0, 105]),
                legend=dict(orientation="h", yanchor="bottom", y=1.02),
            )
            st.plotly_chart(_styled_figure(fig), use_container_width=True)

    with right:
        st.markdown('<div class="section-title">Top Failure Reasons</div>', unsafe_allow_html=True)
        reasons_df = failure_reason_breakdown(df)
        if reasons_df.empty:
            st.info("No failure reasons captured for current selection.")
        else:
            fig = px.bar(
                reasons_df.head(10),
                x="occurrences",
                y="failure_reason",
                orientation="h",
                color="occurrences",
                color_continuous_scale=["#5EC5FF", "#FF6B6B"],
            )
            fig.update_layout(
                xaxis_title="Occurrences",
                yaxis_title="",
                yaxis=dict(autorange="reversed"),
                coloraxis_showscale=False,
            )
            st.plotly_chart(_styled_figure(fig), use_container_width=True)


def render_orchestrator_view(df) -> None:
    st.markdown('<div class="section-title">Orchestrator Throughput & Reliability</div>', unsafe_allow_html=True)
    orch_df = orchestrator_throughput(df)
    if orch_df.empty:
        st.info("No orchestrator telemetry available.")
        return
    cols = st.columns(len(orch_df))
    for col, (_, row) in zip(cols, orch_df.iterrows()):
        delta = f"{row['successful_runs']}/{row['total_runs']} successful"
        tone = "success" if row["success_rate_pct"] >= 90 else "warning"
        col.markdown(
            _metric_card(
                f"{row['orchestrator_type']} · success",
                f"{row['success_rate_pct']:.1f}%",
                delta,
                tone,
            ),
            unsafe_allow_html=True,
        )


def render_alerts_and_tables(df) -> None:
    st.markdown('<div class="section-title">Operational Tables</div>', unsafe_allow_html=True)
    tab_failed, tab_alerts, tab_retry, tab_dq = st.tabs(
        [
            "❌ Failed Pipelines",
            "🚨 Active Alerts",
            "🔁 Retry Queue",
            "🧪 Low Quality Jobs",
        ]
    )

    with tab_failed:
        failed_df = failed_pipelines(df)
        st.caption(f"{len(failed_df)} failed or partial-success runs.")
        if failed_df.empty:
            st.success("No failed pipeline executions in the current selection.")
        else:
            display_cols = [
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
                "records_failed",
                "data_quality_score",
                "failure_reason",
                "data_owner",
            ]
            st.dataframe(
                failed_df[display_cols],
                use_container_width=True,
                hide_index=True,
            )

    with tab_alerts:
        alerts_df = active_alerts(df)
        st.caption(f"{len(alerts_df)} alerts currently active.")
        if alerts_df.empty:
            st.success("No active alerts. All systems nominal.")
        else:
            st.dataframe(alerts_df, use_container_width=True, hide_index=True)

    with tab_retry:
        retry_df = retry_queue(df)
        st.caption(f"{len(retry_df)} jobs have one or more retry attempts.")
        if retry_df.empty:
            st.success("Retry queue is clear.")
        else:
            display_cols = [
                "job_id",
                "pipeline_name",
                "business_domain",
                "orchestrator_type",
                "environment",
                "pipeline_status",
                "retry_count",
                "execution_duration_minutes",
                "sla_target_minutes",
                "failure_reason",
                "data_owner",
            ]
            st.dataframe(
                retry_df[display_cols],
                use_container_width=True,
                hide_index=True,
            )

    with tab_dq:
        low_df = low_quality_jobs(df)
        st.caption(f"{len(low_df)} jobs with data quality score below threshold.")
        if low_df.empty:
            st.success("All jobs are above the data quality threshold.")
        else:
            display_cols = [
                "job_id",
                "pipeline_name",
                "business_domain",
                "execution_date",
                "data_quality_score",
                "records_failed",
                "records_rejected",
                "pipeline_status",
                "data_owner",
            ]
            st.dataframe(
                low_df[display_cols],
                use_container_width=True,
                hide_index=True,
            )


def render_summary_strip(df) -> None:
    sla_summary = sla_utilization_summary(df)
    retry = retry_summary(df)

    cards = [
        (
            "Avg SLA Utilization",
            f"{sla_summary['avg_sla_utilization_pct']:.1f}%",
            f"{sla_summary['approaching_breach']} runs ≥ 80% of SLA",
            "warning" if sla_summary["approaching_breach"] else "success",
        ),
        (
            "Retry Queue Depth",
            _format_int(retry["total_retried_jobs"]),
            f"Max retries: {retry['max_retry_count']}",
            "warning" if retry["total_retried_jobs"] else "success",
        ),
        (
            "Retried & Still Failing",
            _format_int(retry["still_failing_after_retry"]),
            "Jobs needing manual triage",
            "critical" if retry["still_failing_after_retry"] else "success",
        ),
        (
            "Avg Resource Utilization",
            f"{compute_top_metrics(df)['avg_resource_utilization_pct']:.1f}%",
            "Across all orchestrators",
            "",
        ),
    ]
    cols = st.columns(len(cards))
    for col, (label, value, delta, tone) in zip(cols, cards):
        col.markdown(_metric_card(label, value, delta, tone), unsafe_allow_html=True)


def render_exports(df) -> None:
    st.markdown('<div class="section-title">📤 Operational Reports</div>', unsafe_allow_html=True)
    sla_df = build_sla_breach_report(df)
    failed_df = build_failed_jobs_report(df)
    retry_df = build_retry_pipeline_queue(df)

    col1, col2, col3 = st.columns(3)
    col1.download_button(
        label=f"⬇️ sla_breach_report.csv ({len(sla_df)})",
        data=dataframe_to_csv_bytes(sla_df),
        file_name="sla_breach_report.csv",
        mime="text/csv",
        use_container_width=True,
        disabled=sla_df.empty,
    )
    col2.download_button(
        label=f"⬇️ failed_jobs_summary.csv ({len(failed_df)})",
        data=dataframe_to_csv_bytes(failed_df),
        file_name="failed_jobs_summary.csv",
        mime="text/csv",
        use_container_width=True,
        disabled=failed_df.empty,
    )
    col3.download_button(
        label=f"⬇️ retry_pipeline_queue.csv ({len(retry_df)})",
        data=dataframe_to_csv_bytes(retry_df),
        file_name="retry_pipeline_queue.csv",
        mime="text/csv",
        use_container_width=True,
        disabled=retry_df.empty,
    )


def render_breach_breakdown(df) -> None:
    st.markdown('<div class="section-title">SLA Breach Breakdown by Domain</div>', unsafe_allow_html=True)
    breach_df = sla_breaches_by_domain(df)
    failure_df = failure_trend(df)

    left, right = st.columns([1, 1])
    with left:
        if breach_df.empty:
            st.info("No SLA breaches across business domains for the current filters.")
        else:
            fig = px.bar(
                breach_df,
                x="business_domain",
                y="breach_rate_pct",
                color="business_domain",
                text="sla_breaches",
                hover_data=["total_runs", "sla_breaches"],
            )
            fig.update_traces(textposition="outside")
            fig.update_layout(
                showlegend=False,
                xaxis_title="",
                yaxis_title="Breach Rate %",
                yaxis=dict(range=[0, max(50, breach_df["breach_rate_pct"].max() * 1.2)]),
            )
            st.plotly_chart(_styled_figure(fig), use_container_width=True)

    with right:
        if failure_df.empty:
            st.info("No failure trend data available.")
        else:
            fig = go.Figure()
            fig.add_bar(
                x=failure_df["execution_month"],
                y=failure_df["failed_runs"],
                name="Failed",
                marker_color="#FF6B6B",
            )
            fig.add_bar(
                x=failure_df["execution_month"],
                y=failure_df["partial_runs"],
                name="Partial Success",
                marker_color="#F5B461",
            )
            fig.update_layout(
                barmode="stack",
                xaxis_title="Execution Month",
                yaxis_title="Failure Count",
                legend=dict(orientation="h", yanchor="bottom", y=1.02),
            )
            st.plotly_chart(_styled_figure(fig), use_container_width=True)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    st.markdown(OPS_CENTER_CSS, unsafe_allow_html=True)
    render_header()

    df_all, filter_options = _load_data()
    filters = render_filters(filter_options)
    df = apply_filters(df_all, **filters)

    if df.empty:
        st.warning("No pipeline executions match the selected filters. Adjust filters to continue.")
        return

    metrics = compute_top_metrics(df)
    alerts = alerts_summary(df)
    health = pipeline_health_score(df)

    render_top_metrics(metrics, alerts, health)
    st.markdown("&nbsp;", unsafe_allow_html=True)
    render_summary_strip(df)
    st.markdown("&nbsp;", unsafe_allow_html=True)

    render_status_and_failures(df)
    render_sla_and_duration(df)
    render_resource_and_failures(df)
    render_breach_breakdown(df)
    render_orchestrator_view(df)

    st.markdown("---")
    render_alerts_and_tables(df)

    st.markdown("---")
    render_exports(df)

    st.caption(
        "ACME Horizon · ETL Orchestration Ops Center · "
        f"Showing {len(df):,} of {len(df_all):,} pipeline executions"
    )


if __name__ == "__main__":
    main()
