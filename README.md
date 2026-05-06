# ACME Horizon — ETL Orchestration & Monitoring Platform

> An enterprise-grade operations center for monitoring, alerting on, and triaging
> ETL workflow executions across ACME Horizon's data platform.

---

## 📌 Project Overview

**ACME Horizon** runs hundreds of ETL pipelines per day across multiple
orchestrators (Airflow, Dagster, Prefect), source systems (SAP, Snowflake,
Salesforce, HubSpot, Databricks, BigQuery), and target warehouses (Snowflake,
BigQuery, Databricks, Redshift). The Data Platform team needed a single pane
of glass to:

- **Track** every pipeline execution across business domains and environments
- **Detect** SLA breaches, failures, and silent quality regressions
- **Alert** on-call engineers with severity-graded operational alerts
- **Triage** retried/failed jobs through a queueable operations console
- **Export** standardized incident-ready reports for downstream tooling

This repository delivers that operations center as a clean, modular Streamlit
application powered by Pandas + Plotly.

---

## 🏗️ ETL Orchestration Architecture

```
                      ┌────────────────────────────────────────────────┐
                      │              SOURCE SYSTEMS                    │
                      │  SAP · Snowflake · Salesforce · HubSpot ·      │
                      │  Databricks · BigQuery                         │
                      └───────────────┬────────────────────────────────┘
                                      │
                            ┌─────────┴─────────┐
                            │  ORCHESTRATORS    │
                            │  Airflow · Dagster│
                            │  · Prefect        │
                            └─────────┬─────────┘
                                      │
                      ┌───────────────┴────────────────┐
                      │     EXECUTION TELEMETRY        │
                      │ (etl_workflow_execution_*.csv) │
                      └───────────────┬────────────────┘
                                      │
            ┌─────────────────────────┴────────────────────────────┐
            │            ACME HORIZON OPS CENTER                   │
            │  ┌──────────────┐  ┌──────────────┐  ┌────────────┐  │
            │  │  Monitoring  │  │   Alerting   │  │  Reporting │  │
            │  │  - SLA       │  │  - Severity  │  │  - SLA CSV │  │
            │  │  - Health    │  │  - Routing   │  │  - Failed  │  │
            │  │  - Retries   │  │  - Pipelines │  │  - Retries │  │
            │  └──────────────┘  └──────────────┘  └────────────┘  │
            │             ▲                                        │
            │             └──── Streamlit Dashboard ──────────────►│
            └──────────────────────────────────────────────────────┘
                                      │
                            ┌─────────┴─────────┐
                            │  TARGET WAREHOUSES│
                            │  Snowflake ·      │
                            │  BigQuery ·       │
                            │  Databricks ·     │
                            │  Redshift         │
                            └───────────────────┘
```

The platform is read-only: it consumes execution telemetry emitted by the
orchestrators (in this repo, the `data/etl_workflow_execution_monitoring.csv`
flat file stands in for an event-driven feed) and surfaces it as actionable
operational intelligence.

---

## 🛡️ Monitoring Framework

The monitoring framework is split into four cooperating modules in
[`monitoring/`](./monitoring):

| Module | Responsibility |
| ------ | -------------- |
| [`sla_monitor.py`](./monitoring/sla_monitor.py) | Detects SLA breaches, breach trends, and "approaching breach" runs (>80% of SLA target). |
| [`pipeline_health.py`](./monitoring/pipeline_health.py) | Computes the composite Pipeline Health Score, surfaces failed and low-data-quality jobs, and tracks failure trends. |
| [`retry_engine.py`](./monitoring/retry_engine.py) | Builds the retry queue, tracks retry depth, and flags jobs that fail even after retry. |
| [`alert_manager.py`](./monitoring/alert_manager.py) | Generates severity-graded alerts (Critical / High / Medium / Low) for failures, SLA breaches, high rejection rates, and DQ regressions. |

### Alert taxonomy

| Severity | Trigger |
| -------- | ------- |
| **CRITICAL** | Pipeline status = `Failed` |
| **HIGH** | Pipeline status = `Partial Success`, SLA breach flag = Y, or DQ score below 50 |
| **MEDIUM** | Rejection rate ≥ 5% of records processed, or DQ score 50–79 |
| **LOW** | Reserved for future expansion |

### Pipeline Health Score

```
health = 0.4 × success_rate + 0.3 × sla_health + 0.3 × avg_data_quality
```

- `success_rate` — share of executions with status `Success`
- `sla_health` — share of runs that did **not** breach their SLA
- `avg_data_quality` — mean of `data_quality_score` across runs

A score ≥ 85 is "green", 70–84 "amber", below 70 "red".

---

## 🧰 Tech Stack

| Layer | Tool |
| ----- | ---- |
| Language | Python 3.10+ |
| UI | [Streamlit](https://streamlit.io) |
| Data | [Pandas](https://pandas.pydata.org) |
| Visualisation | [Plotly Express / Graph Objects](https://plotly.com/python/) |
| Data Source | `data/etl_workflow_execution_monitoring.csv` (180 executions of synthetic ACME Horizon telemetry) |

No external services, databases, or cloud dependencies — the app boots from
the included CSV.

---

## 📁 Project Structure

```
acme-etl-orchestration-platform/
│
├── data/
│   └── etl_workflow_execution_monitoring.csv   # 180 ETL execution records
│
├── app.py                                      # Streamlit operations center
├── requirements.txt
├── README.md
│
├── monitoring/
│   ├── __init__.py
│   ├── sla_monitor.py                          # SLA breach detection & trends
│   ├── pipeline_health.py                      # Health score, failure trends
│   ├── retry_engine.py                         # Retry queue + diagnostics
│   └── alert_manager.py                        # Severity-graded alert engine
│
└── utils/
    ├── __init__.py
    ├── data_loader.py                          # CSV ingest + filter helpers
    ├── analytics.py                            # Chart-ready aggregations
    ├── reporting.py                            # CSV report builders + serializers
    └── metrics.py                              # Top-line KPIs
```

---

## ⚙️ Setup Guide

### 1. Clone & enter

```bash
git clone https://github.com/acme-horizon/acme-etl-orchestration-platform.git
cd acme-etl-orchestration-platform
```

### 2. Create a virtual environment

```bash
python -m venv .venv
source .venv/bin/activate     # macOS / Linux
# .venv\Scripts\activate      # Windows
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Run the operations center

```bash
streamlit run app.py
```

The dashboard launches at [http://localhost:8501](http://localhost:8501).

### 5. (Optional) Use your own telemetry

Drop a CSV with the same schema as
`data/etl_workflow_execution_monitoring.csv` into the `data/` folder and update
`DATA_PATH` in [`utils/data_loader.py`](./utils/data_loader.py).

---

## 📊 Dashboard Capabilities

### Top metrics
- Total Pipeline Runs
- Failed Jobs
- SLA Breaches
- Avg Data Quality Score
- Active Alerts (with severity split)
- Composite Pipeline Health Score
- Avg SLA Utilization, Retry Queue Depth, Avg Resource Utilization

### Charts
- Pipeline Status Distribution
- SLA Breach Trends (count + breach rate dual axis)
- Execution Duration vs. SLA Target by Domain
- Failed Records by Domain (failed + rejected, stacked)
- Resource Utilization Trends by Orchestrator
- Top Failure Reasons
- SLA Breach Breakdown by Domain
- Failure Trend (Failed vs. Partial Success)

### Operational tables
- ❌ Failed Pipelines
- 🚨 Active Alerts (severity-graded)
- 🔁 Retry Queue
- 🧪 Low Quality Jobs (DQ < 80)

### Filters
- Business Domain
- Source System
- Pipeline Status
- Orchestrator Type
- Environment

### Exports
- `sla_breach_report.csv`
- `failed_jobs_summary.csv`
- `retry_pipeline_queue.csv`

All exports honour the active dashboard filters.

---

## 🖼️ Screenshots

> Screenshots from a local run with the bundled synthetic dataset.
> Replace these with rendered captures of your environment.

| | |
| --- | --- |
| ![Top metrics](docs/screenshots/top_metrics.png) | ![SLA breach trend](docs/screenshots/sla_breach_trend.png) |
| ![Failed records by domain](docs/screenshots/failed_records_by_domain.png) | ![Active alerts table](docs/screenshots/active_alerts.png) |

_Save your local captures into `docs/screenshots/` to wire up the gallery
above._

---

## 🧪 Verifying the Setup

```bash
python -c "from utils import load_workflow_data, compute_top_metrics; \
print(compute_top_metrics(load_workflow_data()))"
```

You should see a dictionary of top-line metrics. If imports fail, ensure you
installed the requirements into your active virtual environment.

---

## 🛠️ Extending the Platform

- **New alert rule?** Add another branch inside
  [`monitoring/alert_manager.py`](./monitoring/alert_manager.py) under
  `generate_alerts`.
- **New chart?** Build the aggregation in
  [`utils/analytics.py`](./utils/analytics.py) and a render block inside
  [`app.py`](./app.py).
- **New report?** Add a builder in
  [`utils/reporting.py`](./utils/reporting.py) and wire a download button into
  `render_exports`.

---

## 📜 License

Internal ACME Horizon use. All synthetic data; no production identifiers.
