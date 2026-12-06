# Medallion Fraud Detection & Loss Prevention Pipeline

An end-to-end, production-grade **Lakeflow Declarative Pipeline** (`beestats_medallion_pipeline`) built using declarative Python (`pyspark.pipelines`) on Databricks Unity Catalog (`workspace` catalog) and Serverless compute to incrementally ingest, clean, score, and visualize point-of-sale (POS) transactional anomalies across **2.14M+ restaurant checks** without requiring ground-truth fraud labels.

The architecture pairs two complementary detection engines—an explainable **Rule-Based Risk Decision Tree** (catching known domain fraud patterns) and an unsupervised **Isolation Forest** (catching unknown statistical outliers)—with native `@dp.expect` data quality rules, quarantine tables, SQL & job alerts, and an interactive AI/BI loss-prevention dashboard.

## Architecture Overview

```text
┌─────────────────────────────────────────────────────────────────────────┐
│         LAKEFLOW DECLARATIVE PIPELINE (beestats_medallion_pipeline)     │
│                    Serverless Compute · Unity Catalog                   │
└─────────────────────────────────────────────────────────────────────────┘
                                     │
    ┌────────────────────────────────┼────────────────────────────────┐
    │                                │                                │
    ▼                                ▼                                ▼
┌───────────────┐            ┌───────────────┐            ┌───────────────┐
│    BRONZE     │ ─────────► │    SILVER     │ ─────────► │     GOLD      │
│ Auto Loader & │            │ Streaming Tbl │            │ Materialized  │
│ Streaming Tbl │            │ & @dp.expect  │            │     Views     │
└───────────────┘            └───────────────┘            └───────────────┘
        ▲                            │                            │
        │                            ▼                            ▼
┌───────────────┐            ┌───────────────┐            ┌───────────────┐
│  UC Volumes   │            │ Quarantine,   │            │ AI/BI         │
│ (/rawlanding) │            │ Decision Tree │            │ Dashboard     │
│               │            │ & Iso. Forest │            │               │
└───────────────┘            └───────────────┘            └───────────────┘
```

### Automated Daily Execution Flow

```text
┌──────────────────┐   ┌──────────────────┐   ┌──────────────────┐   ┌──────────────────┐
│   5:00 AM Job    │──►│   Auto Loader    │──►│ Silver Hygiene & │──►│  Gold Views, BI  │
│ (America/Mexico_ │   │ (Incremental     │   │ Decision Tree    │   │  & 7:00 AM SQL   │
│  City TZ)        │   │  Text + JSON)    │   │ + Quarantine     │   │  DQ Alerts       │
└──────────────────┘   └──────────────────┘   └──────────────────┘   └──────────────────┘
```

## Repository Structure

```text
databricks-data-pipeline/
├── .gitignore
├── README.md
├── resources/
│   ├── jobs/
│   │   └── daily_orchestration_job.yml                 # 5:00 AM daily Lakeflow Job
│   └── pipeline/
│       └── beestats_medallion_pipeline.json            # Lakeflow Declarative Pipeline export
└── src/
    ├── models/
    │   ├── risk_decision_tree.py                       # Pure rule-based risk classification module
    │   ├── Risk Decision Tree Graph.ipynb              # Matplotlib decision tree & worked example
    │   ├── isolation_forest.py                         # Unsupervised Isolation Forest module
    │   └── Isolation_Forest_Training.ipynb             # Model training, MLflow logging & Gold scoring
    └── transformations/
        ├── bronze/
        │   ├── bronze_ingestion.py                     # Auto Loader raw ingestion → workspace.bronze
        │   └── Applebees_Pipeline_bronze_documentation.ipynb
        ├── silver/
        │   ├── silver_transformations.py               # Cleaning, fraud rules, tree scoring → workspace.silver
        │   └── Applebees_Pipeline_silver_documentation.ipynb
        └── gold/
            ├── gold_aggregations.py                    # Gold Materialized Views & DQ invariants → workspace.gold
            ├── Applebees Fraud Analytics Dashboard.lvdash.json
            └── Applebees_Pipeline_gold_documentation.ipynb
```

## Platform & Dataset Scale

* **Compute & Governance:** Databricks Serverless Compute with Unity Catalog (`workspace` catalog across `bronze`, `silver`, and `gold` schemas).
* **Pipeline Configuration:** `beestats_medallion_pipeline` imports four explicit Python libraries (`bronze_ingestion.py`, `risk_decision_tree.py`, `silver_transformations.py`, and `gold_aggregations.py`) so non-code assets such as `.lvdash.json` remain cleanly isolated.
* **Source Volumes:** Raw multi-line POS JSON exports landed in `/Volumes/workspace/bronze/rawlanding/` spanning **115 daily check files** (`2026-04-28` to `2026-08-20`, ~71–168 MB per file) plus four reference dimensions:
  * **Checks:** `2,142,846` rows (`0` duplicate keys, `0` null primary keys)
  * **Child Arrays:** `24,218,093` sold items · `2,167,410` tax records · `1,875,426` payments · `202,540` discounts · `152,044` voids
  * **Dimensions:** `156,975` employees · `16,697` menu items · `185` store locations · `23` revenue centers

---

## Medallion Architecture & Detection Engines

### 1. Bronze Layer (`src/transformations/bronze/bronze_ingestion.py` → `workspace.bronze`)
* **Incremental Auto Loader Ingestion (`cloudFiles`):** Streams raw POS JSON logs and reference datasets incrementally into **Streaming Tables (`@dp.table`)**, preserving source file metadata and checkpoint state so only newly landed files are processed on each run.
* **Memory-Safe Parsing & Array Explosion:** Multi-line JSON files exceeding ~85 MB can trigger out-of-memory errors when parsed whole on Serverless Photon. Bronze solves this via `cloudFiles.format="text"`, `maxFilesPerTrigger=5`, and 16 MB partition sizing paired with an explicitly pinned `from_json()` schema—exploding nested arrays (`Discounts`, `ItemsSold`, `Payments`, `Tax`, `Voids`) into **5 child Streaming Tables** alongside `checks` and **4 dimension tables**.

### 2. Silver Layer (`src/transformations/silver/silver_transformations.py` → `workspace.silver`)
Enforces composite primary-key uniqueness on `(LocationId, BusinessDate, Id)`, standardizes Spark `TimestampType` and `DateType` schemas, trims strings, drops 100%-null columns, fills baseline numerical nulls with `0`, derives 12 behavioral features, and publishes **13 Silver datasets** (`checks`, `suspect_fraud_checks`, `employee_discount_summary`, `quarantine_bad_data`, 5 child pass-through tables, and 4 dimensions).

#### Active Fraud Hypotheses
Every check is evaluated against domain-specific loss-prevention rules (with negative monetary amounts intentionally preserved as fraud signals rather than treated as schema errors):

| Flag | Severity | Rule Definition | Flagged Checks |
| :--- | :--- | :--- | ---: |
| **`a`** | **Critical** | **High-Value Excess Discount:** Payment $> \$100$ and discount ratio $> 25\%$ | `168` |
| **`b`** | Routine | **Low-Value Excess Discount:** Payment $< \$20$ and discount ratio $> 50\%$ | `32,647` |
| **`c`** | **Critical** | **Suspicious In-Store Check:** In-store (`RevenueCenterId = 1`), open $< 10\text{ min}$, party traffic $> 3$, with voids or discounts | `129` |
| **`d`** | **Critical** | **Negative Monetary Values:** Gratuity $< -\$20$, negative service charge, or sold item price $< -\$20$ | `31,226` |
| **`f`** | Routine | **Top-5% Discounter:** Discount applied by an employee above the 95th percentile of total discount volume | `44,914` |

*(Note: Hypothesis `e`—irregular hours between 2:00–7:00 AM—was left out because only `0.16%` of checks were flagged by it and only `$92` were at risk, making it statistically and financially irrelevant; actual suspect activity peaks between `16:00` and `19:00`.)*

### 3. Risk Decision Tree (`src/models/risk_decision_tree.py`)
A pure, side-effect-free classification module imported into Silver via `add_risk_columns(...)` to segment all **101,352 suspect checks** into explainable operational tiers (`risk_tier`, `risk_level`, `risk_score`, and human-readable `risk_reasons`):

1. **Base Tier (Flag Count):** `1` flag $\rightarrow$ **LOW** · `2–3` flags $\rightarrow$ **MEDIUM** · `4–5` flags $\rightarrow$ **HIGH**.
2. **Severity Escalation:** Triggering any **Critical** hypothesis (`a`, `c`, or `d`) bumps the tier by `+1`.
3. **Contextual Corroborators (5 Escalators):** Single escalators remain informational (`+0` bump), while corroborating signals escalate risk (`2–3` escalators $\rightarrow$ `+1` tier; `4+` escalators $\rightarrow$ `+2` tiers, capped at **HIGH**):
   * **Big Check:** Payment $> 1.5\times$ the store's average ticket size.
   * **Heavy Comping:** Combined discounts and voids $\ge 50\%$ of check payment.
   * **Final Hour:** Closed within the store's final 60 operating minutes of the day.
   * **Repeat Offender:** Top-5% discounter with $\ge 3$ checks flagged by hypotheses `a–d` in the trailing 7 days.
   * **Manager Override:** Manager personally applied a void (`Voids.ManagerId`) or a `MANAGER`-type discount.

| Risk Tier | Suspect Checks | Share of Suspects | Operational Action |
| :--- | ---: | ---: | :--- |
| **LOW** | `50,521` | `49.8%` | Routine operational exception / coaching |
| **MEDIUM** | `40,457` | `39.9%` | Store manager verification |
| **HIGH** | `10,374` | `10.2%` | Immediate forensic audit |

### 4. Unsupervised Isolation Forest (`src/models/isolation_forest.py` + `Isolation_Forest_Training.ipynb`)
* **Complementary Outlier Detection:** Trained across **all 2,142,846 cleaned checks** (not just rule-flagged suspects) using median imputation and feature standardization to uncover subtle, multi-variable anomalies that no hard-coded rule anticipates.
* **Explainable Drivers & MLflow Governance:** Executed via `Isolation_Forest_Training.ipynb`, which logs parameters/artifacts to **MLflow** and writes `workspace.gold.check_anomaly_scores` with `anomaly_score`, `is_anomaly`, and top robust z-score `anomaly_drivers`—flagging **21,429 checks (`1.00%`)** within the calibrated anomaly band.

### 5. Gold Layer (`src/transformations/gold/gold_aggregations.py` → `workspace.gold`)
Consolidates Silver outputs using **Materialized Views (`@dp.materialized_view`)** so Lakeflow automatically manages multi-table joins and incremental refreshes:

| Table / View Name | Type | Purpose & Business Value |
| :--- | :--- | :--- |
| **`gold_employee_fraud_scorecard`** | Materialized View | Aggregates flag counts, dollars at risk, and `LOW / MEDIUM / HIGH` tiers per employee $\times$ location (`2,502` rows across `73,114` discount-attributed checks). |
| **`gold_location_loss_prevention_summary`** | Materialized View | Summarizes store and revenue-center anomaly counts and financial exposure to surface geographic outliers. |
| **`gold_hourly_anomaly_trends`** | Materialized View | Tracks anomaly frequency by location and hour of day (confirming peak suspect volume between `16:00` and `19:00`) to expose high-risk shift windows. |
| **`gold_suspect_check_details`** | Materialized View | 1:1 check-level audit table with full monetary context, risk scores, and human-readable `risk_reasons`. |
| **`gold_hybrid_watchlist`** | Materialized View | Combined rules + model watchlist: every check flagged by the decision-tree hypotheses **or** the Isolation Forest (`115,557` checks — `rules` 94,128 · `model` 14,205 · `both` 7,224), with fraud flags, risk columns, dollars at risk, and anomaly drivers on one row via `signal_source`. |
| **`dq_check_results`** | Materialized View | Evaluates **10 cross-layer data quality invariants** (all currently `PASS`) for automated daily alerting. |
| **`check_anomaly_scores`** | Delta Table | Full-population Isolation Forest scores and driver explanations generated by the training notebook. |

---

## Data Quality, Orchestration & Automated Alerts

* **Native Declarative Expectations & Quarantine:**
  * `@dp.expect_or_drop` (`valid_primary_keys` and `valid_business_date`) blocks malformed or out-of-window records from entering `workspace.silver.checks` while routing rejected rows into `workspace.silver.quarantine_bad_data` for engineering inspection.
  * Non-blocking expectations (`valid_risk_classification`, `valid_discount_summary`) monitor decision-tree and percentile contracts on every run.
* **Cross-Layer Invariants (`workspace.gold.dq_check_results`):** Continuously verifies Bronze $\leftrightarrow$ Silver row parity, empty quarantine status, referential integrity between suspect checks and parent checks, Gold aggregation parity, `100%` Isolation Forest score coverage, `0.5–2.0%` anomaly rate bounds, data freshness (`max(BusinessDate) = 2026-08-20`), and hybrid-watchlist parity (`gold_hybrid_watchlist` = exactly the union of both detection signals).
* **Scheduled Orchestration & Failure Notifications:**
  * Automated daily execution at **5:00 AM (`America/Mexico_City`)** via the orchestrating Lakeflow Job (`resources/jobs/daily_orchestration_job.yml`), resolving the full 30-table dependency DAG (`workspace.bronze` $\rightarrow$ `workspace.silver` $\rightarrow$ `workspace.gold`) with job-level email notifications on run failure.
* **Scheduled SQL Alerts (Daily at 7:00 AM):**
  * **`Applebees Pipeline DQ Failure`:** Fires immediately if any of the 10 cross-layer invariants fails.
  * **`Applebees Anomaly Scoring Out of Sync`:** Fires if new checks arrive without updated Isolation Forest scores.

## Loss Prevention AI/BI Dashboard

The interactive Databricks AI/BI Dashboard (`src/transformations/gold/Applebees Fraud Analytics Dashboard.lvdash.json`) connects directly to `workspace.gold` via a **Serverless SQL Warehouse** and spans **four operational pages**:
1. **Executive Overview:** Total exposure KPIs, suspect check breakdowns by `LOW / MEDIUM / HIGH` risk tier, and hourly anomaly trends (highlighting the `16:00–19:00` suspect peak).
2. **Employee Scorecard:** Operator-level risk rankings, repeat-offender flags, and total discount/void exposure.
3. **Location Loss Prevention:** Store-by-store and revenue-center exposure comparisons.
4. **High-Risk Review Queue:** Prioritized forensic queue surfacing the **Top 100 `HIGH`-risk checks** (sorted by `risk_score` with full `risk_reasons`) alongside the **Top 20 Isolation Forest outliers** and their statistical drivers.

## Setup & Reproduction

1. **Clone & Deploy Pipeline:** Import this repository via **Workspace $\rightarrow$ Create $\rightarrow$ Git folder**, then import `resources/pipeline/beestats_medallion_pipeline.json` (or create a Lakeflow Declarative Pipeline on Serverless compute publishing to `workspace` with `bronze_ingestion.py`, `risk_decision_tree.py`, `silver_transformations.py`, and `gold_aggregations.py`).
2. **Run Medallion Refresh:** Start a pipeline update to ingest `/Volumes/workspace/bronze/rawlanding/` via Auto Loader and materialize all Bronze, Silver, and Gold tables.
3. **Score Isolation Forest:** Open `src/models/Isolation_Forest_Training.ipynb` and run all cells to train the model, log the run to MLflow, and populate `workspace.gold.check_anomaly_scores`.
4. **Publish Dashboard & Alerts:** Open `src/transformations/gold/Applebees Fraud Analytics Dashboard.lvdash.json`, attach a **Serverless SQL Warehouse**, click **Publish**, and verify the **5:00 AM** Lakeflow Job (`resources/jobs/daily_orchestration_job.yml`), failure email notifications, and **7:00 AM** SQL alerts are active.

## Future Production Recommendations

* **Investigator Disposition Feedback Loop:** Capture store manager audit outcomes (`Confirmed Fraud`, `Policy Violation`, `False Positive`) inside Unity Catalog to continuously tune hypothesis thresholds and enable supervised model calibration.
* **Scheduled Batch Rescoring:** Automate `Isolation_Forest_Training.ipynb` (or a dedicated scoring task) inside the daily Lakeflow Job so newly ingested checks receive anomaly scores before the 7:00 AM sync alert runs.
* **Peak-Hour Loss Prevention Monitoring:** Focus automated store-manager shift alerts and audit staffing around the `16:00–19:00` dinner rush window where suspect POS activity concentrates.