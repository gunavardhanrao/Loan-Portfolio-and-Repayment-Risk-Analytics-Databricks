# Loan Portfolio & Repayment Risk Analytics on Databricks

![Project cover](architecture/Banking%20Loan%20Analytics%20on%20Databricks.png)

![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621) ![PySpark](https://img.shields.io/badge/PySpark-Data%20Engineering-E25A1C) ![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Storage-00ADD8) ![SQL](https://img.shields.io/badge/SQL-Analytics-4479A1) ![Validation](https://img.shields.io/badge/Validation-53%2F53%20Passed-238636)

## Project Overview

An end-to-end banking data engineering and analytics project built on Databricks Free Edition. The solution transforms synthetic customer, loan, repayment and collection data into validated analytical datasets and interactive business intelligence dashboards using Medallion Architecture.

### Business Problem

A retail bank needs a consolidated view of loan disbursements, repayment performance, overdue exposure and collection agent effectiveness across Hyderabad, Kolkata and Ahmedabad. Inconsistent source records and fragmented datasets make reliable reporting difficult.

The project addresses this through incremental-capable file ingestion, data quality rules, rejection handling, financial reconciliation and orchestrated dashboard refreshes.

## Project Highlights

| Metric | Result |
|---|---:|
| Source datasets | 4 |
| Raw records | 6,043 |
| Valid records | 5,849 (96.79%) |
| Rejected records | 194 (3.21%) |
| Bronze streaming tables | 4 |
| Silver materialized views | 12 |
| Gold materialized views | 4 |
| Silver validation rules | 37 |
| Automated validation checks | 53/53 passed |
| Dashboard pages | 3 |
| Successful workflow duration | 4m 35s |

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks & Unity Catalog | Lakehouse platform, governance and storage organization |
| Auto Loader | Incremental-capable CSV ingestion |
| PySpark & Spark SQL | Transformations, aggregation and validation |
| Delta Lake | Reliable table storage |
| Lakeflow Spark Declarative Pipelines | Dependency-aware streaming tables and materialized views |
| Lakeflow Jobs | Workflow orchestration and file arrival trigger configuration |
| Databricks AI/BI Dashboards | Interactive business reporting |

## Architecture

```mermaid
flowchart LR
    A[Four CSV datasets] --> B[Unity Catalog Volume]
    B --> C[Auto Loader]
    C --> D[Bronze: 4 streaming tables]
    D --> E[Silver: 4 validated views]
    E --> F[4 valid views]
    E --> G[4 rejected views]
    F --> H[Gold: 4 analytical views]
    H --> I[AI/BI Dashboard]
```

![Implemented pipeline DAG](screenshots/02_medallion_pipeline_dag.png)

### Source Data

All datasets are synthetic and intended for educational use. The reporting snapshot is 30 June 2026.

| Dataset | Raw | Valid | Rejected |
|---|---:|---:|---:|
| [Customers](data/customers.csv) | 610 | 568 | 42 |
| [Loans](data/loans.csv) | 685 | 640 | 45 |
| [Repayments](data/repayments.csv) | 4,241 | 4,162 | 79 |
| [Collections](data/collections.csv) | 507 | 479 | 28 |
| **Total** | **6,043** | **5,849** | **194** |

## Pipeline Implementation

### Bronze — Raw Ingestion

[bronze.py](pipelines/bronze.py) ingests four CSV files using Auto Loader, preserves raw source values and adds ingestion timestamps and source file paths. The four streaming tables provide a traceable foundation for downstream processing.

![Landing volume](screenshots/01_source_data_landing.png)

### Silver — Cleaning, Validation and Rejection Handling

[silver.py](pipelines/silver.py) standardizes text, safely converts dates and numeric fields, checks mandatory fields, detects duplicate primary keys and applies business rules, including repayment status consistency.

Each source produces a validated view, a valid view and a rejected view. Rejected records retain validation reasons for investigation; multiple rule failures can be recorded against a single row.

![Bronze to Silver reconciliation](screenshots/03_bronze_silver_reconciliation.png)

![Rejection analysis](screenshots/04_rejection_reason_analysis.png)

### Gold — Business Analytics

[gold.py](pipelines/gold.py) creates four analytical materialized views:

| View | Analytical purpose |
|---|---|
| `gold_portfolio_summary` | Monthly disbursement, branch and loan type performance |
| `gold_repayment_performance` | EMI status, collections, outstanding amounts and repayment KPIs |
| `gold_overdue_aging` | Overdue exposure by aging bucket, branch, loan type and credit band |
| `gold_collection_performance` | Agent and branch-level contact outcomes and effectiveness |

Unmatched relationships are retained in applicable Gold outputs using unknown categories rather than silently dropping records. Overall percentage KPIs are calculated from underlying totals, not simple averages of group percentages.

## Automated Data Quality and Reconciliation

The [validation notebook](notebooks/02_Banking_Data_Validation.py) implements assertion-based checks that can fail the workflow when validation does not pass.

| Validation category | Passed checks |
|---|---:|
| Required table existence | 20 |
| Bronze-to-Silver reconciliation | 4 |
| Primary key integrity | 4 |
| Silver-to-Gold reconciliation | 5 |
| Financial amount reconciliation | 5 |
| Repayment status reconciliation | 4 |
| Overall KPI accuracy | 4 |
| Group-level KPI accuracy | 4 |
| Unknown category reconciliation | 3 |
| **Total** | **53/53** |

![Validation summary](screenshots/06_automated_validation_summary.png)

Financial reconciliation returned zero differences at the tested two-decimal precision across all five financial metrics.

![Financial reconciliation](screenshots/05_financial_amount_reconciliation.png)

The checks establish consistency for the tested metrics and rules, not a guarantee that every possible data quality issue has been eliminated.

## Business Insights

| Metric | Validated result |
|---|---:|
| Total loans | 640 |
| Active / closed / defaulted loans | 601 / 13 / 26 |
| Defaulted loan share | 4.06% |
| Total disbursed | ₹82.76 crore |
| Total EMIs due | 4,162 |
| Total EMI amount due | ₹13.49 crore |
| Total collected | ₹11.68 crore |
| Outstanding scheduled EMI amount | ₹1.81 crore |
| On-time repayment rate | 73.62% |
| Collection efficiency | 86.59% |
| Overdue loans | 254 |
| Unpaid or partially paid EMIs | 601 |
| Overdue exposure aged over 90 days | 76.55% |
| Collection contacts | 479 |
| Resolution rate | 23.38% |
| Engagement rate | 57.41% |

### Key Findings

- **Repayment risk:** 475 EMIs were overdue and 126 were partially paid. Another 497 were fully paid late, while 3,064 were paid on time.
- **Aging concentration:** Approximately ₹1.39 crore of overdue exposure is concentrated in the over-90-day bucket, suggesting a priority segment for collection review.
- **Collection effectiveness:** 23.38% of contacts recorded a PAID outcome, while 57.41% recorded either PAID or PROMISE_TO_PAY. These are contact-level outcome metrics, not evidence of causal impact or realized recovery attributable to agents.
- **Data completeness:** 221 unmatched repayment records and 21 unmatched collection contacts were preserved in unknown categories; 23 overdue loans had an unknown credit band.

## AI/BI Dashboard

Three dashboard pages provide portfolio, repayment and overdue risk analysis with relevant interactive filters.

**[View complete dashboard PDF](dashboard/Loan%20Portfolio%20%26%20Repayment%20Risk%20Analytics.pdf)** | **[Dashboard JSON export](dashboard/Loan%20Portfolio%20%26%20Repayment%20Risk%20Analytics.lvdash.json)**

### 1. Portfolio Overview

![Portfolio overview](screenshots/10_dashboard_portfolio_overview.png)

### 2. Repayment Performance

![Repayment performance](screenshots/11_dashboard_repayment_performance.png)

### 3. Overdue Risk & Collections

![Overdue risk and collections](screenshots/12_dashboard_overdue_risk_collections.png)

The screenshots are previews; refer to the PDF for the complete dashboard layout. The JSON export can be imported into a compatible Databricks workspace after updating dataset references as necessary.

## Workflow Orchestration

```mermaid
flowchart LR
    A[File arrival trigger configured] -.-> B[Execute banking pipeline]
    B --> C[Validate banking data]
    C --> D[Refresh banking dashboard]
```

The workflow runs the pipeline, executes the validation notebook and refreshes the dashboard after successful upstream tasks.

![Workflow dependencies](screenshots/07_workflow_dependency_graph.png)

The complete three-task workflow succeeded in approximately 4 minutes 35 seconds.

![Successful workflow execution](screenshots/08_successful_workflow_execution.png)

A file arrival trigger is configured on the landing volume with a one-minute minimum interval and a one-minute wait after the last change.

![File arrival configuration](screenshots/09_file_arrival_trigger.png)

The end-to-end workflow was tested through an on-demand run. Automatic file arrival execution and new-batch ingestion have not been independently verified. The current ingestion filters target exact source filenames and would need adjustment for differently named incremental batches.

## Repository Structure

```text
Loan_Portfolio_Project/
├── architecture/     # Project cover
├── dashboard/        # Dashboard PDF and JSON export
├── data/             # Four synthetic CSV datasets
├── notebooks/        # Source profiling and automated validation
├── pipelines/        # Bronze, Silver and Gold transformations
├── screenshots/      # Implementation evidence and dashboard previews
├── workflows/        # Workflow JSON configuration
└── README.md
```

## Reproduce the Project

1. Create a Databricks workspace with Unity Catalog and supported serverless compute.
2. Create catalog `banking_loan_risk`, schema `loan` and volume `landing`.
3. Upload the four CSV files to `/Volumes/banking_loan_risk/loan/landing/`.
4. Import and run [source profiling](notebooks/01_Source_Data_Profiling.py).
5. Create a triggered Lakeflow Spark Declarative Pipeline targeting `banking_loan_risk.loan`. Add the three Python files from `pipelines/` as pipeline source files and execute the pipeline.
6. Import and run the validation notebook to verify the generated tables and metrics.
7. Import the dashboard JSON and update dataset references and warehouse settings if needed. Publish the dashboard.
8. Recreate the three dependent workflow tasks using [workflow configuration](workflows/banking_analytics_workflow.json) as a reference. Replace workspace-specific resource IDs, paths and permissions with your own values.
9. Run the workflow and verify the pipeline, validation and dashboard refresh tasks succeed. Configure a file arrival trigger if desired.

## Scope and Future Improvements

This project uses a synthetic historical snapshot rather than live banking data. Aging calculations use a fixed reporting date of 30 June 2026. Credit bands are project-defined analytical categories, not regulatory risk classifications. Outstanding amounts represent unpaid scheduled EMIs, not remaining loan principal.

Future improvements include testing incremental batches, parameterizing the reporting date, using fixed-precision decimal types throughout financial transformations, adding failure notifications and persisting validation results for historical monitoring.

## License

See [LICENSE](LICENSE) for the repository's MIT license.
