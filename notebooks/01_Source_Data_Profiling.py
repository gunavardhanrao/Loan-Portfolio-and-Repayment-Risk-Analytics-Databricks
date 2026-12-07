# Databricks notebook source
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/banking_loan_risk/loan/landing/"

files = [
    "customers.csv",
    "loans.csv",
    "repayments.csv",
    "collections.csv"
]

# COMMAND ----------

for file_name in files:

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(SOURCE_PATH + file_name)
    )

    print("=" * 70)
    print(f"Dataset: {file_name}")
    print("=" * 70)

    print("Total Rows:", df.count())
    print("Total Columns:", len(df.columns))

    df.printSchema()

    display(df.limit(5))

# COMMAND ----------

for file_name in files:

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(SOURCE_PATH + file_name)
    )

    print(f"Missing Value Summary: {file_name}")

    missing_values = df.select([
        F.count(
            F.when(
                F.col(c).isNull() |
                (F.trim(F.col(c)) == ""),
                1
            )
        ).alias(c)
        for c in df.columns
    ])

    display(missing_values)

# COMMAND ----------

repayments = (
    spark.read
    .option("header", True)
    .csv(SOURCE_PATH + "repayments.csv")
)

display(
    repayments
    .filter(
        F.col("payment_date").isNull() &
        F.col("payment_mode").isNull()
    )
    .groupBy(
        F.upper(F.trim(F.col("repayment_status")))
        .alias("repayment_status"),
        "amount_paid"
    )
    .count()
)

# COMMAND ----------

primary_keys = {
    "customers.csv": "customer_id",
    "loans.csv": "loan_id",
    "repayments.csv": "repayment_id",
    "collections.csv": "collection_id"
}

for file_name, key in primary_keys.items():

    df = (
        spark.read
        .option("header", True)
        .csv(SOURCE_PATH + file_name)
    )

    duplicates = (
        df
        .withColumn(key, F.trim(F.col(key)))
        .filter(
            F.col(key).isNotNull() &
            (F.col(key) != "")
        )
        .groupBy(key)
        .count()
        .filter(F.col("count") > 1)
    )

    print(f"Duplicate Primary Keys: {file_name}")

    display(duplicates)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG banking_loan_risk;
# MAGIC USE SCHEMA loan;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH reconciliation AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'Customers' AS dataset,
# MAGIC         (SELECT COUNT(*) FROM bronze_customers) AS bronze_count,
# MAGIC         (SELECT COUNT(*) FROM silver_customers_validated) AS validated_count,
# MAGIC         (SELECT COUNT(*) FROM silver_customers) AS valid_count,
# MAGIC         (SELECT COUNT(*) FROM silver_customers_rejected) AS rejected_count
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Loans',
# MAGIC         (SELECT COUNT(*) FROM bronze_loans),
# MAGIC         (SELECT COUNT(*) FROM silver_loans_validated),
# MAGIC         (SELECT COUNT(*) FROM silver_loans),
# MAGIC         (SELECT COUNT(*) FROM silver_loans_rejected)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Repayments',
# MAGIC         (SELECT COUNT(*) FROM bronze_repayments),
# MAGIC         (SELECT COUNT(*) FROM silver_repayments_validated),
# MAGIC         (SELECT COUNT(*) FROM silver_repayments),
# MAGIC         (SELECT COUNT(*) FROM silver_repayments_rejected)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Collections',
# MAGIC         (SELECT COUNT(*) FROM bronze_collections),
# MAGIC         (SELECT COUNT(*) FROM silver_collections_validated),
# MAGIC         (SELECT COUNT(*) FROM silver_collections),
# MAGIC         (SELECT COUNT(*) FROM silver_collections_rejected)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     *,
# MAGIC     bronze_count - (valid_count + rejected_count) AS difference,
# MAGIC
# MAGIC     ROUND(valid_count * 100.0 / bronze_count, 2) AS valid_percentage,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN bronze_count = validated_count
# MAGIC          AND validated_count = valid_count + rejected_count
# MAGIC         THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS reconciliation_status
# MAGIC
# MAGIC FROM reconciliation;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH rejected_records AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'Customers' AS dataset,
# MAGIC         validation_reason
# MAGIC     FROM silver_customers_rejected
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Loans',
# MAGIC         validation_reason
# MAGIC     FROM silver_loans_rejected
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Repayments',
# MAGIC         validation_reason
# MAGIC     FROM silver_repayments_rejected
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Collections',
# MAGIC         validation_reason
# MAGIC     FROM silver_collections_rejected
# MAGIC ),
# MAGIC
# MAGIC individual_reasons AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         dataset,
# MAGIC         EXPLODE(SPLIT(validation_reason, '; ')) AS reason
# MAGIC     FROM rejected_records
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     dataset,
# MAGIC     reason,
# MAGIC     COUNT(*) AS failure_count
# MAGIC
# MAGIC FROM individual_reasons
# MAGIC
# MAGIC GROUP BY dataset, reason
# MAGIC
# MAGIC ORDER BY dataset, failure_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SIZE(SPLIT(validation_reason, '; ')) AS rules_failed,
# MAGIC     COUNT(*) AS rejected_records
# MAGIC
# MAGIC FROM silver_repayments_rejected
# MAGIC
# MAGIC GROUP BY rules_failed
# MAGIC ORDER BY rules_failed;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH key_validation AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'Customers' AS dataset,
# MAGIC         COUNT(*) AS total_records,
# MAGIC         COUNT(DISTINCT customer_id) AS unique_keys,
# MAGIC         COUNT_IF(customer_id IS NULL OR TRIM(customer_id) = '') AS missing_keys
# MAGIC     FROM silver_customers
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Loans',
# MAGIC         COUNT(*),
# MAGIC         COUNT(DISTINCT loan_id),
# MAGIC         COUNT_IF(loan_id IS NULL OR TRIM(loan_id) = '')
# MAGIC     FROM silver_loans
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Repayments',
# MAGIC         COUNT(*),
# MAGIC         COUNT(DISTINCT repayment_id),
# MAGIC         COUNT_IF(repayment_id IS NULL OR TRIM(repayment_id) = '')
# MAGIC     FROM silver_repayments
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Collections',
# MAGIC         COUNT(*),
# MAGIC         COUNT(DISTINCT collection_id),
# MAGIC         COUNT_IF(collection_id IS NULL OR TRIM(collection_id) = '')
# MAGIC     FROM silver_collections
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     *,
# MAGIC     CASE
# MAGIC         WHEN total_records = unique_keys
# MAGIC          AND missing_keys = 0
# MAGIC         THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS integrity_status
# MAGIC
# MAGIC FROM key_validation;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT l.*
# MAGIC FROM silver_loans l
# MAGIC LEFT ANTI JOIN silver_customers c
# MAGIC     ON l.customer_id = c.customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Loans -> Customers' AS relationship,
# MAGIC     COUNT(*) AS orphan_records
# MAGIC FROM silver_loans l
# MAGIC LEFT ANTI JOIN silver_customers c
# MAGIC     ON l.customer_id = c.customer_id
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Repayments -> Loans',
# MAGIC     COUNT(*)
# MAGIC FROM silver_repayments r
# MAGIC LEFT ANTI JOIN silver_loans l
# MAGIC     ON r.loan_id = l.loan_id
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Collections -> Loans',
# MAGIC     COUNT(*)
# MAGIC FROM silver_collections c
# MAGIC LEFT ANTI JOIN silver_loans l
# MAGIC     ON c.loan_id = l.loan_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC USE CATALOG banking_loan_risk;
# MAGIC USE SCHEMA loan;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH reconciliation AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'Total Loans' AS metric,
# MAGIC         (SELECT COUNT(*) FROM silver_loans) AS silver_count,
# MAGIC         (SELECT SUM(total_loans)
# MAGIC          FROM gold_portfolio_summary) AS gold_count
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Total EMIs',
# MAGIC         (SELECT COUNT(*) FROM silver_repayments),
# MAGIC         (SELECT SUM(emis_due)
# MAGIC          FROM gold_repayment_performance)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Unpaid EMIs',
# MAGIC         (SELECT COUNT(*)
# MAGIC          FROM silver_repayments
# MAGIC          WHERE repayment_status IN ('OVERDUE', 'PARTIAL')),
# MAGIC         (SELECT SUM(overdue_emis)
# MAGIC          FROM gold_overdue_aging)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Overdue Loans',
# MAGIC         (SELECT COUNT(DISTINCT loan_id)
# MAGIC          FROM silver_repayments
# MAGIC          WHERE repayment_status IN ('OVERDUE', 'PARTIAL')),
# MAGIC         (SELECT SUM(overdue_loans)
# MAGIC          FROM gold_overdue_aging)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Collection Contacts',
# MAGIC         (SELECT COUNT(*) FROM silver_collections),
# MAGIC         (SELECT SUM(total_contacts)
# MAGIC          FROM gold_collection_performance)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     metric,
# MAGIC     silver_count,
# MAGIC     gold_count,
# MAGIC     silver_count - gold_count AS difference,
# MAGIC     CASE
# MAGIC         WHEN silver_count = gold_count THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS reconciliation_status
# MAGIC FROM reconciliation;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH reconciliation AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'Total Disbursed Amount' AS metric,
# MAGIC         (SELECT SUM(loan_amount)
# MAGIC          FROM silver_loans) AS silver_amount,
# MAGIC         (SELECT SUM(total_disbursed_amount)
# MAGIC          FROM gold_portfolio_summary) AS gold_amount
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Total EMI Due',
# MAGIC         (SELECT SUM(emi_amount)
# MAGIC          FROM silver_repayments),
# MAGIC         (SELECT SUM(total_emi_due)
# MAGIC          FROM gold_repayment_performance)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Total Collected',
# MAGIC         (SELECT SUM(amount_paid)
# MAGIC          FROM silver_repayments),
# MAGIC         (SELECT SUM(total_collected)
# MAGIC          FROM gold_repayment_performance)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Total Outstanding',
# MAGIC         (SELECT SUM(emi_amount - amount_paid)
# MAGIC          FROM silver_repayments),
# MAGIC         (SELECT SUM(total_outstanding)
# MAGIC          FROM gold_repayment_performance)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Total Overdue Amount',
# MAGIC         (SELECT SUM(emi_amount - amount_paid)
# MAGIC          FROM silver_repayments
# MAGIC          WHERE repayment_status IN ('OVERDUE', 'PARTIAL')),
# MAGIC         (SELECT SUM(overdue_amount)
# MAGIC          FROM gold_overdue_aging)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     metric,
# MAGIC     ROUND(silver_amount, 2) AS silver_amount,
# MAGIC     ROUND(gold_amount, 2) AS gold_amount,
# MAGIC     ROUND(silver_amount - gold_amount, 2) AS difference,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN ROUND(silver_amount, 2) = ROUND(gold_amount, 2)
# MAGIC         THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS reconciliation_status
# MAGIC
# MAGIC FROM reconciliation;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH silver_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         repayment_status,
# MAGIC         COUNT(*) AS silver_count
# MAGIC     FROM silver_repayments
# MAGIC     GROUP BY repayment_status
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC gold_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'PAID' AS repayment_status,
# MAGIC         SUM(paid_on_time) AS gold_count
# MAGIC     FROM gold_repayment_performance
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'LATE',
# MAGIC         SUM(paid_late)
# MAGIC     FROM gold_repayment_performance
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'PARTIAL',
# MAGIC         SUM(partially_paid)
# MAGIC     FROM gold_repayment_performance
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'OVERDUE',
# MAGIC         SUM(overdue_emis)
# MAGIC     FROM gold_repayment_performance
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(
# MAGIC         s.repayment_status,
# MAGIC         g.repayment_status
# MAGIC     ) AS repayment_status,
# MAGIC
# MAGIC     s.silver_count,
# MAGIC     g.gold_count,
# MAGIC
# MAGIC     s.silver_count - g.gold_count AS difference,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN s.silver_count = g.gold_count THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS reconciliation_status
# MAGIC
# MAGIC FROM silver_summary s
# MAGIC
# MAGIC FULL OUTER JOIN gold_summary g
# MAGIC     ON s.repayment_status = g.repayment_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH kpi_validation AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'On-Time Repayment Rate' AS metric,
# MAGIC
# MAGIC         (SELECT COUNT_IF(repayment_status = 'PAID')
# MAGIC                 * 100.0 / COUNT(*)
# MAGIC          FROM silver_repayments) AS silver_kpi,
# MAGIC
# MAGIC         (SELECT SUM(paid_on_time)
# MAGIC                 * 100.0 / SUM(emis_due)
# MAGIC          FROM gold_repayment_performance) AS gold_kpi
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Collection Efficiency',
# MAGIC
# MAGIC         (SELECT SUM(amount_paid)
# MAGIC                 * 100.0 / SUM(emi_amount)
# MAGIC          FROM silver_repayments),
# MAGIC
# MAGIC         (SELECT SUM(total_collected)
# MAGIC                 * 100.0 / SUM(total_emi_due)
# MAGIC          FROM gold_repayment_performance)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Resolution Rate',
# MAGIC
# MAGIC         (SELECT COUNT_IF(contact_outcome = 'PAID')
# MAGIC                 * 100.0 / COUNT(*)
# MAGIC          FROM silver_collections),
# MAGIC
# MAGIC         (SELECT SUM(paid_outcomes)
# MAGIC                 * 100.0 / SUM(total_contacts)
# MAGIC          FROM gold_collection_performance)
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Engagement Rate',
# MAGIC
# MAGIC         (SELECT COUNT_IF(
# MAGIC                     contact_outcome IN ('PAID', 'PROMISE_TO_PAY')
# MAGIC                 ) * 100.0 / COUNT(*)
# MAGIC          FROM silver_collections),
# MAGIC
# MAGIC         (SELECT
# MAGIC             (SUM(paid_outcomes) + SUM(promise_to_pay_outcomes))
# MAGIC             * 100.0 / SUM(total_contacts)
# MAGIC          FROM gold_collection_performance)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     metric,
# MAGIC     ROUND(silver_kpi, 2) AS silver_kpi_percentage,
# MAGIC     ROUND(gold_kpi, 2) AS gold_kpi_percentage,
# MAGIC     ROUND(silver_kpi - gold_kpi, 2) AS difference,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN ROUND(silver_kpi, 2) = ROUND(gold_kpi, 2)
# MAGIC         THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS validation_status
# MAGIC
# MAGIC FROM kpi_validation;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'On-Time Repayment Rate' AS metric,
# MAGIC     COUNT(*) AS groups_checked,
# MAGIC     COUNT_IF(
# MAGIC         NOT (
# MAGIC             on_time_rate_percentage <=>
# MAGIC             ROUND(TRY_DIVIDE(paid_on_time, emis_due) * 100, 2)
# MAGIC         )
# MAGIC     ) AS incorrect_groups
# MAGIC FROM gold_repayment_performance
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Collection Efficiency',
# MAGIC     COUNT(*),
# MAGIC     COUNT_IF(
# MAGIC         NOT (
# MAGIC             collection_efficiency_percentage <=>
# MAGIC             ROUND(TRY_DIVIDE(total_collected, total_emi_due) * 100, 2)
# MAGIC         )
# MAGIC     )
# MAGIC FROM gold_repayment_performance
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Resolution Rate',
# MAGIC     COUNT(*),
# MAGIC     COUNT_IF(
# MAGIC         NOT (
# MAGIC             resolution_rate_percentage <=>
# MAGIC             ROUND(TRY_DIVIDE(paid_outcomes, total_contacts) * 100, 2)
# MAGIC         )
# MAGIC     )
# MAGIC FROM gold_collection_performance
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Engagement Rate',
# MAGIC     COUNT(*),
# MAGIC     COUNT_IF(
# MAGIC         NOT (
# MAGIC             engagement_rate_percentage <=>
# MAGIC             ROUND(
# MAGIC                 TRY_DIVIDE(
# MAGIC                     paid_outcomes + promise_to_pay_outcomes,
# MAGIC                     total_contacts
# MAGIC                 ) * 100, 2
# MAGIC             )
# MAGIC         )
# MAGIC     )
# MAGIC FROM gold_collection_performance;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH reconciliation AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         'Unmatched Repayments' AS metric,
# MAGIC
# MAGIC         (
# MAGIC             SELECT COUNT(*)
# MAGIC             FROM silver_repayments r
# MAGIC             LEFT ANTI JOIN silver_loans l
# MAGIC                 ON r.loan_id = l.loan_id
# MAGIC         ) AS silver_count,
# MAGIC
# MAGIC         (
# MAGIC             SELECT SUM(emis_due)
# MAGIC             FROM gold_repayment_performance
# MAGIC             WHERE branch_id = 'UNKNOWN'
# MAGIC         ) AS gold_count
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Unmatched Collection Contacts',
# MAGIC
# MAGIC         (
# MAGIC             SELECT COUNT(*)
# MAGIC             FROM silver_collections c
# MAGIC             LEFT ANTI JOIN silver_loans l
# MAGIC                 ON c.loan_id = l.loan_id
# MAGIC         ),
# MAGIC
# MAGIC         (
# MAGIC             SELECT SUM(total_contacts)
# MAGIC             FROM gold_collection_performance
# MAGIC             WHERE branch_id = 'UNKNOWN'
# MAGIC         )
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'Overdue Loans with Unknown Credit Band',
# MAGIC
# MAGIC         (
# MAGIC             SELECT COUNT(DISTINCT r.loan_id)
# MAGIC             FROM silver_repayments r
# MAGIC             LEFT JOIN silver_loans l
# MAGIC                 ON r.loan_id = l.loan_id
# MAGIC             LEFT JOIN silver_customers c
# MAGIC                 ON l.customer_id = c.customer_id
# MAGIC             WHERE r.repayment_status IN ('OVERDUE', 'PARTIAL')
# MAGIC                 AND c.credit_score IS NULL
# MAGIC         ),
# MAGIC
# MAGIC         (
# MAGIC             SELECT SUM(overdue_loans)
# MAGIC             FROM gold_overdue_aging
# MAGIC             WHERE credit_band = 'UNKNOWN'
# MAGIC         )
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     metric,
# MAGIC     silver_count,
# MAGIC     gold_count,
# MAGIC     silver_count - gold_count AS difference,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN silver_count = gold_count THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS reconciliation_status
# MAGIC
# MAGIC FROM reconciliation;

# COMMAND ----------

