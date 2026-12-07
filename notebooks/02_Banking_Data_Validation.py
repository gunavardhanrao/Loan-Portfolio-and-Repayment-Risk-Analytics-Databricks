# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "banking_loan_risk"
SCHEMA = "loan"

def read_table(table_name):
    return spark.table(f"{CATALOG}.{SCHEMA}.{table_name}")

# COMMAND ----------

datasets = ["customers", "loans", "repayments", "collections"]

required_tables = []

for dataset in datasets:

    required_tables.extend([
        f"bronze_{dataset}",
        f"silver_{dataset}_validated",
        f"silver_{dataset}",
        f"silver_{dataset}_rejected"
    ])

required_tables.extend([
    "gold_portfolio_summary",
    "gold_repayment_performance",
    "gold_overdue_aging",
    "gold_collection_performance"
])

missing_tables = []

for table_name in required_tables:

    full_name = f"{CATALOG}.{SCHEMA}.{table_name}"

    if spark.catalog.tableExists(full_name):
        print(f"PASS | {table_name}")
    else:
        missing_tables.append(table_name)
        print(f"FAIL | {table_name}")

assert not missing_tables, f"Missing tables: {missing_tables}"

print(f"\nSUCCESS: All {len(required_tables)} required tables exist.")

# COMMAND ----------

reconciliation_results = []

for dataset in datasets:

    bronze_count = read_table(f"bronze_{dataset}").count()

    validated_count = read_table(
        f"silver_{dataset}_validated"
    ).count()

    valid_count = read_table(f"silver_{dataset}").count()

    rejected_count = read_table(
        f"silver_{dataset}_rejected"
    ).count()

    difference = bronze_count - (valid_count + rejected_count)

    status = (
        "PASS"
        if bronze_count == validated_count
        and validated_count == valid_count + rejected_count
        else "FAIL"
    )

    reconciliation_results.append((
        dataset,
        bronze_count,
        validated_count,
        valid_count,
        rejected_count,
        difference,
        status
    ))

reconciliation_df = spark.createDataFrame(
    reconciliation_results,
    [
        "dataset",
        "bronze_count",
        "validated_count",
        "valid_count",
        "rejected_count",
        "difference",
        "status"
    ]
)

display(reconciliation_df)

failed_checks = reconciliation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Bronze-to-Silver reconciliation failed."

print("SUCCESS: All Bronze-to-Silver reconciliation checks passed.")

# COMMAND ----------

primary_keys = {
    "customers": "customer_id",
    "loans": "loan_id",
    "repayments": "repayment_id",
    "collections": "collection_id"
}

pk_results = []

for dataset, key in primary_keys.items():

    df = read_table(f"silver_{dataset}")

    metrics = df.agg(
        F.count("*").alias("total_records"),

        F.countDistinct(key).alias("unique_keys"),

        F.count(
            F.when(
                F.col(key).isNull() |
                (F.trim(F.col(key)) == ""),
                1
            )
        ).alias("missing_keys")

    ).first()

    status = (
        "PASS"
        if metrics.total_records == metrics.unique_keys
        and metrics.missing_keys == 0
        else "FAIL"
    )

    pk_results.append((
        dataset,
        key,
        metrics.total_records,
        metrics.unique_keys,
        metrics.missing_keys,
        status
    ))

pk_validation_df = spark.createDataFrame(
    pk_results,
    [
        "dataset",
        "primary_key",
        "total_records",
        "unique_keys",
        "missing_keys",
        "status"
    ]
)

display(pk_validation_df)

failed_checks = pk_validation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Primary key validation failed."

print("SUCCESS: All primary key integrity checks passed.")

# COMMAND ----------

silver_loans = read_table("silver_loans")
silver_repayments = read_table("silver_repayments")
silver_collections = read_table("silver_collections")

gold_portfolio = read_table("gold_portfolio_summary")
gold_repayments = read_table("gold_repayment_performance")
gold_overdue = read_table("gold_overdue_aging")
gold_collections = read_table("gold_collection_performance")


def get_total(df, column_name):
    return df.agg(
        F.coalesce(F.sum(column_name), F.lit(0))
    ).first()[0]


unpaid_repayments = silver_repayments.filter(
    F.col("repayment_status").isin("PARTIAL", "OVERDUE")
)


checks = [
    (
        "Total Loans",
        silver_loans.count(),
        get_total(gold_portfolio, "total_loans")
    ),
    (
        "Total EMIs",
        silver_repayments.count(),
        get_total(gold_repayments, "emis_due")
    ),
    (
        "Unpaid EMIs",
        unpaid_repayments.count(),
        get_total(gold_overdue, "overdue_emis")
    ),
    (
        "Overdue Loans",
        unpaid_repayments.select("loan_id").distinct().count(),
        get_total(gold_overdue, "overdue_loans")
    ),
    (
        "Collection Contacts",
        silver_collections.count(),
        get_total(gold_collections, "total_contacts")
    )
]


gold_reconciliation_results = []

for metric, silver_count, gold_count in checks:

    difference = silver_count - gold_count

    status = "PASS" if difference == 0 else "FAIL"

    gold_reconciliation_results.append((
        metric,
        int(silver_count),
        int(gold_count),
        int(difference),
        status
    ))


gold_reconciliation_df = spark.createDataFrame(
    gold_reconciliation_results,
    [
        "metric",
        "silver_count",
        "gold_count",
        "difference",
        "status"
    ]
)

display(gold_reconciliation_df)

failed_checks = gold_reconciliation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Silver-to-Gold reconciliation failed."

print("SUCCESS: All Silver-to-Gold reconciliation checks passed.")

# COMMAND ----------

from decimal import Decimal

def round_amount(value):
    return Decimal(str(value)).quantize(Decimal("0.01"))


silver_outstanding = (
    get_total(silver_repayments, "emi_amount")
    - get_total(silver_repayments, "amount_paid")
)

silver_overdue_amount = get_total(
    unpaid_repayments.withColumn(
        "remaining_amount",
        F.col("emi_amount") - F.col("amount_paid")
    ),
    "remaining_amount"
)


financial_checks = [
    (
        "Total Disbursed Amount",
        get_total(silver_loans, "loan_amount"),
        get_total(gold_portfolio, "total_disbursed_amount")
    ),
    (
        "Total EMI Due",
        get_total(silver_repayments, "emi_amount"),
        get_total(gold_repayments, "total_emi_due")
    ),
    (
        "Total Collected",
        get_total(silver_repayments, "amount_paid"),
        get_total(gold_repayments, "total_collected")
    ),
    (
        "Total Outstanding",
        silver_outstanding,
        get_total(gold_repayments, "total_outstanding")
    ),
    (
        "Total Overdue Amount",
        silver_overdue_amount,
        get_total(gold_overdue, "overdue_amount")
    )
]


financial_results = []

for metric, silver_amount, gold_amount in financial_checks:

    silver_amount = round_amount(silver_amount)
    gold_amount = round_amount(gold_amount)

    difference = silver_amount - gold_amount

    status = (
        "PASS"
        if abs(difference) <= Decimal("0.01")
        else "FAIL"
    )

    financial_results.append((
        metric,
        silver_amount,
        gold_amount,
        difference,
        status
    ))


financial_validation_df = spark.createDataFrame(
    financial_results,
    """
    metric STRING,
    silver_amount DECIMAL(20,2),
    gold_amount DECIMAL(20,2),
    difference DECIMAL(20,2),
    status STRING
    """
)

display(financial_validation_df)

failed_checks = financial_validation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Financial reconciliation failed."

print("SUCCESS: All financial reconciliation checks passed.")

# COMMAND ----------

status_mapping = {
    "PAID": "paid_on_time",
    "LATE": "paid_late",
    "PARTIAL": "partially_paid",
    "OVERDUE": "overdue_emis"
}

status_results = []

for repayment_status, gold_column in status_mapping.items():

    silver_count = silver_repayments.filter(
        F.col("repayment_status") == repayment_status
    ).count()

    gold_count = get_total(gold_repayments, gold_column)

    difference = silver_count - gold_count

    status = "PASS" if difference == 0 else "FAIL"

    status_results.append((
        repayment_status,
        int(silver_count),
        int(gold_count),
        int(difference),
        status
    ))


status_validation_df = spark.createDataFrame(
    status_results,
    [
        "repayment_status",
        "silver_count",
        "gold_count",
        "difference",
        "status"
    ]
)

display(status_validation_df)

failed_checks = status_validation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Repayment status reconciliation failed."

print("SUCCESS: All repayment status reconciliation checks passed.")

# COMMAND ----------

def calculate_percentage(numerator, denominator):

    if denominator == 0:
        return 0.0

    return round(float(numerator / denominator) * 100, 2)


kpi_checks = [
    (
        "On-Time Repayment Rate",

        calculate_percentage(
            silver_repayments.filter(
                F.col("repayment_status") == "PAID"
            ).count(),
            silver_repayments.count()
        ),

        calculate_percentage(
            get_total(gold_repayments, "paid_on_time"),
            get_total(gold_repayments, "emis_due")
        )
    ),
    (
        "Collection Efficiency",

        calculate_percentage(
            get_total(silver_repayments, "amount_paid"),
            get_total(silver_repayments, "emi_amount")
        ),

        calculate_percentage(
            get_total(gold_repayments, "total_collected"),
            get_total(gold_repayments, "total_emi_due")
        )
    ),
    (
        "Resolution Rate",

        calculate_percentage(
            silver_collections.filter(
                F.col("contact_outcome") == "PAID"
            ).count(),
            silver_collections.count()
        ),

        calculate_percentage(
            get_total(gold_collections, "paid_outcomes"),
            get_total(gold_collections, "total_contacts")
        )
    ),
    (
        "Engagement Rate",

        calculate_percentage(
            silver_collections.filter(
                F.col("contact_outcome").isin(
                    "PAID", "PROMISE_TO_PAY"
                )
            ).count(),
            silver_collections.count()
        ),

        calculate_percentage(
            get_total(gold_collections, "paid_outcomes")
            + get_total(gold_collections, "promise_to_pay_outcomes"),
            get_total(gold_collections, "total_contacts")
        )
    )
]


kpi_results = []

for metric, silver_kpi, gold_kpi in kpi_checks:

    difference = round(silver_kpi - gold_kpi, 2)

    status = "PASS" if difference == 0 else "FAIL"

    kpi_results.append((
        metric,
        silver_kpi,
        gold_kpi,
        difference,
        status
    ))


kpi_validation_df = spark.createDataFrame(
    kpi_results,
    [
        "metric",
        "silver_kpi_percentage",
        "gold_kpi_percentage",
        "difference",
        "status"
    ]
)

display(kpi_validation_df)

failed_checks = kpi_validation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Overall KPI validation failed."

print("SUCCESS: All overall KPI validation checks passed.")

# COMMAND ----------

group_kpi_checks = [
    (
        "On-Time Repayment Rate",
        gold_repayments,
        F.col("paid_on_time"),
        F.col("emis_due"),
        "on_time_rate_percentage"
    ),
    (
        "Collection Efficiency",
        gold_repayments,
        F.col("total_collected"),
        F.col("total_emi_due"),
        "collection_efficiency_percentage"
    ),
    (
        "Resolution Rate",
        gold_collections,
        F.col("paid_outcomes"),
        F.col("total_contacts"),
        "resolution_rate_percentage"
    ),
    (
        "Engagement Rate",
        gold_collections,
        F.col("paid_outcomes") +
        F.col("promise_to_pay_outcomes"),
        F.col("total_contacts"),
        "engagement_rate_percentage"
    )
]

group_kpi_results = []

for metric, df, numerator, denominator, stored_column in group_kpi_checks:

    expected_percentage = F.when(
        denominator > 0,
        F.round(numerator / denominator * 100, 2)
    ).otherwise(0.0)

    validated_df = df.withColumn(
        "expected_percentage",
        expected_percentage
    )

    incorrect_groups = validated_df.filter(
        F.col(stored_column).isNull() |
        (
            F.abs(
                F.col(stored_column) -
                F.col("expected_percentage")
            ) > 0.000001
        )
    ).count()

    groups_checked = df.count()

    status = "PASS" if incorrect_groups == 0 else "FAIL"

    group_kpi_results.append((
        metric,
        groups_checked,
        incorrect_groups,
        status
    ))


group_kpi_validation_df = spark.createDataFrame(
    group_kpi_results,
    [
        "metric",
        "groups_checked",
        "incorrect_groups",
        "status"
    ]
)

display(group_kpi_validation_df)

failed_checks = group_kpi_validation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Group-level KPI validation failed."

print("SUCCESS: All group-level KPI validation checks passed.")

# COMMAND ----------

silver_customers = read_table("silver_customers")

# Identify repayments without matching loans
unmatched_repayments = silver_repayments.join(
    silver_loans.select("loan_id"),
    on="loan_id",
    how="left_anti"
).count()


# Identify collection contacts without matching loans
unmatched_collections = silver_collections.join(
    silver_loans.select("loan_id"),
    on="loan_id",
    how="left_anti"
).count()


# Identify overdue loans without valid customer information
unknown_credit_loans = (
    unpaid_repayments
    .select("loan_id")
    .distinct()
    .join(
        silver_loans.select("loan_id", "customer_id"),
        on="loan_id",
        how="left"
    )
    .join(
        silver_customers.select("customer_id"),
        on="customer_id",
        how="left_anti"
    )
    .count()
)


unknown_checks = [
    (
        "Unmatched Repayments",
        unmatched_repayments,
        get_total(
            gold_repayments.filter(
                F.col("branch_id") == "UNKNOWN"
            ),
            "emis_due"
        )
    ),
    (
        "Unmatched Collection Contacts",
        unmatched_collections,
        get_total(
            gold_collections.filter(
                F.col("branch_id") == "UNKNOWN"
            ),
            "total_contacts"
        )
    ),
    (
        "Overdue Loans with Unknown Credit Band",
        unknown_credit_loans,
        get_total(
            gold_overdue.filter(
                F.col("credit_band") == "UNKNOWN"
            ),
            "overdue_loans"
        )
    )
]


unknown_results = []

for metric, silver_count, gold_count in unknown_checks:

    difference = silver_count - gold_count

    status = "PASS" if difference == 0 else "FAIL"

    unknown_results.append((
        metric,
        int(silver_count),
        int(gold_count),
        int(difference),
        status
    ))


unknown_validation_df = spark.createDataFrame(
    unknown_results,
    [
        "metric",
        "silver_count",
        "gold_count",
        "difference",
        "status"
    ]
)

display(unknown_validation_df)

failed_checks = unknown_validation_df.filter(
    F.col("status") == "FAIL"
).count()

assert failed_checks == 0, "Unknown category reconciliation failed."

print("SUCCESS: All Unknown category reconciliation checks passed.")

# COMMAND ----------

validation_stages = {
    "Bronze-to-Silver Reconciliation": reconciliation_df,
    "Primary Key Integrity": pk_validation_df,
    "Silver-to-Gold Reconciliation": gold_reconciliation_df,
    "Financial Amount Reconciliation": financial_validation_df,
    "Repayment Status Reconciliation": status_validation_df,
    "Overall KPI Accuracy": kpi_validation_df,
    "Group-Level KPI Accuracy": group_kpi_validation_df,
    "Unknown Category Reconciliation": unknown_validation_df
}

summary_results = [
    (
        "Required Table Existence",
        len(required_tables),
        len(required_tables) - len(missing_tables),
        len(missing_tables),
        "PASS" if not missing_tables else "FAIL"
    )
]

for stage, df in validation_stages.items():

    total_checks = df.count()

    passed_checks = df.filter(
        F.col("status") == "PASS"
    ).count()

    failed_checks = total_checks - passed_checks

    summary_results.append((
        stage,
        total_checks,
        passed_checks,
        failed_checks,
        "PASS" if failed_checks == 0 else "FAIL"
    ))


validation_summary_df = spark.createDataFrame(
    summary_results,
    [
        "validation_stage",
        "total_checks",
        "passed_checks",
        "failed_checks",
        "status"
    ]
)

display(validation_summary_df)

total_checks = get_total(
    validation_summary_df, "total_checks"
)

total_passed = get_total(
    validation_summary_df, "passed_checks"
)

total_failed = get_total(
    validation_summary_df, "failed_checks"
)

print("=" * 60)
print("BANKING DATA QUALITY VALIDATION SUMMARY")
print("=" * 60)

print(f"Total Checks  : {total_checks}")
print(f"Passed Checks : {total_passed}")
print(f"Failed Checks : {total_failed}")

assert total_failed == 0, "Data quality validation failed."

print("OVERALL STATUS: SUCCESS")
print("=" * 60)

# COMMAND ----------

