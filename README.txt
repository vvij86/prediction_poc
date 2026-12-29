from pyspark.sql import functions as F

catalog = "mer_wealth_dev"
landing_schema = "mer_wealth_landing_edge"
normalized_schema = "mer_wealth_normalized"

tables = [
    "mscs_mrt_account_summary",
    "mscs_mrt_account_money_inflow",
    "mscs_mrt_account_rollover_payment",
    "mscs_mrt_account_investments",
    "mscs_mrt_account_insurance_current",
    "mscs_mrt_account_engagement_helpline",
    "mscs_mrt_campaign_event_details",
    "mscs_mrt_campaign_events",
    "mscs_mrt_third_party_authority"
]

results = []

for table in tables:
    landing_count = None
    normalized_count = None
    errors = []

    print(f"Validating: {table}", flush=True)

    try:
        landing_count = spark.table(
            f"{catalog}.{landing_schema}.{table}"
        ).count()
    except Exception as e:
        errors.append(f"Landing: {str(e)[:200]}")

    try:
        normalized_count = spark.table(
            f"{catalog}.{normalized_schema}.{table}"
        ).count()
    except Exception as e:
        errors.append(f"Normalized: {str(e)[:200]}")

    if errors:
        difference = None
        status = "ERROR"
    else:
        difference = normalized_count - landing_count
        status = (
            "MATCH" if difference == 0 else "MISMATCH"
        )

    results.append((
        table,
        landing_count,
        normalized_count,
        difference,
        status,
        " | ".join(errors)
    ))

    print(
        f"Landing: {landing_count} | "
        f"Normalized: {normalized_count} | "
        f"Status: {status}",
        flush=True
    )

comparison_df = spark.createDataFrame(
    results,
    """
    table_name STRING,
    landing_count LONG,
    normalized_count LONG,
    difference LONG,
    status STRING,
    error_message STRING
    """
)

display(comparison_df)

display(
    comparison_df.groupBy("status")
    .agg(F.count("*").alias("table_count"))
)
