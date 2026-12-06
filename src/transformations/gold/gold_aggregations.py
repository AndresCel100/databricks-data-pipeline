# ============================================================================
# Gold Layer — Fraud Analytics & Loss Prevention
# ----------------------------------------------------------------------------
# Lakeflow Spark Declarative Pipeline refactor of the legacy
# `Applebees_Pipeline_goldlayer` notebook.
#
# Reads the cleaned Silver tables from `workspace.silver` with batch
# `spark.read.table(...)` reads and publishes the Gold deliverables to
# `workspace.gold` as materialized views, so the pipeline handles the joins,
# aggregations, and incremental refreshes automatically:
#   1. `gold_employee_fraud_scorecard`       — per-employee fraud scorecard
#   2. `gold_location_loss_prevention_summary` — per-location loss metrics
#   3. `gold_hourly_anomaly_trends`          — hourly anomaly patterns
#   4. `gold_suspect_check_details`          — receipt-level audit dataset
#   5. `dq_check_results`                    — cross-layer DQ invariant checks
#   6. `gold_hybrid_watchlist`               — combined rules + model watchlist
#
# The pipeline's default schema is `workspace.bronze`, so every Gold dataset
# is named with its full three-part Unity Catalog identifier
# (`workspace.gold.<table_name>`).
# ============================================================================

from pyspark import pipelines as dp
from pyspark.sql.functions import (
    coalesce, col, lit, when, count as _count, sum as _sum, avg as _avg, explode,
    max as _max,
)

SILVER_SCHEMA = "workspace.silver"
GOLD_SCHEMA = "workspace.gold"

# ---------------------------------------------------------------------------
# Table 1: gold_employee_fraud_scorecard
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.gold_employee_fraud_scorecard",
    comment=(
        "Per-employee fraud scorecard: suspect-check count, per-hypothesis "
        "fraud flag totals, LOW/MEDIUM/HIGH risk-level counts and "
        "discount/void dollars at risk, aggregated by employee and location. "
        "Risk levels come from the silver decision tree (risk_decision_tree.py). "
        "Employees are attributed by exploding the Discounts array and "
        "joining the employees dimension for the name."
    ),
    cluster_by=["LocationId"],
)
def gold_employee_fraud_scorecard():
    source = spark.read.table(f"{SILVER_SCHEMA}.suspect_fraud_checks")

    # Explode the Discounts array to attribute each suspect check to the
    # employee who applied a discount.
    exploded = (source
        .select(
            col("LocationId"),
            col("Id"),
            col("total_discount_amount"),
            col("total_void_amount"),
            col("risk_level"),
            col("is_fraud_high_value_excess_discount"),
            col("is_fraud_low_value_excess_discount"),
            col("is_fraud_negative_values"),
            col("is_fraud_suspicious_in_store"),
            explode(col("Discounts")).alias("d"),
        )
        .filter(col("d.EmployeeId").isNotNull())
        .select(
            col("d.EmployeeId").alias("employee_id"),
            col("LocationId"),
            col("Id"),
            col("total_discount_amount"),
            col("total_void_amount"),
            col("risk_level"),
            col("is_fraud_high_value_excess_discount"),
            col("is_fraud_low_value_excess_discount"),
            col("is_fraud_negative_values"),
            col("is_fraud_suspicious_in_store"),
        )
    )

    # Deduplicate to one row per (employee_id, LocationId, Id) so an employee
    # who applied multiple discounts on the same check is not double-counted.
    deduped = exploded.dropDuplicates(["employee_id", "LocationId", "Id"])

    # Join with the employees dimension for the human-readable employee name.
    emp_names = spark.read.table(f"{SILVER_SCHEMA}.employees").select(
        col("Id").alias("emp_id"),
        col("Name").alias("employee_name"),
    )

    # Aggregate fraud flags and financial risk per employee + location.
    return (deduped
        .join(emp_names, deduped.employee_id == emp_names.emp_id, "left")
        .drop("emp_id")
        .groupBy("employee_id", "employee_name", "LocationId")
        .agg(
            # Count of distinct suspect checks attributed to this employee
            _count("Id").alias("total_suspect_checks"),
            # Sum each fraud flag (cast boolean -> 0/1) per hypothesis
            _sum(col("is_fraud_high_value_excess_discount").cast("int")).alias("high_val_discount_flags"),
            _sum(col("is_fraud_low_value_excess_discount").cast("int")).alias("low_val_discount_flags"),
            _sum(col("is_fraud_negative_values").cast("int")).alias("negative_price_flags"),
            _sum(col("is_fraud_suspicious_in_store").cast("int")).alias("suspicious_togo_flags"),
            # Financial exposure: discount and void dollars on suspect checks
            _sum("total_discount_amount").alias("total_discount_dollars_at_risk"),
            _sum("total_void_amount").alias("total_void_dollars_at_risk"),
            # Risk levels from the decision tree (LOW / MEDIUM / HIGH)
            _sum(when(col("risk_level") == "LOW", lit(1)).otherwise(lit(0))).alias("low_risk_checks"),
            _sum(when(col("risk_level") == "MEDIUM", lit(1)).otherwise(lit(0))).alias("medium_risk_checks"),
            _sum(when(col("risk_level") == "HIGH", lit(1)).otherwise(lit(0))).alias("high_risk_checks"),
        )
    )


# ---------------------------------------------------------------------------
# Table 2: gold_location_loss_prevention_summary
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.gold_location_loss_prevention_summary",
    comment=(
        "Loss prevention summary by location and revenue center: flagged-check "
        "count plus discount, void, and combined dollars at risk on suspect "
        "checks, with revenue center names joined for readability."
    ),
    cluster_by=["LocationId"],
)
def gold_location_loss_prevention_summary():
    source = spark.read.table(f"{SILVER_SCHEMA}.suspect_fraud_checks")

    # Join with the revenue_centers dimension for the revenue center name.
    rc_names = spark.read.table(f"{SILVER_SCHEMA}.revenue_centers").select(
        col("Id").alias("rc_id"),
        col("Name").alias("revenue_center_name"),
    )

    # Aggregate loss metrics per location + revenue center.
    return (source
        .join(rc_names, source.RevenueCenterId == rc_names.rc_id, "left")
        .drop("rc_id")
        .groupBy("LocationId", "revenue_center_name")
        .agg(
            # Total suspect checks at this location + revenue center
            _count("Id").alias("total_flagged_checks"),
            # Total discount dollars at risk on suspect checks
            _sum("total_discount_amount").alias("total_discount_loss"),
            # Total void dollars at risk on suspect checks
            _sum("total_void_amount").alias("total_void_loss"),
            # Combined financial exposure: discounts + voids
            (_sum("total_discount_amount") + _sum("total_void_amount")).alias("total_dollars_at_risk"),
            # HIGH-risk checks at this location (decision-tree classification)
            _sum(when(col("risk_level") == "HIGH", lit(1)).otherwise(lit(0))).alias("high_risk_checks"),
        )
    )


# ---------------------------------------------------------------------------
# Table 3: gold_hourly_anomaly_trends
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.gold_hourly_anomaly_trends",
    comment=(
        "Hourly anomaly trends by location: suspect-check count, suspicious "
        "in-store/togo flag count, and average check duration per hour of "
        "day (from the silver open_hour column)."
    ),
    cluster_by=["LocationId"],
)
def gold_hourly_anomaly_trends():
    source = spark.read.table(f"{SILVER_SCHEMA}.suspect_fraud_checks")

    # Aggregate anomaly metrics per location + hour of day.
    return (source
        .groupBy("LocationId", col("open_hour").alias("hour_of_day"))
        .agg(
            # Total suspect checks opened in this hour
            _count("Id").alias("suspect_check_count"),
            # How many triggered the suspicious in-store / togo flag
            _sum(col("is_fraud_suspicious_in_store").cast("int")).alias("suspicious_togo_count"),
            # Average check duration for context
            _avg("check_duration_minutes").alias("avg_check_duration_minutes"),
        )
    )


# ---------------------------------------------------------------------------
# Table 4: gold_suspect_check_details
# ---------------------------------------------------------------------------
# The legacy notebook created a UC view over silver suspect_fraud_checks;
# persistent UC views are not available in Python pipelines, so this is a
# materialized view that exposes every column 1:1 for receipt-level audit.
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.gold_suspect_check_details",
    comment=(
        "Receipt-level audit dataset: every column of the silver "
        "suspect_fraud_checks table, exposed in the gold schema for detailed "
        "fraud investigation."
    ),
)
def gold_suspect_check_details():
    return spark.read.table(f"{SILVER_SCHEMA}.suspect_fraud_checks")


# ---------------------------------------------------------------------------
# Table 5: dq_check_results — cross-layer data-quality invariants
# ---------------------------------------------------------------------------
# One row per DQ rule comparing counts and values ACROSS layers — invariants
# a row-level expectation cannot express: the gold MVs must hold exactly the
# rows silver published, every suspect must reference a real check, the
# isolation forest must have scored every check, etc. `passed` = the
# invariant currently holds. The DQ SQL alerts evaluate this table daily and
# email on any flip to false. Scalar comparisons are built with crossJoin on
# single-row aggregates (pure DataFrame logic, no actions).
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.dq_check_results",
    comment=(
        "Data-quality check results: one row per cross-layer invariant "
        "(bronze/silver row parity, quarantine emptiness, suspect "
        "referential integrity, gold parities, scorecard attribution "
        "bounds, isolation-forest coverage and anomaly-rate band, data "
        "freshness). passed = the invariant currently holds; monitored by "
        "the DQ SQL alerts."
    ),
)
def dq_check_results():
    bronze_checks = spark.read.table("workspace.bronze.checks")
    silver_checks = spark.read.table(f"{SILVER_SCHEMA}.checks")
    suspects = spark.read.table(f"{SILVER_SCHEMA}.suspect_fraud_checks")
    quarantine = spark.read.table(f"{SILVER_SCHEMA}.quarantine_bad_data")
    scorecard = spark.read.table(f"{GOLD_SCHEMA}.gold_employee_fraud_scorecard")
    location_summary = spark.read.table(f"{GOLD_SCHEMA}.gold_location_loss_prevention_summary")
    suspect_details = spark.read.table(f"{GOLD_SCHEMA}.gold_suspect_check_details")
    anomaly_scores = spark.read.table(f"{GOLD_SCHEMA}.check_anomaly_scores")
    hybrid_watchlist = spark.read.table(f"{GOLD_SCHEMA}.gold_hybrid_watchlist")

    # Wrap a one-row DataFrame (observed / expected / passed) into the
    # common rule schema with name, layer, and description.
    def rule(rule_name, layer, description, one_row):
        return one_row.select(
            lit(rule_name).alias("rule_name"),
            lit(layer).alias("layer"),
            lit(description).alias("description"),
            col("observed").cast("string").alias("observed"),
            col("expected").cast("string").alias("expected"),
            col("passed"),
        )

    # 1. bronze -> silver row parity: every raw check survives cleaning
    bronze_silver = (
        silver_checks.agg(_count("*").alias("observed"))
        .crossJoin(bronze_checks.agg(_count("*").alias("expected")))
        .withColumn("passed", col("observed") == col("expected"))
    )

    # 2. quarantine table must be empty
    quarantine_empty = (
        quarantine.agg(_count("*").alias("observed"))
        .withColumn("expected", lit(0))
        .withColumn("passed", col("observed") == col("expected"))
    )

    # 3. every suspect must reference a real silver check (orphans = 0)
    orphan_suspects = (
        suspects.select("LocationId", "BusinessDate", "Id")
        .join(
            silver_checks.select("LocationId", "BusinessDate", "Id"),
            on=["LocationId", "BusinessDate", "Id"],
            how="left_anti",
        )
        .agg(_count("*").alias("observed"))
    )
    suspects_are_checks = (
        suspects.agg(_count("*").alias("expected"))
        .crossJoin(orphan_suspects)
        .withColumn("passed", col("observed") == 0)
    )

    # 4. gold suspect details == silver suspects, 1:1
    gold_suspect_parity = (
        suspect_details.agg(_count("*").alias("observed"))
        .crossJoin(suspects.agg(_count("*").alias("expected")))
        .withColumn("passed", col("observed") == col("expected"))
    )

    # 5. location summary must add up to exactly the suspect population
    location_parity = (
        location_summary.agg(_sum("total_flagged_checks").alias("observed"))
        .crossJoin(suspects.agg(_count("*").alias("expected")))
        .withColumn("passed", col("observed") == col("expected"))
    )

    # 6. scorecard attribution: > 0 and <= the suspect count
    scorecard_bounds = (
        scorecard.agg(_sum("total_suspect_checks").alias("observed"))
        .crossJoin(suspects.agg(_count("*").alias("expected")))
        .withColumn(
            "passed",
            (col("observed") > 0) & (col("observed") <= col("expected")),
        )
    )

    # 7. isolation forest must have scored every silver check (fires when
    #    new data lands without a rescoring run)
    anomaly_coverage = (
        anomaly_scores.agg(_count("*").alias("observed"))
        .crossJoin(silver_checks.agg(_count("*").alias("expected")))
        .withColumn("passed", col("observed") == col("expected"))
    )

    # 8. anomaly rate must stay inside the calibrated 0.5 %-2 % band
    anomaly_rate = (
        anomaly_scores.agg(
            (_sum(col("is_anomaly").cast("int")) / _count("*")).alias("observed")
        )
        .withColumn("expected", lit("0.005-0.02"))
        .withColumn(
            "passed",
            (col("observed") >= 0.005) & (col("observed") <= 0.02),
        )
    )

    # 9. data freshness: latest BusinessDate must reach the contest window end
    freshness = (
        silver_checks.agg(_max("BusinessDate").alias("observed"))
        .withColumn("expected", lit("2026-08-20"))
        .withColumn(
            "passed",
            col("observed") >= lit("2026-08-20").cast("date"),
        )
    )

    # 10. hybrid watchlist must hold exactly the union of both fraud signals
    #     (every rule suspect and every flagged anomaly, counted once)
    hybrid_parity = (
        hybrid_watchlist.agg(_count("*").alias("observed"))
        .crossJoin(
            suspects.select("LocationId", "BusinessDate", "Id")
            .unionByName(
                anomaly_scores.where(col("is_anomaly"))
                .select("LocationId", "BusinessDate", "Id")
            )
            .distinct()
            .agg(_count("*").alias("expected"))
        )
        .withColumn("passed", col("observed") == col("expected"))
    )

    return (
        rule(
            "dq_bronze_silver_row_parity",
            "bronze->silver",
            "silver.checks must hold every bronze.checks row (dedup is a no-op; PK/date expectations drop nothing)",
            bronze_silver,
        )
        .unionByName(rule(
            "dq_quarantine_empty",
            "silver",
            "quarantine_bad_data must hold zero rows",
            quarantine_empty,
        ))
        .unionByName(rule(
            "dq_suspects_are_checks",
            "silver",
            "every suspect check must reference a real silver.checks row (orphans = 0)",
            suspects_are_checks,
        ))
        .unionByName(rule(
            "dq_gold_suspect_parity",
            "silver->gold",
            "gold_suspect_check_details must have exactly one row per silver suspect",
            gold_suspect_parity,
        ))
        .unionByName(rule(
            "dq_location_summary_parity",
            "gold",
            "location summary flagged checks must sum to the silver suspect count",
            location_parity,
        ))
        .unionByName(rule(
            "dq_scorecard_attribution_bounds",
            "gold",
            "scorecard-attributed checks must be > 0 and <= the silver suspect count",
            scorecard_bounds,
        ))
        .unionByName(rule(
            "dq_anomaly_coverage",
            "gold/ml",
            "check_anomaly_scores must cover every silver check (fires when data lands without rescoring)",
            anomaly_coverage,
        ))
        .unionByName(rule(
            "dq_anomaly_rate_band",
            "gold/ml",
            "share of checks flagged anomalous must stay inside the calibrated 0.5%-2% band",
            anomaly_rate,
        ))
        .unionByName(rule(
            "dq_data_freshness",
            "silver",
            "latest BusinessDate must reach the end of the contest window (2026-08-20)",
            freshness,
        ))
        .unionByName(rule(
            "dq_hybrid_watchlist_parity",
            "silver->gold/ml",
            "gold_hybrid_watchlist must hold exactly the union of rule suspects and flagged anomalies (115,557)",
            hybrid_parity,
        ))
    )


# ---------------------------------------------------------------------------
# Table 6: gold_hybrid_watchlist — combined rules + model watchlist
# ---------------------------------------------------------------------------
# One row per check flagged by EITHER fraud signal: the five hypothesis
# flags (silver suspect_fraud_checks) or the isolation forest
# (check_anomaly_scores, is_anomaly). A full outer join on the check key
# keeps the two signals independent — a check can enter from either side —
# and signal_source labels the overlap: 'both' (strongest candidates),
# 'rules' (hypothesis catch), 'model' (net-new catches the rules miss).
@dp.materialized_view(
    name=f"{GOLD_SCHEMA}.gold_hybrid_watchlist",
    comment=(
        "Combined fraud watchlist: one row per check flagged by the five "
        "hypothesis flags (silver suspect_fraud_checks) OR the isolation "
        "forest (check_anomaly_scores). signal_source labels each check "
        "'rules', 'model', or 'both'. Includes the risk decision-tree "
        "columns, discount/void/payment dollars, and the anomaly score and "
        "drivers for investigation."
    ),
    cluster_by=["LocationId"],
)
def gold_hybrid_watchlist():
    suspects = spark.read.table(f"{SILVER_SCHEMA}.suspect_fraud_checks")
    anomalies = spark.read.table(f"{GOLD_SCHEMA}.check_anomaly_scores").where(
        col("is_anomaly")
    )

    # Rule side: hypothesis flags + decision-tree risk + financial exposure.
    suspects_proj = suspects.select(
        "LocationId",
        "BusinessDate",
        "Id",
        "is_fraud_high_value_excess_discount",
        "is_fraud_low_value_excess_discount",
        "is_fraud_negative_values",
        "is_fraud_suspicious_in_store",
        "is_fraud_top_discount_employee",
        "risk_level",
        "risk_score",
        "risk_reasons",
        "total_discount_amount",
        "total_void_amount",
        "total_payment_amount",
        "check_duration_minutes",
        "open_hour",
        lit(True).alias("is_rule_suspect"),
    )

    # Model side: only checks the isolation forest flagged anomalous.
    anomalies_proj = anomalies.select(
        "LocationId",
        "BusinessDate",
        "Id",
        "anomaly_score",
        "anomaly_drivers",
        lit(True).alias("is_model_anomaly"),
    )

    # Full outer join: union of both signals, keyed 1:1 on the check key.
    joined = suspects_proj.join(
        anomalies_proj,
        on=["LocationId", "BusinessDate", "Id"],
        how="full_outer",
    )

    is_rule = coalesce(col("is_rule_suspect"), lit(False))
    is_model = coalesce(col("is_model_anomaly"), lit(False))

    return (
        joined
        .withColumn("is_rule_suspect", is_rule)
        .withColumn("is_model_anomaly", is_model)
        .withColumn(
            "signal_source",
            when(is_rule & is_model, lit("both"))
            .when(is_rule, lit("rules"))
            .otherwise(lit("model")),
        )
    )
