# ============================================================================
# Risk Decision Tree — rule-based classification of suspect checks
# ----------------------------------------------------------------------------
# This module is the decision tree of the Applebee's fraud-analytics project.
# It classifies the checks flagged by the five fraud hypotheses (a-d, f)
# from the Silver layer into a three-tier risk level that drives the
# loss-prevention review queue:
#
#   LOW    -> routine operational exception
#   MEDIUM -> manager verification
#   HIGH   -> immediate forensic audit
#
# This file holds ONLY the tree logic. Its only output is the set of risk_*
# columns that silver_transformations.py attaches to
# workspace.silver.suspect_fraud_checks (see RISK_OUTPUT_COLUMNS at the
# bottom) — the dataset itself lives in silver_transformations.py.
#
# The tree, read top to bottom:
#
#   1. BASE TIER — how many hypotheses fired on the check?
#        1 hypothesis -> LOW     2-3 -> MEDIUM     4-5 -> HIGH
#
#   2. SEVERITY — was any CRITICAL hypothesis involved?
#        critical = (a) big check + heavy discount, (c) large table closed
#        within minutes, (d) impossible negative prices. A critical
#        hypothesis moves the check one tier up before escalation.
#
#   3. ESCALATORS — five independent signals. A single escalator is common
#        (61 % of suspects trip exactly one) and stays informational: it
#        counts in risk_score and risk_reasons but cannot move the tier
#        alone. Escalators corroborate — 2+ concurrent escalators bump the
#        tier by one, 4+ by two (one weird thing is a coincidence, two
#        corroborate each other, four is a pattern). Capped at HIGH:
#        (1) BIG CHECK        payment > 1.5x its store's average ticket
#        (2) HEAVY COMPING    (discounts + voids) >= 50 % of the payment
#        (3) FINAL HOUR       closed within the last hour of the store's day
#        (4) REPEAT OFFENDER  a discount on the check was applied by a
#                             top-5 % discounter who also had >= 3 checks
#                             flagged by hypotheses a-d in the trailing
#                             7 days
#        (5) MANAGER OVERRIDE a manager applied a void, or a discount of
#                             type MANAGER, on the check
#
#   4. OUTPUT — risk_level (LOW/MEDIUM/HIGH), risk_score (total trigger
#      count, to rank checks inside a tier) and risk_reasons (a human-
#      readable list of everything that fired).
#
# ----------------------------------------------------------------------
# The tree applied to one real check — Location 19, 2026-06-21, Id 1608291:
# a $250 payment (well above 1.5x its store's average) with a negative item
# price, a discount applied by a top-5 % discounter who is a repeat
# offender, closed 23:54 (that store's final hour), manager override on
# the discount:
#
#        1. BASE TIER     hypotheses fired: (d) negative prices and
#                         (f) top-5 % discounter      -> 2 flags = MEDIUM
#                                  |
#        2. SEVERITY      (d) is CRITICAL              -> +1 tier
#                                  |
#        3. ESCALATORS    (1) big check        YES ----.
#                         (2) heavy comping    no      |
#                         (3) final hour       YES ----+ 4 concurrent
#                         (4) repeat offender  YES ----+ >= 2 -> +1 tier
#                         (5) manager override YES ----' >= 4 -> +1 more
#                                  |
#        4. OUTPUT        1 + 1 + 2 = 4 -> capped at HIGH
#                         risk_level  = HIGH
#                         risk_score  = 7  (2 flags + 1 critical + 4 escalators)
#                         risk_reasons = "critical hypothesis; check > 1.5x
#                            store average; closed in the store's final
#                            hour; repeat offender (top-5% discounter);
#                            manager override"
#
# ----------------------------------------------------------------------
# Design notes (data-validated 2026-12-05 over the 101,352 suspect checks):
#   * 92.4 % of suspects trip exactly one hypothesis, 7.6 % two, three or
#     more: only 11 checks. Flag count alone therefore cannot discriminate —
#     the severity tier and the escalators carry the classification.
#   * Escalator coverage among suspects: big check 32.7 %, heavy comping
#     34.1 %, final hour 13.2 %, repeat offender 6.2 %, manager override
#     9.5 %; concurrent escalators: 0 on 16.8 % of checks, exactly one on
#     61.1 %, two on 19.0 %, three on 2.9 %, four+ on 0.1 % — hence the
#     corroboration rule, which keeps the pyramid shape:
#         LOW 49.8 % (50,521) | MEDIUM 39.9 % (40,457) | HIGH 10.2 % (10,374)
#   * Hypothesis (e), irregular hours 2-7 AM, was dropped 2026-12-05 after
#     a data review: 162 of 101,513 suspects (0.16 %), $92 of $783 K at
#     risk (0.01 %), average check value under $1 — operational artifacts
#     (checks auto-closed overnight), not a fraud signal.
#   * Deliberately NOT used: cash tenders (36 % of suspects are cash-only,
#     not discriminating) and "post-close edits" (voids carry no timestamp
#     in the source data, so the signal does not exist).
# ============================================================================

from pyspark.sql.functions import (
    col, lit, when, expr, explode, struct, concat_ws, least,
    percentile_approx,
    avg as _avg, max as _max, countDistinct as _count_distinct,
)

# ---------------------------------------------------------------------------
# 1. Hypothesis registry — the five fraud hypotheses from silver.checks
# ---------------------------------------------------------------------------
CRITICAL_HYPOTHESES = {
    "is_fraud_high_value_excess_discount": "(a) big check + heavy discount",
    "is_fraud_suspicious_in_store":        "(c) large table closed within minutes",
    "is_fraud_negative_values":            "(d) impossible negative prices",
}
ROUTINE_HYPOTHESES = {
    "is_fraud_low_value_excess_discount":  "(b) tiny check + heavy discount",
    "is_fraud_top_discount_employee":     "(f) discount by a top-5 % discounter",
}
ALL_HYPOTHESES = list(CRITICAL_HYPOTHESES) + list(ROUTINE_HYPOTHESES)

# ---------------------------------------------------------------------------
# 2. Thresholds — every number in the tree, in one place
# ---------------------------------------------------------------------------
BIG_CHECK_MULTIPLIER = 1.5      # escalator 1: check > 1.5x store average ticket
HEAVY_COMP_RATIO = 0.50         # escalator 2: discounts+voids >= 50 % of payment
FINAL_WINDOW_MINUTES = 60       # escalator 3: closed within the final hour
VELOCITY_WINDOW_DAYS = 7        # escalator 4: trailing window for repeat offenders
VELOCITY_MIN_CHECKS = 3         # escalator 4: flagged checks within the window
DISCOUNT_P95 = 0.95             # escalator 4: top-5 % discounter threshold
MANAGER_DISCOUNT_NAME = "MANAGER"  # escalator 5: manager-applied discount type
ESCALATOR_TIER_STEP1 = 2        # concurrent escalators that bump the tier by one
ESCALATOR_TIER_STEP2 = 4        # ... and that bump it by two
TIER_LOW, TIER_MEDIUM, TIER_HIGH = 0, 1, 2

# ---------------------------------------------------------------------------
# 3. Base tier and severity (steps 1-2 of the tree)
# ---------------------------------------------------------------------------
def with_base_tier(suspects):
    """Add risk_flag_count, risk_has_critical and risk_base_tier.

    risk_base_tier maps the number of fired hypotheses to the starting tier
    (1 -> LOW, 2-3 -> MEDIUM, 4-5 -> HIGH). A critical hypothesis bumps the
    starting tier by one, so a single-flag critical check never sits at LOW.
    """
    flag_count = None
    for flag in ALL_HYPOTHESES:
        flag_count = col(flag).cast("int") if flag_count is None else flag_count + col(flag).cast("int")

    has_critical = None
    for flag in CRITICAL_HYPOTHESES:
        has_critical = col(flag) if has_critical is None else has_critical | col(flag)

    return (suspects
        .withColumn("risk_flag_count", flag_count)
        .withColumn("risk_has_critical", has_critical)
        .withColumn("risk_base_tier",
            when(col("risk_flag_count") >= 4, lit(TIER_HIGH))
            .when(col("risk_flag_count") >= 2, lit(TIER_MEDIUM))
            .otherwise(lit(TIER_LOW))))


# ---------------------------------------------------------------------------
# 4. Escalator 4 helper — repeat-offender keys
# ---------------------------------------------------------------------------
def _repeat_offender_keys(suspects, emp_discount_summary):
    """Escalator (4): checks discounted by a top-5 % discounter who also had
    >= VELOCITY_MIN_CHECKS checks flagged by hypotheses a-d within the
    trailing VELOCITY_WINDOW_DAYS days.

    Flag (f) is deliberately excluded from the count: it fires on every
    check these employees discount, so counting it would escalate ~44 % of
    all suspects (a repeat *discounter* is not a repeat *offender*).
    Returns the distinct (LocationId, BusinessDate, Id) keys that escalate,
    with a marker column for the left join.
    """
    # The top-5 % discounters — the same population hypothesis (f) uses.
    threshold = emp_discount_summary.agg(
        percentile_approx("total_discount_amount", DISCOUNT_P95).alias("threshold"))
    top_discounters = (emp_discount_summary.crossJoin(threshold)
        .where(col("total_discount_amount") >= col("threshold"))
        .select(col("EmployeeId").alias("top_emp_id")))

    # Checks flagged by hypotheses a-d, attributed to the employee who
    # applied each discount (the same attribution the gold scorecard uses).
    flagged_by_ad = suspects.where(
        col("is_fraud_high_value_excess_discount")
        | col("is_fraud_low_value_excess_discount")
        | col("is_fraud_suspicious_in_store")
        | col("is_fraud_negative_values"))
    pairs = (flagged_by_ad
        .select("LocationId", "BusinessDate", "Id", explode(col("Discounts")).alias("d"))
        .where(col("d.EmployeeId").isNotNull())
        .join(top_discounters, col("d.EmployeeId") == col("top_emp_id"))
        .select(col("d.EmployeeId").alias("emp_id"), "LocationId", "BusinessDate", "Id")
        .distinct())

    # For every (employee, day): how many of that employee's flagged checks
    # fall inside the trailing 7-day window ending on that day?
    days = pairs.select("emp_id", "BusinessDate").distinct().alias("w")
    rolled = (days
        .join(pairs.alias("p"),
              (col("w.emp_id") == col("p.emp_id"))
              & (col("p.BusinessDate") >= col("w.BusinessDate") - lit(VELOCITY_WINDOW_DAYS - 1))
              & (col("p.BusinessDate") <= col("w.BusinessDate")))
        .groupBy(col("w.emp_id").alias("emp_id"), col("w.BusinessDate").alias("offender_date"))
        .agg(_count_distinct(
            struct(col("p.LocationId"), col("p.BusinessDate"), col("p.Id"))
        ).alias("n_flagged"))
        .where(col("n_flagged") >= VELOCITY_MIN_CHECKS))

    # A check escalates when any discount on it was applied by an employee
    # who qualified as a repeat offender on that check's own day.
    return (suspects
        .select("LocationId", "BusinessDate", "Id", explode(col("Discounts")).alias("d"))
        .where(col("d.EmployeeId").isNotNull())
        .join(rolled,
              (col("d.EmployeeId") == col("emp_id"))
              & (col("BusinessDate") == col("offender_date")))
        .select("LocationId", "BusinessDate", "Id")
        .distinct()
        .withColumn("_velocity_hit", lit(True)))


# ---------------------------------------------------------------------------
# 5. The five escalators (step 3 of the tree)
# ---------------------------------------------------------------------------
def with_escalators(suspects, all_checks, emp_discount_summary):
    """Add the five risk_esc_* boolean columns."""
    df = suspects

    # (1) BIG CHECK — the payment stands out inside its own store.
    store_avg = (all_checks.groupBy("LocationId")
        .agg(_avg("total_payment_amount").alias("store_avg_ticket")))
    df = (df.join(store_avg, "LocationId", "left")
        .withColumn("risk_esc_big_check",
            col("total_payment_amount") > BIG_CHECK_MULTIPLIER * col("store_avg_ticket"))
        .drop("store_avg_ticket"))

    # (2) HEAVY COMPING — discounts + voids eat at least half the payment.
    df = df.withColumn("risk_esc_heavy_comp",
        (col("total_payment_amount") > 0)
        & ((col("total_discount_amount") + col("total_void_amount"))
           / col("total_payment_amount") >= HEAVY_COMP_RATIO))

    # (3) FINAL HOUR — closed within the last hour of the store's day
    #     (the last check that store closed that day; there is no explicit
    #     store-hours dimension in the source data).
    last_close = (all_checks.groupBy("LocationId", "BusinessDate")
        .agg(_max("CloseTime").alias("store_day_last_close")))
    df = (df.join(last_close, ["LocationId", "BusinessDate"], "left")
        .withColumn("risk_esc_final_hour",
            col("CloseTime") >= col("store_day_last_close")
                - expr(f"INTERVAL {FINAL_WINDOW_MINUTES} MINUTES"))
        .drop("store_day_last_close"))

    # (4) REPEAT OFFENDER — see _repeat_offender_keys.
    offender_keys = _repeat_offender_keys(suspects, emp_discount_summary)
    df = (df.join(offender_keys, ["LocationId", "BusinessDate", "Id"], "left")
        .withColumn("risk_esc_repeat_offender", col("_velocity_hit").isNotNull())
        .drop("_velocity_hit"))

    # (5) MANAGER OVERRIDE — an authority figure personally applied a void
    #     or a MANAGER-type discount. Most overrides are legitimate (real
    #     complaints); on an already-suspect check they deserve a closer look.
    df = df.withColumn("risk_esc_manager_override",
        expr("exists(coalesce(Voids, array()), v -> v.ManagerId IS NOT NULL)")
        | expr(
            f"exists(coalesce(Discounts, array()), "
            f"d -> d.DiscountName = '{MANAGER_DISCOUNT_NAME}')"))

    return df


ESCALATORS = [
    "risk_esc_big_check",
    "risk_esc_heavy_comp",
    "risk_esc_final_hour",
    "risk_esc_repeat_offender",
    "risk_esc_manager_override",
]


# ---------------------------------------------------------------------------
# 6. Combine the tree (step 4) — this module's ONLY output
# ---------------------------------------------------------------------------
def add_risk_columns(suspects, all_checks, emp_discount_summary):
    """Walk a suspect check through the full tree and attach the outputs.

    Called by silver_transformations.suspect_fraud_checks; returns the
    suspect DataFrame with exactly the risk_* columns listed in
    RISK_OUTPUT_COLUMNS appended.

    risk_tier    = min(base_tier + critical_bump + escalator_tier_bump, HIGH)
    risk_level   = LOW / MEDIUM / HIGH
    risk_score   = total trigger count (flags + critical + all escalators)
    risk_reasons = human-readable list of everything that fired
    """
    df = with_base_tier(with_escalators(suspects, all_checks, emp_discount_summary))

    escalator_count = None
    for esc in ESCALATORS:
        escalator_count = (col(esc).cast("int") if escalator_count is None
                           else escalator_count + col(esc).cast("int"))
    df = df.withColumn("risk_escalator_count", escalator_count)

    # Corroboration calibration (data-validated 2026-12-05): a single
    # escalator is common (61 % of suspects trip exactly one) and stays
    # informational — it counts in risk_score / risk_reasons but cannot
    # move the tier alone. Two or more concurrent escalators corroborate
    # each other and bump the tier by one; four or more bump it by two.
    escalator_tier_bump = (
        when(col("risk_escalator_count") >= ESCALATOR_TIER_STEP1, lit(1)).otherwise(lit(0))
        + when(col("risk_escalator_count") >= ESCALATOR_TIER_STEP2, lit(1)).otherwise(lit(0)))

    tier = (col("risk_base_tier")
            + when(col("risk_has_critical"), lit(1)).otherwise(lit(0))
            + escalator_tier_bump)
    df = (df
        .withColumn("risk_tier", least(tier, lit(TIER_HIGH)))
        .withColumn("risk_level",
            when(col("risk_tier") >= TIER_HIGH, lit("HIGH"))
            .when(col("risk_tier") == TIER_MEDIUM, lit("MEDIUM"))
            .otherwise(lit("LOW")))
        .withColumn("risk_score",
            col("risk_flag_count")
            + when(col("risk_has_critical"), lit(1)).otherwise(lit(0))
            + col("risk_escalator_count"))
        .withColumn("risk_reasons", concat_ws("; ",
            when(col("risk_has_critical"),        lit("critical hypothesis")),
            when(col("risk_esc_big_check"),       lit("check > 1.5x store average")),
            when(col("risk_esc_heavy_comp"),      lit("discounts+voids >= 50% of payment")),
            when(col("risk_esc_final_hour"),      lit("closed in the store's final hour")),
            when(col("risk_esc_repeat_offender"), lit("repeat offender (top-5% discounter)")),
            when(col("risk_esc_manager_override"), lit("manager override")))))

    return df


# ---------------------------------------------------------------------------
# This module's ONLY output: the columns it appends to the suspect checks.
# silver_transformations.py attaches them to
# workspace.silver.suspect_fraud_checks (the dataset lives there).
# ---------------------------------------------------------------------------
RISK_OUTPUT_COLUMNS = [
    "risk_flag_count",            # hypotheses that fired (a-d, f)
    "risk_has_critical",          # any critical hypothesis (a, c, d)
    "risk_base_tier",             # tier from flag count alone (0/1/2)
    "risk_esc_big_check",         # escalator 1
    "risk_esc_heavy_comp",        # escalator 2
    "risk_esc_final_hour",        # escalator 3
    "risk_esc_repeat_offender",   # escalator 4
    "risk_esc_manager_override",   # escalator 5
    "risk_escalator_count",       # how many escalators fired
    "risk_tier",                  # final tier index (0=LOW, 1=MEDIUM, 2=HIGH)
    "risk_level",                 # LOW / MEDIUM / HIGH
    "risk_score",                 # total triggers, ranks checks inside a tier
    "risk_reasons",               # human-readable list of what fired
]
