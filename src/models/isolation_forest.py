# ============================================================================
# Isolation Forest - unsupervised anomaly detection over ALL silver checks
# ----------------------------------------------------------------------------
# WHY THIS MODEL EXISTS
#   The rule-based risk decision tree (src/transformations/silver/
#   risk_decision_tree.py) strengthens the KNOWN fraud hypotheses (a-d, f).
#   This model covers the UNKNOWN: what if there is a fraud pattern that no
#   hypothesis describes? An Isolation Forest learns the joint shape of
#   "normal" restaurant checks and scores every check by how hard it is to
#   isolate - unusual COMBINATIONS (big ticket + tiny duration + odd hour +
#   many voids...) surface even when no single feature is extreme.
#
# PROBLEM FRAMING
#   Unsupervised outlier detection: unlabeled tabular data (no ground-truth
#   fraud labels exist for this contest). Expected anomaly rate: 1 % - it
#   sets only the flag threshold, never the score. No train/test split:
#   with no target, we fit on all rows and inspect what gets flagged.
#
# FEATURES (per check - built by build_feature_frame below)
#   payment_amount   total paid on the check
#   discount_amount  total discounted
#   gratuity_amount  total gratuity
#   void_amount      total voided
#   item_count       line items on the check
#   duration_minutes close - open timestamp
#   open_hour        hour of day the check opened (timing signal)
#   traffic_count    store traffic counter at the check
#   discount_ratio   discount / payment
#   void_ratio       void / payment
#   gratuity_ratio   gratuity / payment
#   avg_item_price   payment / item_count
#   payment_count    number of tenders on the check
#   discount_count   number of discounts applied
#   void_count       number of voids applied
#
# DELIBERATELY EXCLUDED
#   * The five is_fraud_* hypothesis flags and every risk_* column - the
#     model must stay INDEPENDENT of the known hypotheses so it can catch
#     what they miss (feeding them in would teach it to re-discover the
#     rules we already have).
#   * Identifiers and free text (TableName) and raw timestamps (only
#     open_hour is used).
#   * No log-transform of heavy-tailed amounts: anomalies ARE the extreme
#     values, and compressing the tail pulls them back toward normal rows.
#
# SCORING SEMANTICS
#   anomaly_score = -pipeline.score_samples(...) so HIGHER = MORE ANOMALOUS.
#   is_anomaly    = score >= the (1 - 1%) quantile of the training scores.
#   Explanations  = per-feature robust z-scores (median / MAD); the two
#     largest |z| features are reported as the anomaly's drivers.
#
# USAGE
#   This module is NOT part of the beestats_medallion_pipeline library list
#   (training is a one-off run, not a per-update transformation). The
#   Isolation_Forest_Training notebook in this folder imports it:
#     import isolation_forest as iforest
#     feats_spark = iforest.build_feature_frame(spark)
#     X = feats_spark.select(iforest.FEATURE_COLUMNS).toPandas()
#     pipeline = iforest.build_model_pipeline().fit(X)
#     scores  = iforest.anomaly_scores(pipeline, X)
# ============================================================================

import mlflow
import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# ------------------------------------------------------------------ config --
ANOMALY_RATE = 0.01    # expected share of anomalous checks (assumed, no labels)
N_ESTIMATORS = 200
RANDOM_STATE = 42
TOP_K_DRIVERS = 2      # features reported per anomaly as its drivers

CHECK_KEY_COLUMNS = ["LocationId", "BusinessDate", "Id"]
FEATURE_COLUMNS = [
    "payment_amount", "discount_amount", "gratuity_amount", "void_amount",
    "item_count", "duration_minutes", "open_hour", "traffic_count",
    "discount_ratio", "void_ratio", "gratuity_ratio", "avg_item_price",
    "payment_count", "discount_count", "void_count",
]


# ------------------------------------------------------------- feature build

def build_feature_frame(spark) -> DataFrame:
    """Check key + model features for every row of workspace.silver.checks.

    Pure Spark - no ML here. All 15 features are numeric; missing values
    (null TrafficCount, null arrays, ...) are left for the sklearn imputer
    inside the logged model pipeline.
    """
    checks = spark.read.table("workspace.silver.checks")

    def array_count(colname):
        # size(NULL) is -1/null depending on config - guard it explicitly
        return F.when(F.col(colname).isNull(), F.lit(0.0)) \
                .otherwise(F.size(colname)).cast("double")

    def ratio(num, den):
        return F.when(F.col(den) > 0, F.col(num) / F.col(den)) \
               .otherwise(F.lit(0.0))

    return checks.select(
        *CHECK_KEY_COLUMNS,
        F.col("total_payment_amount").cast("double").alias("payment_amount"),
        F.col("total_discount_amount").cast("double").alias("discount_amount"),
        F.col("total_gratuity").cast("double").alias("gratuity_amount"),
        F.col("total_void_amount").cast("double").alias("void_amount"),
        F.col("item_count").cast("double").alias("item_count"),
        F.col("check_duration_minutes").cast("double").alias("duration_minutes"),
        F.col("open_hour").cast("double").alias("open_hour"),
        F.col("TrafficCount").cast("double").alias("traffic_count"),
        F.col("discount_ratio").cast("double").alias("discount_ratio"),
        ratio("total_void_amount", "total_payment_amount").alias("void_ratio"),
        ratio("total_gratuity", "total_payment_amount").alias("gratuity_ratio"),
        ratio("total_payment_amount", "item_count").alias("avg_item_price"),
        array_count("Payments").alias("payment_count"),
        array_count("Discounts").alias("discount_count"),
        array_count("Voids").alias("void_count"),
    )


# --------------------------------------------------------------- the model --

def build_model_pipeline():
    """Imputer -> IsolationForest, assembled as ONE sklearn pipeline.

    The imputer lives inside the pipeline so the logged MLflow model
    accepts raw feature rows (with nulls) and reproduces the exact
    preprocessing it was trained with at any future scoring site.
    IsolationForest needs no feature scaling (split-based, not distance).
    contamination="auto" is a placeholder - the flag threshold is set from
    the training scores at the expected 1% anomaly rate, post-fit.
    """
    from sklearn.ensemble import IsolationForest
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline

    return Pipeline([
        ("imputer", SimpleImputer(strategy="median")),
        ("iforest", IsolationForest(
            n_estimators=N_ESTIMATORS,
            contamination="auto",
            random_state=RANDOM_STATE,
            n_jobs=-1,
        )),
    ])


def anomaly_scores(pipeline, X: pd.DataFrame) -> np.ndarray:
    """Negated score_samples: HIGHER = MORE ANOMALOUS (sklearn is inverted)."""
    return -pipeline.score_samples(X)


def flag_threshold(scores: np.ndarray) -> float:
    """Flag cutoff = the (1 - ANOMALY_RATE) quantile of the training scores."""
    return float(np.quantile(scores, 1 - ANOMALY_RATE))


# ----------------------------------------------------------- explanations --

def robust_z(X: pd.DataFrame) -> pd.DataFrame:
    """Per-feature robust z-scores: (x - median) / (1.4826 * MAD).

    MAD-0 (zero-inflated count) features fall back to the standard
    deviation; constant features get z = 0 so they never pose as drivers.
    """
    med = X.median()
    mad = (X - med).abs().median()
    scale = 1.4826 * mad
    scale = scale.where(mad > 0, X.std(ddof=0))
    scale = scale.where(scale > 0, 1.0)
    return (X - med) / scale


def top_drivers(z: pd.DataFrame, k: int = TOP_K_DRIVERS) -> pd.Series:
    """For each check, the k features with the largest |z| as a readable
    string, e.g. 'void_ratio: +18.3 | avg_item_price: -5.1'.

    Fully vectorized (numpy fancy indexing + np.char) - the naive
    row-by-row loop over 2.1M checks took minutes; this takes seconds.
    """
    k = min(k, z.shape[1])
    order = np.argsort(-z.abs().to_numpy(), axis=1)[:, :k]
    cols = np.asarray(z.columns, dtype=object)[order]           # (n, k) names
    vals = np.take_along_axis(z.to_numpy(), order, axis=1)      # (n, k) z-scores
    out = np.char.add(cols[:, 0].astype("U"), ": ")
    out = np.char.add(out, np.char.mod("%+.1f", vals[:, 0]))
    for j in range(1, k):
        out = np.char.add(out, " | ")
        out = np.char.add(out, cols[:, j].astype("U"))
        out = np.char.add(out, ": ")
        out = np.char.add(out, np.char.mod("%+.1f", vals[:, j]))
    return pd.Series(out, index=z.index, name="anomaly_drivers")


# ------------------------------------------------------------ MLflow model --

class AnomalyScorer(mlflow.pyfunc.PythonModel):
    """Wraps the fitted pipeline + flag threshold for MLflow.

    predict() takes RAW feature rows (nulls allowed - the imputer is inside
    the pipeline) and returns anomaly_score (higher = more anomalous) and
    is_anomaly (0/1) per row.
    """

    def __init__(self, pipeline, threshold: float):
        self.pipeline = pipeline
        self.threshold = float(threshold)

    def predict(self, context, model_input: pd.DataFrame, params=None) -> pd.DataFrame:
        score = anomaly_scores(self.pipeline, model_input)
        return pd.DataFrame({
            "anomaly_score": score,
            "is_anomaly": (score >= self.threshold).astype(int),
        })
