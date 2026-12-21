import logging

import pandas as pd
from pyspark.sql import functions as F
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import brier_score_loss, roc_auc_score

from common import publish, session, silver


def features(spark):
    return (silver(spark).filter("order_status NOT IN ('canceled','unavailable')")
            .groupBy("order_id", "order_purchase_timestamp", "customer_state", "promised_days", "is_late")
            .agg(F.sum("price").cast("double").alias("price"),
                 F.sum("freight_value").cast("double").alias("freight"),
                 F.count("order_item_id").alias("items"), F.sum("product_weight_g").alias("weight"))
            .orderBy("order_purchase_timestamp", "order_id").toPandas())


def fit_score(df):
    known = df.is_late.dropna()
    cut = int(.8 * len(known))
    train, test = known.index[:cut], known.index[cut:]
    x = pd.get_dummies(df[["promised_days", "price", "freight", "items", "weight", "customer_state"]],
                       columns=["customer_state"]).fillna(-1)
    auc = brier = None
    df["probability"] = float("nan")
    df["split"] = "unscored"
    if known.loc[train].nunique() == 2:
        model = RandomForestClassifier(n_estimators=60, min_samples_leaf=3, random_state=42, n_jobs=2)
        model.fit(x.loc[train], known.loc[train])
        df["probability"] = model.predict_proba(x)[:, 1]
        df["split"] = "pending"
        df.loc[train, "split"] = "train"
        df.loc[test, "split"] = "test"
        scores = df.loc[test, "probability"]
        brier = float(brier_score_loss(known.loc[test], scores))
        if known.loc[test].nunique() == 2:
            auc = float(roc_auc_score(known.loc[test], scores))
    else:
        logging.warning("Insufficient history, leaving probabilities empty")
    return len(train), len(test), auc, brier


def run(spark, batch):
    df = features(spark)
    metrics = fit_score(df)
    rows = [(r.order_id, None if pd.isna(r.is_late) else int(r.is_late),
             None if pd.isna(r.probability) else float(r.probability), r.split, batch)
            for r in df.itertuples()]
    publish("ml_late_predictions", spark.createDataFrame(rows,
            "order_id string, is_late int, late_probability double, split string, batch_id string"))
    publish("ml_metrics", spark.createDataFrame([(batch, *metrics)],
            "batch_id string, train_count long, test_count long, roc_auc double, brier_score double"))


if __name__ == "__main__":
    with session() as args:
        run(*args)
