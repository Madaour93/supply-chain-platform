"""
Entraînement du modèle de prévision de ruptures de stock
LightGBM + tracking MLflow complet
"""

import os, sys, logging
import pandas as pd
import numpy as np
import mlflow
import mlflow.lightgbm
import lightgbm as lgb
from sqlalchemy import create_engine, text
from sklearn.metrics import mean_absolute_percentage_error, mean_absolute_error
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from features.build_features import run as build_features

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

POSTGRES_URL = os.getenv("POSTGRES_URL", "postgresql://admin:admin@localhost:5432/supply_chain")
MLFLOW_URI   = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")

FEATURES = [
    "lag_7","lag_14","lag_30",
    "rolling_7_mean","rolling_14_mean","rolling_30_mean",
    "rolling_7_std","day_of_week","month","quarter","is_weekend","avg_stock"
]
TARGET = "daily_sales"


def save_predictions(model, sku_df, features, engine):
    sku  = sku_df["sku"].iloc[0]
    last = sku_df.tail(1)[features].fillna(0)
    predictions = []
    for horizon in range(1, 15):
        pred_qty  = max(0, float(model.predict(last)[0]))
        pred_date = (datetime.now() + timedelta(days=horizon)).date()
        predictions.append({
            "sku": sku, "warehouse": "global",
            "prediction_date": pred_date,
            "horizon_days": horizon,
            "predicted_qty": round(pred_qty, 2),
            "model_version": "lightgbm_v1",
        })
    with engine.connect() as conn:
        conn.execute(text(f"DELETE FROM ml.predictions WHERE sku = '{sku}'"))
        conn.commit()
    pd.DataFrame(predictions).to_sql("predictions", engine, schema="ml",
                                      if_exists="append", index=False, method="multi")


def train_per_sku(df, engine):
    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment("stock_forecast")
    results = []

    for sku in df["sku"].unique():
        sku_df   = df[df["sku"] == sku].copy().sort_values("feature_date")
        avail_f  = [f for f in FEATURES if f in sku_df.columns]
        X, y     = sku_df[avail_f].fillna(0), sku_df[TARGET]

        if len(X) < 20:
            continue

        split   = int(len(X) * 0.8)
        X_tr, X_te = X.iloc[:split], X.iloc[split:]
        y_tr, y_te = y.iloc[:split], y.iloc[split:]

        params = {
            "n_estimators": 200, "learning_rate": 0.05, "max_depth": 6,
            "num_leaves": 31, "min_child_samples": 5,
            "subsample": 0.8, "colsample_bytree": 0.8,
            "random_state": 42, "verbose": -1,
        }

        with mlflow.start_run(run_name=f"forecast_{sku}"):
            mlflow.log_param("sku", sku)
            mlflow.log_params(params)

            model = lgb.LGBMRegressor(**params)
            model.fit(X_tr, y_tr,
                      eval_set=[(X_te, y_te)],
                      callbacks=[lgb.early_stopping(20, verbose=False), lgb.log_evaluation(period=-1)])

            preds = np.maximum(model.predict(X_te), 0)
            mape  = mean_absolute_percentage_error(y_te + 1, preds + 1)
            mae   = mean_absolute_error(y_te, preds)

            mlflow.log_metric("mape", round(mape, 4))
            mlflow.log_metric("mae",  round(mae, 4))
            mlflow.lightgbm.log_model(model, f"model_{sku}")

            log.info(f"  SKU {sku}: MAPE={mape:.2%} | MAE={mae:.2f}")
            save_predictions(model, sku_df, avail_f, engine)
            results.append({"sku": sku, "mape": mape, "mae": mae})

    if results:
        avg_mape = pd.DataFrame(results)["mape"].mean()
        log.info(f"MAPE moyen: {avg_mape:.2%} sur {len(results)} SKUs")


def run():
    log.info("Demarrage de l'entrainement...")
    engine = create_engine(POSTGRES_URL)
    build_features()
    df = pd.read_sql("SELECT * FROM ml.sales_features ORDER BY feature_date", engine)
    if df.empty:
        log.error("Aucune feature disponible.")
        return
    log.info(f"{len(df)} lignes | {df['sku'].nunique()} SKUs")
    train_per_sku(df, engine)
    log.info("Entrainement termine ! Voir MLflow: http://localhost:5000")


if __name__ == "__main__":
    run()
