"""
Feature Engineering — Construction des features pour le modèle de prévision
Lit depuis silver.orders et silver.stock_levels → écrit dans ml.sales_features
"""

import os
import logging
import pandas as pd
from sqlalchemy import create_engine, text

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

POSTGRES_URL = os.getenv(
    "POSTGRES_URL", "postgresql://admin:admin@localhost:5432/supply_chain"
)


def load_data(engine) -> pd.DataFrame:
    sales_query = """
        SELECT
            sku,
            DATE_TRUNC('day', created_at)::date AS sale_date,
            SUM(quantity)                         AS daily_sales,
            COUNT(*)                              AS nb_orders
        FROM silver.orders
        WHERE status NOT IN ('cancelled')
          AND created_at IS NOT NULL
        GROUP BY 1, 2
        ORDER BY 1, 2
    """
    stock_query = """
        SELECT
            sku,
            DATE_TRUNC('day', event_timestamp)::date AS stock_date,
            AVG(stock_level)                          AS avg_stock
        FROM silver.stock_levels
        GROUP BY 1, 2
        ORDER BY 1, 2
    """
    sales_df = pd.read_sql(sales_query, engine)
    stock_df = pd.read_sql(stock_query, engine)
    df = pd.merge(
        sales_df,
        stock_df,
        left_on=["sku", "sale_date"],
        right_on=["sku", "stock_date"],
        how="left",
    ).drop(columns=["stock_date"], errors="ignore")
    log.info(f"  -> {len(df)} lignes chargées | {df['sku'].nunique()} SKUs")
    return df


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    all_features = []
    for sku in df["sku"].unique():
        sku_df = (
            df[df["sku"] == sku].copy().sort_values("sale_date").set_index("sale_date")
        )
        sku_df["lag_7"] = sku_df["daily_sales"].shift(7)
        sku_df["lag_14"] = sku_df["daily_sales"].shift(14)
        sku_df["lag_30"] = sku_df["daily_sales"].shift(30)
        sku_df["rolling_7_mean"] = (
            sku_df["daily_sales"].rolling(7, min_periods=3).mean()
        )
        sku_df["rolling_14_mean"] = (
            sku_df["daily_sales"].rolling(14, min_periods=5).mean()
        )
        sku_df["rolling_30_mean"] = (
            sku_df["daily_sales"].rolling(30, min_periods=10).mean()
        )
        sku_df["rolling_7_std"] = sku_df["daily_sales"].rolling(7, min_periods=3).std()
        sku_df = sku_df.reset_index()
        sku_df["day_of_week"] = pd.to_datetime(sku_df["sale_date"]).dt.dayofweek
        sku_df["month"] = pd.to_datetime(sku_df["sale_date"]).dt.month
        sku_df["quarter"] = pd.to_datetime(sku_df["sale_date"]).dt.quarter
        sku_df["is_weekend"] = sku_df["day_of_week"].isin([5, 6])
        all_features.append(sku_df)

    features_df = pd.concat(all_features, ignore_index=True)
    features_df = features_df.rename(columns={"sale_date": "feature_date"})
    features_df = features_df.dropna(subset=["lag_7", "lag_14", "rolling_7_mean"])
    log.info(f"  -> {len(features_df)} lignes de features construites")
    return features_df


def save_features(df: pd.DataFrame, engine):
    cols = [
        "sku",
        "feature_date",
        "daily_sales",
        "lag_7",
        "lag_14",
        "lag_30",
        "rolling_7_mean",
        "rolling_14_mean",
        "rolling_30_mean",
        "rolling_7_std",
        "day_of_week",
        "month",
        "quarter",
        "is_weekend",
        "avg_stock",
    ]
    available = [c for c in cols if c in df.columns]
    with engine.connect() as conn:
        conn.execute(text("TRUNCATE TABLE ml.sales_features"))
        conn.commit()
    df[available].to_sql(
        "sales_features",
        engine,
        schema="ml",
        if_exists="append",
        index=False,
        method="multi",
        chunksize=1000,
    )
    log.info(f" {len(df)} lignes sauvegardées dans ml.sales_features")


def run():
    engine = create_engine(POSTGRES_URL)
    df_raw = load_data(engine)
    if df_raw.empty:
        log.warning("Aucune donnée disponible.")
        return
    df_features = build_features(df_raw)
    save_features(df_features, engine)
    return df_features


if __name__ == "__main__":
    run()
