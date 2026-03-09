"""
API de prédiction — expose les prévisions via FastAPI
"""

import os
from fastapi import FastAPI, HTTPException
from sqlalchemy import create_engine, text
import pandas as pd

app = FastAPI(title="Supply Chain Forecast API", version="1.0.0")
engine = create_engine(os.getenv("POSTGRES_URL", "postgresql://admin:admin@localhost:5432/supply_chain"))


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/forecast/{sku}")
def get_forecast(sku: str, horizon: int = 14):
    query = text("""
        SELECT prediction_date, predicted_qty, horizon_days, model_version
        FROM ml.predictions
        WHERE sku = :sku AND horizon_days <= :horizon
        ORDER BY prediction_date
    """)
    with engine.connect() as conn:
        result = conn.execute(query, {"sku": sku, "horizon": horizon})
        rows = result.fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail=f"Aucune prévision pour SKU {sku}")
    return {
        "sku": sku,
        "forecasts": [{"date": str(r[0]), "predicted_qty": r[1], "horizon_days": r[2]} for r in rows]
    }


@app.get("/alerts")
def get_stock_alerts(alert_level: str = None):
    query = "SELECT sku, warehouse, product_name, stock_level, avg_daily_sales, days_until_rupture, alert_level, recommended_order_qty FROM gold.mart_stock_alerts"
    if alert_level:
        query += f" WHERE alert_level = '{alert_level.upper()}'"
    query += " ORDER BY days_until_rupture ASC LIMIT 50"
    with engine.connect() as conn:
        df = pd.read_sql(query, conn)
    return df.to_dict(orient="records")


@app.get("/kpis")
def get_kpis(days: int = 30):
    query = text("SELECT * FROM gold.mart_kpi_daily WHERE kpi_date >= NOW()::date - :days * INTERVAL '1 day' ORDER BY kpi_date DESC")
    with engine.connect() as conn:
        df = pd.read_sql(query, conn, params={"days": days})
    return df.to_dict(orient="records")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
