"""
Dashboard Supply Chain — Streamlit
Vue en temps réel des KPIs, alertes stock, et prévisions ML
"""

import os
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine, text
from datetime import datetime, timedelta

# ─── CONFIG ────────────────────────────────────────────────────
st.set_page_config(
    page_title="Supply Chain Platform",
    page_icon="🚚",
    layout="wide",
    initial_sidebar_state="expanded",
)

POSTGRES_URL = os.getenv("POSTGRES_URL", "postgresql://admin:admin@localhost:5432/supply_chain")

# ─── STYLE ─────────────────────────────────────────────────────
st.markdown("""
<style>
    .metric-card {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        padding: 1rem; border-radius: 12px; color: white; text-align: center;
    }
    .alert-RUPTURE  { background-color: #ff4444; color: white; padding: 4px 10px; border-radius: 20px; }
    .alert-CRITIQUE { background-color: #ff8c00; color: white; padding: 4px 10px; border-radius: 20px; }
    .alert-ATTENTION{ background-color: #ffd700; color: black;  padding: 4px 10px; border-radius: 20px; }
    .alert-OK       { background-color: #00c851; color: white; padding: 4px 10px; border-radius: 20px; }
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def get_engine():
    return create_engine(POSTGRES_URL, pool_pre_ping=True)


@st.cache_data(ttl=30)
def load_kpis(days: int = 30):
    try:
        query = f"""
            SELECT * FROM gold.mart_kpi_daily
            ORDER BY kpi_date DESC
            LIMIT {days}
        """
        return pd.read_sql(query, get_engine())
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=30)
def load_stock_alerts():
    try:
        return pd.read_sql("SELECT * FROM gold.mart_stock_alerts ORDER BY days_until_rupture ASC", get_engine())
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=30)
def load_delayed_suppliers():
    try:
        return pd.read_sql("SELECT * FROM gold.mart_top_delayed_suppliers ORDER BY delay_rank", get_engine())
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=30)
def load_recent_orders(limit: int = 100):
    try:
        query = f"""
            SELECT order_id, sku, product_name, quantity, total_amount,
                   status, supplier, destination, warehouse, created_at, is_delayed
            FROM silver.orders
            ORDER BY created_at DESC
            LIMIT {limit}
        """
        return pd.read_sql(query, get_engine())
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_predictions(sku: str = None):
    try:
        query = "SELECT * FROM ml.predictions"
        if sku:
            query += f" WHERE sku = '{sku}'"
        query += " ORDER BY sku, prediction_date"
        return pd.read_sql(query, get_engine())
    except Exception:
        return pd.DataFrame()


# ─── SIDEBAR ───────────────────────────────────────────────────
with st.sidebar:
    st.image("https://img.icons8.com/fluency/96/delivery-truck.png", width=80)
    st.title("Supply Chain\nPlatform")
    st.markdown("---")

    page = st.radio("Navigation", [
        "📊 Vue d'ensemble",
        "📦 Alertes Stock",
        "🚚 Suivi Commandes",
        "🏭 Fournisseurs",
        "🤖 Prévisions ML",
    ])

    st.markdown("---")
    if st.button("🔄 Actualiser"):
        st.cache_data.clear()
        st.rerun()

    st.markdown(f"*Dernière MAJ: {datetime.now().strftime('%H:%M:%S')}*")


# ─── PAGE: VUE D'ENSEMBLE ──────────────────────────────────────
if page == "📊 Vue d'ensemble":
    st.title("📊 Vue d'ensemble Supply Chain")

    kpis_df   = load_kpis(30)
    alerts_df = load_stock_alerts()

    # KPIs du jour
    col1, col2, col3, col4, col5 = st.columns(5)

    if not kpis_df.empty:
        latest = kpis_df.iloc[0]
        with col1:
            st.metric("Total Commandes", int(latest.get("total_orders", 0)))
        with col2:
            otd = latest.get("otd_rate", 0)
            st.metric("OTD Rate", f"{otd:.1f}%", delta=f"{otd-95:.1f}% vs cible 95%")
        with col3:
            st.metric("Commandes Retard", int(latest.get("delayed_orders", 0)))
        with col4:
            lead = latest.get("avg_lead_time", 0)
            st.metric("Lead Time Moyen", f"{lead:.1f}j")
        with col5:
            val  = latest.get("total_stock_value", 0)
            st.metric("Valeur Stock", f"€{val:,.0f}")
    else:
        st.info("En attente de données... Lance le générateur de données.")

    st.markdown("---")

    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("📈 OTD Rate (30 derniers jours)")
        if not kpis_df.empty:
            kpis_df_sorted = kpis_df.sort_values("kpi_date")
            fig = px.line(kpis_df_sorted, x="kpi_date", y="otd_rate",
                          color_discrete_sequence=["#667eea"])
            fig.add_hline(y=95, line_dash="dash", line_color="red",
                          annotation_text="Cible 95%")
            fig.update_layout(height=300, margin=dict(t=20))
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Pas de données KPI disponibles")

    with col_right:
        st.subheader("⚠️ Distribution des alertes stock")
        if not alerts_df.empty:
            alert_counts = alerts_df["alert_level"].value_counts().reset_index()
            alert_counts.columns = ["alert_level", "count"]
            colors = {"RUPTURE": "#ff4444", "CRITIQUE": "#ff8c00",
                      "ATTENTION": "#ffd700", "OK": "#00c851"}
            fig = px.pie(alert_counts, values="count", names="alert_level",
                         color="alert_level",
                         color_discrete_map=colors, hole=0.4)
            fig.update_layout(height=300, margin=dict(t=20))
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Pas d'alertes stock disponibles")

    # Volume commandes
    st.subheader("📦 Volume de commandes journalier")
    if not kpis_df.empty:
        kpis_sorted = kpis_df.sort_values("kpi_date")
        fig = px.bar(kpis_sorted, x="kpi_date", y="total_orders",
                     color_discrete_sequence=["#764ba2"])
        fig.update_layout(height=250, margin=dict(t=20))
        st.plotly_chart(fig, use_container_width=True)


# ─── PAGE: ALERTES STOCK ───────────────────────────────────────
elif page == "📦 Alertes Stock":
    st.title("📦 Alertes Stock & Prévisions de Rupture")

    alerts_df = load_stock_alerts()

    if alerts_df.empty:
        st.warning("Aucune donnée de stock disponible. Vérifiez que le pipeline dbt a bien tourné.")
        st.stop()

    # Filtres
    col1, col2 = st.columns(2)
    with col1:
        level_filter = st.multiselect(
            "Niveau d'alerte",
            ["RUPTURE", "CRITIQUE", "ATTENTION", "OK"],
            default=["RUPTURE", "CRITIQUE", "ATTENTION"]
        )
    with col2:
        warehouse_filter = st.multiselect(
            "Entrepôt",
            alerts_df["warehouse"].unique().tolist(),
            default=alerts_df["warehouse"].unique().tolist()
        )

    filtered = alerts_df[
        alerts_df["alert_level"].isin(level_filter) &
        alerts_df["warehouse"].isin(warehouse_filter)
    ]

    # Métriques rapides
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("🔴 Ruptures",  len(filtered[filtered["alert_level"] == "RUPTURE"]))
    c2.metric("🟠 Critiques", len(filtered[filtered["alert_level"] == "CRITIQUE"]))
    c3.metric("🟡 Attention", len(filtered[filtered["alert_level"] == "ATTENTION"]))
    c4.metric("🟢 OK",        len(filtered[filtered["alert_level"] == "OK"]))

    st.markdown("---")

    # Tableau d'alertes
    st.subheader(f"Alertes ({len(filtered)} SKUs)")
    if not filtered.empty:
        display_cols = [
            "alert_level", "sku", "product_name", "warehouse",
            "stock_level", "avg_daily_sales", "days_until_rupture",
            "recommended_order_qty"
        ]
        available = [c for c in display_cols if c in filtered.columns]
        st.dataframe(
            filtered[available].rename(columns={
                "alert_level":           "Alerte",
                "sku":                   "SKU",
                "product_name":          "Produit",
                "warehouse":             "Entrepôt",
                "stock_level":           "Stock actuel",
                "avg_daily_sales":       "Ventes/jour",
                "days_until_rupture":    "Jours avant rupture",
                "recommended_order_qty": "Qté à commander",
            }),
            use_container_width=True,
            height=400
        )

    # Graphique stock vs seuil critique
    st.subheader("Stock actuel par SKU (Top 15 en danger)")
    if not filtered.empty:
        top15 = filtered.head(15)
        fig = go.Figure()
        fig.add_trace(go.Bar(
            name="Stock actuel",
            x=top15["sku"],
            y=top15["stock_level"],
            marker_color=top15["alert_level"].map({
                "RUPTURE": "#ff4444", "CRITIQUE": "#ff8c00",
                "ATTENTION": "#ffd700", "OK": "#00c851"
            })
        ))
        fig.update_layout(height=350, xaxis_tickangle=-45)
        st.plotly_chart(fig, use_container_width=True)


# ─── PAGE: SUIVI COMMANDES ─────────────────────────────────────
elif page == "🚚 Suivi Commandes":
    st.title("🚚 Suivi des Commandes en Temps Réel")

    orders_df = load_recent_orders(200)

    if orders_df.empty:
        st.info("Aucune commande disponible. Vérifiez que le générateur tourne.")
        st.stop()

    # Stats rapides
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total commandes", len(orders_df))
    c2.metric("En retard", len(orders_df[orders_df["status"] == "delayed"]))
    c3.metric("Livrées", len(orders_df[orders_df["status"] == "delivered"]))
    c4.metric("En transit", len(orders_df[orders_df["status"] == "shipped"]))

    st.markdown("---")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Répartition par statut")
        status_counts = orders_df["status"].value_counts().reset_index()
        status_counts.columns = ["status", "count"]
        fig = px.bar(status_counts, x="status", y="count",
                     color="status",
                     color_discrete_map={
                         "delivered": "#00c851", "shipped": "#667eea",
                         "pending": "#ffd700", "delayed": "#ff4444",
                         "cancelled": "#888", "confirmed": "#764ba2"
                     })
        fig.update_layout(height=300, showlegend=False)
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Top entrepôts par volume")
        wh_counts = orders_df["warehouse"].value_counts().reset_index()
        wh_counts.columns = ["warehouse", "count"]
        fig = px.pie(wh_counts, values="count", names="warehouse", hole=0.3)
        fig.update_layout(height=300)
        st.plotly_chart(fig, use_container_width=True)

    st.subheader("Dernières commandes")
    display = orders_df[["order_id","sku","product_name","quantity","total_amount","status","supplier","destination","warehouse"]].copy()
    display["order_id"] = display["order_id"].str[:8] + "..."
    st.dataframe(display, use_container_width=True, height=400)


# ─── PAGE: FOURNISSEURS ────────────────────────────────────────
elif page == "🏭 Fournisseurs":
    st.title("🏭 Performance Fournisseurs")

    suppliers_df = load_delayed_suppliers()

    if suppliers_df.empty:
        st.info("Pas encore de données fournisseurs. Attendez que le pipeline dbt tourne.")
        st.stop()

    st.subheader("Top 10 fournisseurs avec le plus de retards (30 derniers jours)")

    if not suppliers_df.empty:
        fig = px.bar(
            suppliers_df,
            x="delayed_orders", y="supplier",
            orientation="h",
            color="delay_rate_pct",
            color_continuous_scale="RdYlGn_r",
            text="delayed_orders",
            labels={"delayed_orders": "Commandes en retard", "supplier": "Fournisseur"},
        )
        fig.update_layout(height=400, yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Tableau détaillé")
        st.dataframe(
            suppliers_df.rename(columns={
                "delay_rank":      "Rang",
                "supplier":        "Fournisseur",
                "total_orders":    "Total commandes",
                "delayed_orders":  "En retard",
                "delay_rate_pct":  "Taux retard (%)",
                "avg_on_time_rate":"OTD Rate (%)",
                "avg_delay_days":  "Retard moyen (j)",
            }),
            use_container_width=True
        )


# ─── PAGE: PRÉVISIONS ML ───────────────────────────────────────
elif page == "🤖 Prévisions ML":
    st.title("🤖 Prévisions ML — Ruptures de Stock")

    preds_df = load_predictions()

    if preds_df.empty:
        st.warning("Aucune prévision disponible. Lance `python ml/train/train_model.py` pour générer les prévisions.")
        st.code("docker exec airflow-scheduler python /opt/ml/train/train_model.py")
        st.stop()

    skus = preds_df["sku"].unique().tolist()
    selected_sku = st.selectbox("Choisir un SKU", skus)

    sku_preds = preds_df[preds_df["sku"] == selected_sku].sort_values("prediction_date")

    if not sku_preds.empty:
        col1, col2 = st.columns(2)
        with col1:
            st.metric("Ventes prévues demain", f"{sku_preds.iloc[0]['predicted_qty']:.0f} unités")
        with col2:
            total_7j = sku_preds.head(7)["predicted_qty"].sum()
            st.metric("Ventes prévues sur 7 jours", f"{total_7j:.0f} unités")

        st.subheader(f"Prévisions de ventes — {selected_sku} (14 prochains jours)")
        fig = px.area(
            sku_preds,
            x="prediction_date",
            y="predicted_qty",
            color_discrete_sequence=["#667eea"],
            labels={"prediction_date": "Date", "predicted_qty": "Ventes prévues (unités)"},
        )
        fig.update_layout(height=350)
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Détail des prévisions")
        st.dataframe(
            sku_preds[["prediction_date", "predicted_qty", "horizon_days"]].rename(columns={
                "prediction_date": "Date",
                "predicted_qty":   "Ventes prévues",
                "horizon_days":    "Horizon (jours)",
            }),
            use_container_width=True
        )
