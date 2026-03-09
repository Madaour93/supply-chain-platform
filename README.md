# Supply Chain Platform — 100% Local

Pipeline data engineering complet pour la traçabilité supply chain et la prévision de ruptures de stock.
Tout tourne en local via Docker Compose, aucune dépendance cloud.

## Stack Technique

| Couche | Technologie |
|---|---|
| Ingestion Stream | Apache Kafka + Zookeeper |
| Stream Processing | Apache Spark Structured Streaming |
| Batch Transform | dbt (Bronze → Silver → Gold) |
| Orchestration | Apache Airflow |
| ML Tracking | MLflow |
| ML Modèle | LightGBM |
| Storage | PostgreSQL |
| Cache | Redis |
| Dashboard | Streamlit + Plotly |
| Monitoring | Prometheus + Grafana |
| Infra | Docker Compose |

## Architecture des données

```
Kafka Topics          PostgreSQL Schemas
─────────────         ─────────────────────────────────────
orders          ──►   bronze  (données brutes)
stock_events    ──►   silver  (données nettoyées et enrichies)
shipments       ──►   gold    (KPIs et métriques dashboard)
alerts          ──►   ml      (features et prédictions ML)
```

## Lancement rapide

### Prérequis
- Docker Desktop (min. 6 Go RAM alloués)
- Docker Compose v2
- Python 3.10+

### 1. Démarrer tous les services
```bash
docker-compose up -d
```

### 2. Vérifier que tout est up
```bash
docker-compose ps
```

### 3. Charger les données historiques (optionnel, recommandé)
```bash
docker exec data-generator python historical_loader.py
```

### 4. Lancer le pipeline dbt manuellement
```bash
docker exec airflow-scheduler bash -c "cd /opt/dbt && dbt run --profiles-dir ."
```

### 5. Entraîner le modèle ML
```bash
docker exec airflow-scheduler python /opt/ml/train/train_model.py
```

## Interfaces

| Service | URL | Identifiants |
|---|---|---|
| Streamlit Dashboard | http://localhost:8501 | - |
| Kafka UI | http://localhost:8080 | - |
| Airflow | http://localhost:8081 | admin / admin |
| MLflow | http://localhost:5000 | - |
| Spark Master | http://localhost:8082 | - |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | - |

## Structure du projet

```
supply-chain-platform/
├── docker-compose.yml         # Tous les services Docker
├── .env                       # Variables d'environnement
├── init-scripts/
│   └── init.sql               # Création BDD + schémas
├── data-generator/
│   ├── generator.py           # Génération temps réel (Kafka + PG)
│   └── historical_loader.py   # Chargement 90j d'historique
├── processing/
│   ├── spark/
│   │   └── stream_orders.py   # Spark Streaming (Kafka → Silver)
│   └── dbt/
│       ├── models/
│       │   ├── bronze/        # stg_orders, stg_stock_events
│       │   ├── silver/        # int_orders_enriched, int_supplier_performance
│       │   └── gold/          # mart_kpi_daily, mart_stock_alerts, mart_top_delayed_suppliers
│       └── dbt_project.yml
├── ml/
│   ├── features/
│   │   └── build_features.py  # Feature engineering (lag, rolling)
│   ├── train/
│   │   └── train_model.py     # LightGBM + MLflow tracking
│   └── serve/
│       └── predict.py         # API FastAPI prédictions
├── orchestration/
│   └── dags/
│       ├── supply_chain_dag.py  # DAG journalier complet
│       └── ml_retrain_dag.py    # Retraining ML hebdomadaire
├── dashboard/
│   └── app.py                 # Streamlit multi-pages
└── monitoring/
    ├── prometheus/
    └── grafana/
```

## Pipeline de données

```
[Faker] → [Kafka] → [Spark Streaming] → [bronze.*]
                                              ↓
                                    [dbt bronze models]
                                              ↓
                                    [dbt silver models]
                                              ↓
                                    [dbt gold models]
                                              ↓
                              [ML Feature Engineering]
                                              ↓
                              [LightGBM Training + MLflow]
                                              ↓
                              [Streamlit Dashboard]
```

## DAGs Airflow

- **supply_chain_pipeline** — Journalier à 6h :
  `Bronze → Test → Silver → Test → Gold → Features → ML → Rapport`
- **ml_weekly_retrain** — Dimanche à 2h :
  `Rebuild features → Retrain modèles`

## Compétences démontrées

Ce projet couvre l'ensemble du stack data engineer moderne :
- Ingestion streaming (Kafka, Spark)
- Modélisation en couches (Medallion Architecture: Bronze/Silver/Gold)
- Transformation SQL avec dbt (tests, documentation, lignage)
- Orchestration de pipelines (Airflow DAGs)
- Machine Learning en production (feature store, MLflow, versioning)
- Dashboard opérationnel (Streamlit, Plotly)
- Monitoring (Prometheus, Grafana)
- Conteneurisation complète (Docker Compose)
