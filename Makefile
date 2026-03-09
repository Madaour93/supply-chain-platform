.PHONY: up down restart logs ps clean dbt-run dbt-test ml-train ml-history

# ─── Docker ───────────────────────────────────────
up:
	docker-compose up -d

down:
	docker-compose down

restart:
	docker-compose restart

logs:
	docker-compose logs -f --tail=50

ps:
	docker-compose ps

clean:
	docker-compose down -v --remove-orphans

# ─── Données ──────────────────────────────────────
history:
	docker exec data-generator python historical_loader.py

# ─── dbt ──────────────────────────────────────────
dbt-run:
	docker exec airflow-scheduler bash -c "cd /opt/dbt && dbt run --profiles-dir ."

dbt-test:
	docker exec airflow-scheduler bash -c "cd /opt/dbt && dbt test --profiles-dir ."

dbt-docs:
	docker exec airflow-scheduler bash -c "cd /opt/dbt && dbt docs generate && dbt docs serve --port 8090"

# ─── ML ───────────────────────────────────────────
ml-features:
	docker exec airflow-scheduler python /opt/ml/features/build_features.py

ml-train:
	docker exec airflow-scheduler python /opt/ml/train/train_model.py

# ─── URLs ─────────────────────────────────────────
open-dashboard:
	open http://localhost:8501

open-airflow:
	open http://localhost:8081

open-mlflow:
	open http://localhost:5000

open-kafka:
	open http://localhost:8080
