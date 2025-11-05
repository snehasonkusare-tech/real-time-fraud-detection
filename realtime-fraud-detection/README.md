# ⚡ Real-Time Fraud Detection System (Kafka + PySpark + ML + Grafana)

Identify and flag fraudulent transactions **in real time** using Kafka streams, Spark Structured Streaming, a trained IsolationForest/XGBoost model, and Grafana for monitoring.

## 🧱 Architecture
```
Kafka Producer  -->  Kafka Topic: transactions
                         |
                    Spark Structured Streaming (PySpark)
                    - Parse JSON
                    - Feature engineering
                    - Load & broadcast ML model (IsolationForest)
                    - Predict anomaly score
                    - Write anomalies to Postgres (table: fraud_alerts)
                         |
                   Grafana (Postgres datasource)  <-- Dashboards
                         |
                   Optional: FastAPI scoring service (/score)
```

## 🧰 Stack
- **Kafka** (Bitnami images) for streaming ingestion
- **PySpark Structured Streaming** for real-time processing
- **IsolationForest** (scikit-learn) or XGBoost for anomaly detection
- **PostgreSQL** for alert storage
- **Grafana** for visualization (provisioned to Postgres)
- **FastAPI** (+ Uvicorn) for real-time scoring API
- **Docker Compose** to orchestrate services

## 🚀 Quickstart

> **Prereqs**: Docker + Docker Compose installed.

1. **Clone & build**
```bash
docker compose up -d postgres grafana zookeeper kafka
# Wait a few seconds for services to be healthy
```

2. **Train model (generates model/model_iforest.pkl)**
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python model/train_model.py
```

3. **Start data generator (Kafka producer)**
```bash
python scripts/generate_transactions.py
```

4. **Run Spark streaming job (local)**
Download Spark 3.x (if you don't have it) and the Postgres JDBC driver.
```bash
$SPARK_HOME/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  spark_app/streaming_job.py
```

5. **Open Grafana**
- URL: http://localhost:3000  (user/pass: admin / admin)
- Dashboard: *Real-Time Fraud Alerts*
- DataSource is auto-provisioned to Postgres

6. **(Optional) Run scoring API**
```bash
docker compose up -d api
# POST http://localhost:8000/score
```

## 🧪 Topics & Tables
- Kafka Topics: `transactions`, `fraud_alerts` (written by Spark to Postgres, but topic provided if needed)
- Postgres DB: `frauddb`
  - Table `fraud_alerts(id, ts, user_id, merchant_id, amount, score, reason, payload_json)`

## 📁 Repo Layout
```
api/                # FastAPI microservice
spark_app/          # Spark Structured Streaming job
model/              # Training scripts + saved models
scripts/            # Kafka producer (data generator)
grafana/            # Provisioning + dashboards JSON
sql/                # Postgres DDL
docker-compose.yml  # Orchestrates infra
requirements.txt    # Python deps for local tools
```

## 📝 Notes
- Spark loads and broadcasts `IsolationForest` and scores micro-batches.
- For production: add schema registry, MLflow, CI/CD, secrets manager.
- XGBoost path: swap the scorer in `spark_app/streaming_job.py` and retrain with `xgboost`.

MIT Licensed.
