#  Real-Time Fraud Detection System (Kafka + PySpark + ML + Grafana)

A high-performance **streaming analytics pipeline** for detecting fraudulent financial transactions **in real time** using **Apache Kafka**, **PySpark Structured Streaming**, **IsolationForest/XGBoost**, and **Grafana** dashboards.

---

##  Overview

This project simulates a **real-world fraud detection system** that continuously ingests transaction events, processes them via PySpark, scores anomalies using machine learning models, and sends alerts for visualization in Grafana.

###  Goal
- Identify and flag fraudulent transactions in **real-time**
- Automate data ingestion, scoring, and alerting
- Visualize fraud activity using **Grafana dashboards**
- Expose an API endpoint for on-demand scoring via **FastAPI**

---

##  Architecture

mermaid
graph TD
A[Transaction Generator (Kafka Producer)] --> B[Kafka Topic: transactions]
B --> C[PySpark Structured Streaming]
C --> D[IsolationForest/XGBoost ML Model]
D --> E[PostgreSQL - fraud_alerts Table]
E --> F[Grafana Dashboard - Real-time Alerts]
C --> G[FastAPI Scoring Service]
