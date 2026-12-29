# DuckLake — Streaming Medallion Lakehouse & Data Quality

A **Python + SQLite/Partitioned SQL + FastAPI** medallion data pipeline (**Bronze → Data Quality Contracts → Silver → Gold SQL Marts**) with automated dead-letter quarantine for null, duplicate, negative-amount, and SLA-timestamp violations.

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8013
pytest -v
```
