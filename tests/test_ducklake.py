"""Tests for DuckLake Bronze->Silver contracts, dead-letter quarantine, and Gold SQL marts."""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.lakehouse import MedallionLakehouse
from app.main import app


def test_medallion_contracts_quarantine_dirty_rows():
    lake = MedallionLakehouse()
    snap = lake.ingest_micro_batch(batch_size=40, inject_dirty=True, seed=1)
    assert snap["bronze_rows"] == 40
    assert snap["quarantined_rows"] == 4
    assert snap["silver_rows"] == 36
    assert snap["pass_rate_pct"] == 90.0


def test_fastapi_endpoints():
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        r = client.post("/api/ingest", json={"batch_size": 40, "inject_dirty": True})
        assert r.status_code == 200
        assert r.json()["batches"] >= 2
