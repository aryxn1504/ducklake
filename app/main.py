"""FastAPI server for DuckLake Streaming Medallion Lakehouse & Data Quality."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel, Field

from .lakehouse import MedallionLakehouse

FRONTEND_PATH = Path(__file__).resolve().parent.parent / "frontend" / "index.html"

app = FastAPI(
    title="DuckLake — Streaming Medallion Lakehouse & Data Quality",
    description="Bronze -> Data Quality Contracts -> Silver SQLite/Partitioned -> Gold SQL Marts with dead-letter quarantine.",
    version="1.0.0",
)

lake = MedallionLakehouse()
lake.ingest_micro_batch(batch_size=40, inject_dirty=True)


class IngestRequest(BaseModel):
    batch_size: int = Field(default=40, ge=10, le=200)
    inject_dirty: bool = True


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def serve_ui():
    if FRONTEND_PATH.exists():
        return FileResponse(FRONTEND_PATH)
    return HTMLResponse("<h1>DuckLake API running. Visit /docs</h1>")


@app.get("/health")
def health() -> dict[str, Any]:
    s = lake.snapshot()
    return {"status": "ok", "batches": s["batches"], "silver_rows": s["silver_rows"]}


@app.get("/api/snapshot")
def get_snapshot() -> dict[str, Any]:
    return lake.snapshot()


@app.post("/api/ingest")
def ingest_batch(req: IngestRequest) -> dict[str, Any]:
    return lake.ingest_micro_batch(batch_size=req.batch_size, inject_dirty=req.inject_dirty)
